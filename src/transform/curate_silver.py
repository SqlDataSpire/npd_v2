import os
import sys
import logging
from datetime import datetime, timezone
from pathlib import Path
import duckdb
import psycopg2
from psycopg2.extras import RealDictCursor

# Auto-load .env file if present (for seamless local debugging)
def load_dotenv():
    env_path = Path(__file__).resolve().parent.parent.parent / ".env"
    if env_path.exists():
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    k, v = k.strip(), v.strip().strip('"').strip("'")
                    if k not in os.environ:
                        os.environ[k] = v

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("curate_silver")

def get_env_or_fail(name: str) -> str:
    v = os.environ.get(name)
    if not v:
        logger.error(f"Missing required environment variable: {name}")
        sys.exit(1)
    return v

def get_db_connection():
    return psycopg2.connect(
        host=get_env_or_fail("DB_HOST"),
        port=get_env_or_fail("DB_PORT"),
        dbname=get_env_or_fail("DB_NAME"),
        user=get_env_or_fail("DB_USER"),
        password=get_env_or_fail("DB_PASSWORD")
    )

def configure_duckdb_s3(con: duckdb.DuckDBPyConnection, s3_endpoint: str, access_key: str, secret_key: str):
    logger.info("Configuring DuckDB S3 / httpfs connection and streaming memory pragma...")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL json; LOAD json;")
    
    clean_host = s3_endpoint.replace("https://", "").replace("http://", "")
    use_ssl = s3_endpoint.startswith("https://")
    
    con.execute(f"SET s3_endpoint = '{clean_host}';")
    con.execute(f"SET s3_use_ssl = {'true' if use_ssl else 'false'};")
    con.execute("SET s3_url_style = 'path';")
    con.execute(f"SET s3_access_key_id = '{access_key}';")
    con.execute(f"SET s3_secret_access_key = '{secret_key}';")
    
    # Streaming & Out-Of-Core Memory Optimizations (Stay strictly within 2.2GB to respect 3GB cgroup)
    con.execute("SET preserve_insertion_order = false;")
    con.execute("SET temp_directory = '/tmp/duckdb_temp';")
    con.execute("SET max_memory = '2.2GB';")
    con.execute("SET threads = 2;")
    logger.info(f"DuckDB S3 configured -> {clean_host} (use_ssl={use_ssl}, max_memory=2.2GB, threads=2).")

def curate_single_npi_bucket(con: duckdb.DuckDBPyConnection, bucket: str, release_date: str, npi_bucket: str) -> dict:
    """
    Curates a single NPI range slice (e.g. npi_bucket='10' covers NPIs 1000000000 to 1099999999).
    Outputs to: s3://{bucket}/silver/practitioner_directory/release_date={date}/npi_bucket={bucket}/state={state}/
    """
    bronze_base = f"s3://{bucket}/bronze"
    pract_path = f"{bronze_base}/practitioner/release_date={release_date}/data.parquet"
    role_path = f"{bronze_base}/practitionerrole/release_date={release_date}/data.parquet"
    org_path = f"{bronze_base}/organization/release_date={release_date}/data.parquet"
    loc_path = f"{bronze_base}/location/release_date={release_date}/data.parquet"
    
    silver_out_dir = f"s3://{bucket}/silver/practitioner_directory/release_date={release_date}/npi_bucket={npi_bucket}/"
    logger.info(f"--- Curating NPI Bucket [{npi_bucket}] -> {silver_out_dir} ---")
    
    start_time = datetime.now(timezone.utc)
    
    # 1. Project only Practitioners within this specific NPI bucket (NPI cast to BIGINT)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE slim_practitioners AS
        SELECT 
            json->>'$.id' AS practitioner_id,
            TRY_CAST(json->>'$.identifier[0].value' AS BIGINT) AS npi,
            concat_ws(' ', 
                COALESCE(json->>'$.name[0].prefix[0]', ''),
                json->>'$.name[0].given[0]', 
                json->>'$.name[0].family',
                COALESCE(json->>'$.name[0].suffix[0]', '')
            ) AS provider_name,
            json->>'$.name[0].suffix[0]' AS credential,
            json->>'$.gender' AS gender,
            CAST(json->>'$.active' AS BOOLEAN) AS is_active,
            json->>'$.address[0].line[0]' AS mailing_address,
            json->>'$.address[0].city' AS mailing_city,
            json->>'$.address[0].state' AS mailing_state,
            json->>'$.address[0].postalCode' AS mailing_postal_code
        FROM read_parquet('{pract_path}')
        WHERE json->>'$.identifier[0].value' LIKE '{npi_bucket}%';
    """)
    
    p_count = con.execute("SELECT count(*) FROM slim_practitioners").fetchone()[0]
    logger.info(f"Bucket [{npi_bucket}]: Loaded {p_count:,} practitioners.")
    
    if p_count == 0:
        logger.warning(f"Bucket [{npi_bucket}] has 0 matching practitioners. Skipping join.")
        return {"npi_bucket": npi_bucket, "rows": 0, "duration": 0, "path": silver_out_dir}

    # 2. Project Roles matching only the practitioners in this bucket (semi-join filter)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE slim_roles AS
        SELECT 
            r.json->>'$.id' AS role_id,
            replace(r.json->>'$.practitioner.reference', 'Practitioner/', '') AS practitioner_id,
            replace(r.json->>'$.organization.reference', 'Organization/', '') AS organization_id,
            replace(r.json->>'$.location[0].reference', 'Location/', '') AS location_id,
            r.json->>'$.specialty[0].coding[0].display' AS specialty,
            r.json->>'$.specialty[0].coding[0].code' AS taxonomy_code
        FROM read_parquet('{role_path}') r
        WHERE replace(r.json->>'$.practitioner.reference', 'Practitioner/', '') IN (
            SELECT practitioner_id FROM slim_practitioners
        );
    """)

    # 3. Project Organization & Location lookups
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE slim_orgs AS
        SELECT 
            json->>'$.id' AS organization_id,
            json->>'$.name' AS organization_name,
            json->>'$.address[0].line[0]' AS address_line,
            json->>'$.address[0].city' AS city,
            COALESCE(json->>'$.address[0].state', 'UNKNOWN') AS state,
            json->>'$.address[0].postalCode' AS postal_code
        FROM read_parquet('{org_path}');
    """)

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE slim_locations AS
        SELECT 
            json->>'$.id' AS location_id,
            json->>'$.name' AS location_name,
            json->>'$.address.line[0]' AS address_line,
            json->>'$.address.city' AS city,
            json->>'$.address.state' AS state,
            json->>'$.address.postalCode' AS postal_code,
            TRY_CAST(json->>'$.position.latitude' AS DOUBLE) AS latitude,
            TRY_CAST(json->>'$.position.longitude' AS DOUBLE) AS longitude
        FROM read_parquet('{loc_path}');
    """)

    # 4. Stream joined slice partitioned by state into S3
    query = f"""
        COPY (
            SELECT 
                p.practitioner_id,
                p.npi,
                p.provider_name,
                p.credential,
                p.gender,
                p.is_active,
                p.mailing_address,
                p.mailing_city,
                p.mailing_state,
                p.mailing_postal_code,
                r.role_id,
                r.specialty,
                r.taxonomy_code,
                o.organization_id,
                o.organization_name,
                l.location_id,
                l.location_name,
                COALESCE(l.address_line, o.address_line) AS address_line,
                COALESCE(l.city, o.city) AS city,
                COALESCE(l.state, o.state, 'UNKNOWN') AS state,
                COALESCE(l.postal_code, o.postal_code) AS postal_code,
                l.latitude,
                l.longitude,
                '{npi_bucket}' AS npi_bucket,
                '{release_date}' AS release_date,
                current_timestamp AS curated_at
            FROM slim_practitioners p
            LEFT JOIN slim_roles r ON r.practitioner_id = p.practitioner_id
            LEFT JOIN slim_orgs o ON o.organization_id = r.organization_id
            LEFT JOIN slim_locations l ON l.location_id = r.location_id
        ) TO '{silver_out_dir}' (
            FORMAT PARQUET,
            COMPRESSION 'SNAPPY',
            PARTITION_BY (state),
            OVERWRITE_OR_IGNORE 1
        );
    """
    con.execute(query)
    duration = (datetime.now(timezone.utc) - start_time).total_seconds()
    
    count_res = con.execute(f"SELECT count(*) FROM read_parquet('{silver_out_dir}*/*.parquet')").fetchone()
    total_rows = int(count_res[0]) if count_res else 0
    
    logger.info(f"Done Bucket [{npi_bucket}]: Curated {total_rows:,} records in {duration:.2f}s.")
    return {"npi_bucket": npi_bucket, "rows": total_rows, "duration": duration, "path": silver_out_dir}

def update_work_queue_ledger(npi_bucket: str, rows: int, duration: float, target_path: str):
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            # Grab latest valid run_id from ingest_runs to satisfy foreign key constraint
            cur.execute("SELECT run_id FROM ingest_runs ORDER BY started_at DESC LIMIT 1;")
            latest_run = cur.fetchone()
            valid_run_id = latest_run[0] if latest_run else None

            summary = f"Bucket [{npi_bucket}]: Curated {rows:,} records in {duration:.1f}s to {target_path}"
            cur.execute("""
                INSERT INTO work_queue (
                    run_id, file_key, target_type, s3_raw_path, s3_curated_target, status, completed_at, error_message
                ) VALUES (
                    %s, '06-Practitioner.ndjson', %s, 's3://cms-lake/bronze/', %s, 'CURATED_SILVER', CURRENT_TIMESTAMP, %s
                );
            """, (valid_run_id, f"SILVER_BUCKET_{npi_bucket}", target_path, summary))
            conn.commit()
            logger.info(f"Recorded Bucket [{npi_bucket}] in work_queue ledger.")
        conn.close()
    except Exception as e:
        logger.warning(f"Could not update ledger (non-blocking): {e}")

def get_latest_release_date() -> str:
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT MAX(last_release_date) FROM file_catalog WHERE current_status = 'ACTIVE';")
            row = cur.fetchone()
            if row and row[0]:
                return str(row[0])
        conn.close()
    except Exception as e:
        logger.warning(f"Could not query latest release_date from Postgres: {e}")
    return "2026-11-03"

def main():
    logger.info("Starting NPI-Range Partitioned Silver Curation Engine...")
    
    s3_endpoint = get_env_or_fail("S3_ENDPOINT")
    s3_bucket = get_env_or_fail("S3_BUCKET")
    access_key = get_env_or_fail("AWS_ACCESS_KEY_ID")
    secret_key = get_env_or_fail("AWS_SECRET_ACCESS_KEY")
    release_date = os.environ.get("RELEASE_DATE") or get_latest_release_date()
    logger.info(f"Target release_date: {release_date}")
    
    con = duckdb.connect()
    configure_duckdb_s3(con, s3_endpoint, access_key, secret_key)
    
    # 10 Standard NPI Buckets: '10' through '19'
    all_buckets = [str(i) for i in range(10, 20)]
    
    # Check if invoked as a Kubernetes Indexed Job
    job_index_str = os.environ.get("JOB_COMPLETION_INDEX")
    specific_bucket_env = os.environ.get("NPI_BUCKET")
    
    if job_index_str is not None and job_index_str.isdigit():
        idx = int(job_index_str)
        if idx < len(all_buckets):
            target_buckets = [all_buckets[idx]]
            logger.info(f"Running as Kubernetes Indexed Pod #{idx}: Assigned NPI Bucket [{target_buckets[0]}]")
        else:
            logger.warning(f"Indexed Pod #{idx} out of range ({len(all_buckets)}). Exiting.")
            sys.exit(0)
    elif specific_bucket_env:
        target_buckets = [b.strip() for b in specific_bucket_env.split(",") if b.strip()]
        logger.info(f"Running explicit target NPI bucket(s): {target_buckets}")
    else:
        # Default local run: Process all 10 buckets sequentially with bounded memory per loop
        target_buckets = all_buckets
        logger.info(f"Running all {len(target_buckets)} NPI buckets sequentially: {target_buckets}")
        
    for b in target_buckets:
        res = curate_single_npi_bucket(con, s3_bucket, release_date, b)
        update_work_queue_ledger(res["npi_bucket"], res["rows"], res["duration"], res["path"])
        
    logger.info("NPI Range Partitioning Pipeline Finished Successfully!")

if __name__ == "__main__":
    main()

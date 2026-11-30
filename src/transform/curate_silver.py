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
    
    # Streaming & Out-Of-Core Memory Optimizations
    con.execute("SET preserve_insertion_order = false;")
    con.execute("SET temp_directory = '/tmp/duckdb_temp';")
    con.execute("SET max_memory = '3GB';")
    logger.info(f"DuckDB S3 configured -> {clean_host} (use_ssl={use_ssl}, max_memory=3GB).")

def curate_silver_practitioner_directory(con: duckdb.DuckDBPyConnection, bucket: str, release_date: str) -> dict:
    bronze_base = f"s3://{bucket}/bronze"
    silver_out_dir = f"s3://{bucket}/silver/practitioner_directory/release_date={release_date}/"
    
    logger.info(f"Curating Silver Practitioner Directory from {bronze_base} -> {silver_out_dir}...")
    
    pract_path = f"{bronze_base}/practitioner/release_date={release_date}/data.parquet"
    role_path = f"{bronze_base}/practitionerrole/release_date={release_date}/data.parquet"
    org_path = f"{bronze_base}/organization/release_date={release_date}/data.parquet"
    
    start_time = datetime.now(timezone.utc)
    
    # Step 1: Create slim, typed intermediate projections (consumes tiny memory vs full JSON blobs)
    logger.info("Building slim columnar views for fast joining...")
    
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE slim_practitioners AS
        SELECT 
            json->>'$.id' AS practitioner_id,
            json->>'$.identifier[0].value' AS npi,
            concat_ws(' ', 
                COALESCE(json->>'$.name[0].prefix[0]', ''),
                json->>'$.name[0].given[0]', 
                json->>'$.name[0].family',
                COALESCE(json->>'$.name[0].suffix[0]', '')
            ) AS provider_name,
            json->>'$.name[0].suffix[0]' AS credential,
            json->>'$.gender' AS gender,
            CAST(json->>'$.active' AS BOOLEAN) AS is_active
        FROM read_parquet('{pract_path}')
        WHERE json->>'$.identifier[0].value' IS NOT NULL;
    """)
    logger.info("Practitioners projected.")

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE slim_roles AS
        SELECT 
            json->>'$.id' AS role_id,
            replace(json->>'$.practitioner.reference', 'Practitioner/', '') AS practitioner_id,
            replace(json->>'$.organization.reference', 'Organization/', '') AS organization_id,
            json->>'$.specialty[0].coding[0].display' AS specialty,
            json->>'$.specialty[0].coding[0].code' AS taxonomy_code
        FROM read_parquet('{role_path}');
    """)
    logger.info("Roles projected.")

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
    logger.info("Organizations projected.")

    # Step 2: Instant native relational join & partitioned output
    logger.info(f"Joining slim tables and streaming to Silver Parquet ({silver_out_dir})...")
    query = f"""
        COPY (
            SELECT 
                p.practitioner_id,
                p.npi,
                p.provider_name,
                p.credential,
                p.gender,
                p.is_active,
                r.role_id,
                r.specialty,
                r.taxonomy_code,
                o.organization_id,
                o.organization_name,
                o.address_line,
                o.city,
                o.state,
                o.postal_code,
                '{release_date}' AS release_date,
                current_timestamp AS curated_at
            FROM slim_practitioners p
            LEFT JOIN slim_roles r ON r.practitioner_id = p.practitioner_id
            LEFT JOIN slim_orgs o ON o.organization_id = r.organization_id
        ) TO '{silver_out_dir}' (
            FORMAT PARQUET,
            COMPRESSION 'SNAPPY',
            PARTITION_BY (state),
            OVERWRITE_OR_IGNORE 1
        );
    """
    
    con.execute(query)
    duration = (datetime.now(timezone.utc) - start_time).total_seconds()
    
    # Verified row count
    count_res = con.execute(f"SELECT count(*) FROM read_parquet('{silver_out_dir}*/*.parquet')").fetchone()
    total_rows = int(count_res[0]) if count_res else 0
    
    logger.info(f"Silver Curation Complete! {total_rows:,} records generated in {duration:.2f}s across states.")
    
    return {
        "entity": "practitioner_directory",
        "rows": total_rows,
        "duration": duration,
        "path": silver_out_dir
    }

def update_work_queue_ledger(entity: str, rows: int, duration: float, target_path: str):
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            summary = f"Curated {rows:,} records in {duration:.1f}s to {target_path}"
            cur.execute("""
                INSERT INTO work_queue (
                    run_id, file_key, target_type, s3_raw_path, s3_curated_target, status, completed_at, error_message
                ) VALUES (
                    'silver_run', %s, 'SILVER_PARQUET', 's3://cms-lake/bronze/', %s, 'CURATED_SILVER', CURRENT_TIMESTAMP, %s
                );
            """, (entity, target_path, summary))
            conn.commit()
            logger.info("Recorded Silver curation in work_queue ledger.")
        conn.close()
    except Exception as e:
        logger.warning(f"Could not update ledger (non-blocking): {e}")

def main():
    logger.info("Starting High-Performance DuckDB Silver Curation Engine...")
    
    s3_endpoint = get_env_or_fail("S3_ENDPOINT")
    s3_bucket = get_env_or_fail("S3_BUCKET")
    access_key = get_env_or_fail("AWS_ACCESS_KEY_ID")
    secret_key = get_env_or_fail("AWS_SECRET_ACCESS_KEY")
    release_date = os.environ.get("RELEASE_DATE", "2026-11-03")
    
    con = duckdb.connect()
    configure_duckdb_s3(con, s3_endpoint, access_key, secret_key)
    
    res = curate_silver_practitioner_directory(con, s3_bucket, release_date)
    update_work_queue_ledger(res["entity"], res["rows"], res["duration"], res["path"])
    
    logger.info("Pipeline Finished Successfully! Silver Parquet is ready for OpenSearch and Search UI.")

if __name__ == "__main__":
    main()

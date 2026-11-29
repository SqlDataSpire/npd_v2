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
logger = logging.getLogger("stage_raw")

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
    logger.info("Configuring DuckDB S3 / httpfs connection...")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL json; LOAD json;")
    
    clean_host = s3_endpoint.replace("https://", "").replace("http://", "")
    use_ssl = s3_endpoint.startswith("https://")
    
    con.execute(f"SET s3_endpoint = '{clean_host}';")
    con.execute(f"SET s3_use_ssl = {'true' if use_ssl else 'false'};")
    con.execute("SET s3_url_style = 'path';")
    con.execute(f"SET s3_access_key_id = '{access_key}';")
    con.execute(f"SET s3_secret_access_key = '{secret_key}';")
    logger.info(f"DuckDB S3 configured -> {clean_host} (use_ssl={use_ssl}).")

def fetch_catalog_items(filter_name: str = None, order_by_smallest: bool = False) -> list:
    """
    Fetches the catalog files array from PostgreSQL file_catalog.
    Supports optional filtering (e.g. single entity) and sorting by compressed_bytes.
    """
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            query = "SELECT * FROM file_catalog WHERE current_status = 'ACTIVE'"
            params = []
            
            if filter_name:
                query += " AND (file_key ILIKE %s OR file_key ILIKE %s)"
                params.extend([f"%{filter_name}%", f"%{filter_name}.ndjson%"])
                
            if order_by_smallest:
                query += " ORDER BY compressed_bytes ASC"
            else:
                query += " ORDER BY file_key ASC"
                
            cur.execute(query, tuple(params))
            records = cur.fetchall()
            logger.info(f"Discovered {len(records)} active file(s) from catalog ledger.")
            return records
    finally:
        conn.close()

def update_catalog_record(file_key: str, bronze_s3_path: str, record_count: int, duration_sec: float):
    """
    Captures stage results and updates the work_queue ledger.
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            summary = f"Staged {record_count:,} records in {duration_sec:.1f}s to {bronze_s3_path}"
            cur.execute("""
                UPDATE work_queue SET
                    status = 'STAGED_BRONZE',
                    completed_at = CURRENT_TIMESTAMP,
                    error_message = %s
                WHERE file_key = %s AND status = 'PENDING';
            """, (summary, file_key))
            
            conn.commit()
            logger.info(f"Updated work_queue status -> STAGED_BRONZE for {file_key}.")
    finally:
        conn.close()

def stage_single_item(con: duckdb.DuckDBPyConnection, bucket: str, item: dict) -> dict:
    file_key = item["file_key"]
    raw_s3_path = item.get("last_s3_raw_path")
    release_date = str(item.get("last_release_date", "2026-11-03"))
    
    # Clean S3 path
    if not raw_s3_path:
        raw_s3_path = f"raw/{release_date}/{file_key}.zst"
    elif raw_s3_path.startswith("s3://") or raw_s3_path.startswith("s3a://"):
        raw_s3_path = raw_s3_path.replace(f"s3://{bucket}/", "").replace(f"s3a://{bucket}/", "")
        
    s3_input_uri = f"s3://{bucket}/{raw_s3_path}"
    
    # Extract clean entity name (e.g. '06-Practitioner.ndjson' -> 'practitioner')
    clean_name = file_key.split(".")[0].split("-")[-1].lower()
    bronze_dir_path = f"s3://{bucket}/bronze/{clean_name}/release_date={release_date}/"
    bronze_s3_file = f"{bronze_dir_path}data.parquet"
    
    logger.info(f"Staging [{file_key}] ({item.get('compressed_bytes', 0):,} bytes): {s3_input_uri} -> {bronze_s3_file}")
    
    start_time = datetime.now(timezone.utc)
    
    # DuckDB stream from .ndjson.zst direct to Snappy Parquet
    query = f"""
        COPY (
            SELECT 
                *,
                '{release_date}' AS _ingest_release_date,
                current_timestamp AS _staged_at
            FROM read_ndjson_objects('{s3_input_uri}')
        ) TO '{bronze_s3_file}' (
            FORMAT PARQUET, 
            COMPRESSION 'SNAPPY'
        );
    """
    con.execute(query)
    
    # Row count verification using native Python fetchone (zero numpy/pandas dependency)
    count_res = con.execute(f"SELECT count(*) FROM read_parquet('{bronze_s3_file}')").fetchone()
    total_rows = int(count_res[0]) if count_res else 0
    duration = (datetime.now(timezone.utc) - start_time).total_seconds()
    
    logger.info(f"Done: {file_key} -> {total_rows:,} records in {duration:.2f}s")
    
    # Capture results & update ledger
    update_catalog_record(file_key, bronze_dir_path, total_rows, duration)
    
    return {
        "file_key": file_key,
        "entity": clean_name,
        "rows": total_rows,
        "duration": duration,
        "path": bronze_s3_file
    }

def main():
    logger.info("Starting Catalog-Driven DuckDB Bronze Staging Engine...")
    
    s3_endpoint = get_env_or_fail("S3_ENDPOINT")
    s3_bucket = get_env_or_fail("S3_BUCKET")
    access_key = get_env_or_fail("AWS_ACCESS_KEY_ID")
    secret_key = get_env_or_fail("AWS_SECRET_ACCESS_KEY")
    
    # Optional filters passed via environment
    filter_entity = os.environ.get("FILTER_ENTITY")            # e.g. "Endpoint" or "Organization"
    order_smallest = os.environ.get("ORDER_SMALLEST", "false").lower() in ("true", "1", "yes")
    limit_count = os.environ.get("LIMIT_COUNT")                # e.g. "1" to test just smallest file
    
    con = duckdb.connect()
    configure_duckdb_s3(con, s3_endpoint, access_key, secret_key)
    
    # 1. Get manifest as array from PostgreSQL catalog ledger
    manifest_array = fetch_catalog_items(filter_name=filter_entity, order_by_smallest=order_smallest)
    
    # Check if running as a Kubernetes Indexed Job
    job_index_str = os.environ.get("JOB_COMPLETION_INDEX")
    if job_index_str is not None and job_index_str.isdigit():
        pod_idx = int(job_index_str)
        if pod_idx < len(manifest_array):
            manifest_array = [manifest_array[pod_idx]]
            logger.info(f"Running as Kubernetes Indexed Pod #{pod_idx}: assigned {manifest_array[0]['file_key']}")
        else:
            logger.warning(f"Indexed Pod #{pod_idx} exceeded catalog items ({len(manifest_array)}). Exiting cleanly.")
            sys.exit(0)
    elif limit_count and limit_count.isdigit():
        manifest_array = manifest_array[:int(limit_count)]
        logger.info(f"Limited processing to first {limit_count} item(s).")
        
    if not manifest_array:
        logger.warning("No catalog files matched the criteria. Exiting.")
        sys.exit(0)
        
    logger.info("Processing queue:")
    for idx, item in enumerate(manifest_array, 1):
        logger.info(f"  [{idx}/{len(manifest_array)}] {item['file_key']} (Size: {item.get('compressed_bytes', 0):,} bytes)")
        
    # 2. Loop over array, execute client stage function, capture results & update manifest
    results = []
    for item in manifest_array:
        try:
            res = stage_single_item(con, s3_bucket, item)
            results.append(res)
        except Exception as e:
            logger.error(f"Failed staging {item['file_key']}: {e}")
            raise
            
    logger.info(f"All {len(results)} item(s) staged and catalog ledger updated successfully!")

if __name__ == "__main__":
    main()

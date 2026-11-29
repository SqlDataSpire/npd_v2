import os
import sys
import logging
from datetime import datetime, timezone
import duckdb
import psycopg2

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
    logger.info("DuckDB S3 configured successfully.")

def stage_file_to_bronze(con: duckdb.DuckDBPyConnection, bucket: str, release_date: str, filename: str) -> dict:
    entity_name = filename.split(".")[0].split("-")[-1].lower()
    raw_s3_path = f"s3://{bucket}/raw/{release_date}/{filename}.zst"
    bronze_s3_path = f"s3://{bucket}/bronze/{entity_name}/release_date={release_date}/"
    
    logger.info(f"Staging {raw_s3_path} -> {bronze_s3_path}")
    
    # Direct streaming from .ndjson.zst to Snappy-compressed columnar Parquet
    query = f"""
        COPY (
            SELECT 
                *,
                '{release_date}' AS _ingest_release_date,
                current_timestamp AS _staged_at
            FROM read_ndjson_objects('{raw_s3_path}')
        ) TO '{bronze_s3_path}' (
            FORMAT PARQUET, 
            COMPRESSION 'SNAPPY',
            OVERWRITE_OR_IGNORE 1
        );
    """
    
    start_time = datetime.now(timezone.utc)
    con.execute(query)
    
    # Quick row count verification
    count_df = con.execute(f"SELECT count(*) AS total FROM read_parquet('{bronze_s3_path}*.parquet')").df()
    total_rows = int(count_df["total"].iloc[0])
    duration = (datetime.now(timezone.utc) - start_time).total_seconds()
    
    logger.info(f"Successfully staged {entity_name}: {total_rows} records in {duration:.2f}s")
    
    return {
        "entity_name": entity_name,
        "bronze_path": bronze_s3_path,
        "record_count": total_rows,
        "duration_seconds": duration
    }

def main():
    logger.info("Starting DuckDB Stage Raw (Bronze) Pipeline...")
    
    s3_endpoint = get_env_or_fail("S3_ENDPOINT")
    s3_bucket = get_env_or_fail("S3_BUCKET")
    access_key = get_env_or_fail("AWS_ACCESS_KEY_ID")
    secret_key = get_env_or_fail("AWS_SECRET_ACCESS_KEY")
    
    release_date = os.environ.get("RELEASE_DATE", "2026-11-03")
    target_files_env = os.environ.get("TARGET_FILES")
    
    con = duckdb.connect()
    configure_duckdb_s3(con, s3_endpoint, access_key, secret_key)
    
    # If explicit files passed in env, stage those; otherwise inspect catalog ledger
    if target_files_env:
        target_files = [f.strip() for f in target_files_env.split(",") if f.strip()]
    else:
        # Default core NPD v2 FHIR directory entities
        target_files = [
            "01-Practitioner.ndjson",
            "02-PractitionerRole.ndjson",
            "03-Organization.ndjson",
            "04-HealthcareService.ndjson"
        ]
    
    results = []
    for file_name in target_files:
        try:
            res = stage_file_to_bronze(con, s3_bucket, release_date, file_name)
            results.append(res)
        except Exception as e:
            logger.error(f"Failed staging {file_name}: {e}")
            raise
    
    logger.info("All raw entities successfully staged to Bronze Parquet:")
    for r in results:
        logger.info(f" - {r['entity_name']}: {r['record_count']:,} records -> {r['bronze_path']}")

if __name__ == "__main__":
    main()

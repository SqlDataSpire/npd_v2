import os
import sys
import logging
import requests
import boto3
import urllib3

from s3_streamer import stream_cms_file_to_s3
from ledger import PostgresLedger

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def get_env_or_fail(var_name: str) -> str:
    val = os.environ.get(var_name)
    if not val:
        logger.error(f"Missing required environment variable: {var_name}")
        sys.exit(1)
    return val

def main():
    logger.info("Starting Enterprise CMS Ingestion Engine...")

    # 1. Strictly read credentials from os.environ
    s3_endpoint = get_env_or_fail("S3_ENDPOINT")
    s3_bucket = get_env_or_fail("S3_BUCKET")
    access_key = get_env_or_fail("AWS_ACCESS_KEY_ID")
    secret_key = get_env_or_fail("AWS_SECRET_ACCESS_KEY")
    manifest_url = os.environ.get("MANIFEST_URL", "https://directory.cms.gov/downloads/manifest.json")

    db_host = get_env_or_fail("DB_HOST")
    db_port = get_env_or_fail("DB_PORT")
    db_name = get_env_or_fail("DB_NAME")
    db_user = get_env_or_fail("DB_USER")
    db_pass = get_env_or_fail("DB_PASSWORD")

    # 2. Connect to S3 & Postgres
    s3 = boto3.client(
        "s3",
        endpoint_url=s3_endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        verify=False
    )
    ledger = PostgresLedger(
        db_host=db_host,
        db_port=db_port,
        db_name=db_name,
        db_user=db_user,
        db_pass=db_pass
    )

    run_id = None
    try:
        # 3. Fetch Manifest
        logger.info(f"Fetching manifest from {manifest_url}...")
        resp = requests.get(manifest_url, timeout=30)
        resp.raise_for_status()
        manifest_data = resp.json()

        manifest_etag = resp.headers.get("ETag", "").strip('"')
        generated_at = manifest_data.get("generated_at", "unknown_date")
        release_date = generated_at.split("T")[0] if "T" in generated_at else generated_at[:10]
        manifest_files = manifest_data.get("files", {})

        # 4. Start Run in Database
        run_id = ledger.start_run(manifest_data, manifest_etag)

        # 5. Snapshot Manifest to S3
        snapshot_key = f"raw/{release_date}/manifest_snapshot_{run_id}.json"
        s3.put_object(Bucket=s3_bucket, Key=snapshot_key, Body=resp.content)

        # 6. Evaluate Drift (New, Modified, Unchanged, Deprecated)
        drift = ledger.evaluate_manifest_drift(run_id, manifest_files, release_date)
        files_to_stream = drift["new"] + drift["modified"]

        if not files_to_stream:
            logger.info("All files are up to date! Zero downloads required.")
        else:
            for file_key, meta in files_to_stream:
                logger.info(f"Processing candidate: {file_key}...")
                
                # Stream file to S3
                stream_res = stream_cms_file_to_s3(file_key, generated_at, s3, s3_bucket)
                s3_raw_path = stream_res["s3_key"]
                
                # Update Catalog
                ledger.upsert_file_catalog(
                    run_id=run_id,
                    file_key=file_key,
                    release_date=release_date,
                    s3_raw_path=s3_raw_path,
                    meta=meta,
                    etag=stream_res.get("etag", "")
                )

                # Queue Work Unit for Spark
                clean_target = f"curated/{file_key.replace('.ndjson', '').lower()}/"
                ledger.register_work_item(
                    run_id=run_id,
                    file_key=file_key,
                    s3_raw_path=s3_raw_path,
                    s3_curated_target=clean_target
                )

        # 7. Complete Run
        ledger.complete_run(run_id, drift)
        logger.info("Pipeline run successfully completed.")
        sys.exit(0)

    except Exception as e:
        logger.error(f"Ingestion run failed: {e}", exc_info=True)
        if run_id:
            ledger.fail_run(run_id, str(e))
        sys.exit(1)
    finally:
        ledger.close()

if __name__ == "__main__":
    main()
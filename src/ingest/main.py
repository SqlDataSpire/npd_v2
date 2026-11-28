import os
import sys
import logging
import requests
import urllib3
import boto3

from s3_streamer import stream_cms_file_to_s3
# suppress the onprem certificate error:::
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
    logger.info("Starting CMS Acquisition Worker...")

    # 1. Read config injected by Kubernetes
    s3_endpoint = get_env_or_fail("S3_ENDPOINT")
    s3_bucket = get_env_or_fail("S3_BUCKET")
    access_key = get_env_or_fail("AWS_ACCESS_KEY_ID")
    secret_key = get_env_or_fail("AWS_SECRET_ACCESS_KEY")
    manifest_url = os.environ.get("MANIFEST_URL", "https://directory.cms.gov/downloads/manifest.json")

    # 2. Fetch manifest
    logger.info(f"Fetching manifest from {manifest_url}...")
    resp = requests.get(manifest_url, timeout=30)
    resp.raise_for_status()
    manifest_data = resp.json()

    generated_at = manifest_data.get("generated_at", "unknown_date")
    files_dict = manifest_data.get("files", {})
    logger.info(f"Manifest fetched! Release: {generated_at}. Available files: {list(files_dict.keys())}")

    # 3. Connect to MinIO S3
    s3 = boto3.client(
        "s3",
        endpoint_url=s3_endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        verify=False
    )

    # 4. Save manifest snapshot to S3
    snapshot_key = "raw/manifests/latest_manifest.json"
    s3.put_object(Bucket=s3_bucket, Key=snapshot_key, Body=resp.content)
    logger.info(f"Snapshot written to s3://{s3_bucket}/{snapshot_key}")

    # 5. Test stream of our first file: 04-HealthcareService.ndjson
    target_file = "04-HealthcareService.ndjson"
    if target_file in files_dict:
        logger.info(f"Streaming target file: {target_file}...")
        result = stream_cms_file_to_s3(target_file, generated_at, s3, s3_bucket)
        logger.info(f"Result: {result}")
    else:
        logger.warning(f"Target file {target_file} not found in manifest!")

    logger.info("Pipeline completed successfully. Exiting code 0.")
    sys.exit(0)

if __name__ == "__main__":
    main()
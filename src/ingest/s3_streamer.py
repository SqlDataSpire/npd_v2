# Streams remote files to MinIO without local disk
import logging
import requests
import boto3

logger = logging.getLogger(__name__)

def stream_cms_file_to_s3(filename: str, generated_at: str, s3_client, bucket: str) -> dict:
    """
    Streams a .ndjson.zst file from directory.cms.gov directly into MinIO S3
    without writing any intermediate bytes to local disk.
    """
    base_url = "https://directory.cms.gov/downloads"
    download_url = f"{base_url}/{filename}.zst"
    
    # Extract date for partitioning (e.g. 2026-11-27)
    release_date = generated_at.split("T")[0] if "T" in generated_at else generated_at[:10]
    s3_key = f"raw/{release_date}/{filename}.zst"
    
    logger.info(f"Opening stream: {download_url} -> s3://{bucket}/{s3_key}")
    
    # 1. Open HTTP streaming connection
    with requests.get(download_url, stream=True, timeout=60) as response:
        response.raise_for_status()
        
        # Capture HTTP metadata from CMS server
        etag = response.headers.get("ETag", "").strip('"')
        content_length = response.headers.get("Content-Length", "unknown")
        logger.info(f"Connected. Upstream size: {content_length} bytes, ETag: {etag}")
        
        # In requests, response.raw needs decode_content=True to handle transfer-encoding
        response.raw.decode_content = True
        
        # 2. Stream directly to S3 via multipart upload
        s3_client.upload_fileobj(
            Fileobj=response.raw,
            Bucket=bucket,
            Key=s3_key,
            ExtraArgs={
                "Metadata": {
                    "source_url": download_url,
                    "release_date": release_date,
                    "upstream_etag": etag
                }
            }
        )
        
    logger.info(f"Stream complete! Stored at s3://{bucket}/{s3_key}")
    
    return {
        "filename": filename,
        "s3_key": s3_key,
        "release_date": release_date,
        "etag": etag,
        "content_length": content_length
    }
import os
import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def get_env_or_fail(var: str) -> str:
    v = os.environ.get(var)
    if not v:
        logger.error(f"Missing required environment variable: {var}")
        sys.exit(1)
    return v

def create_spark_session(s3_endpoint: str, access_key: str, secret_key: str) -> SparkSession:
    logger.info("Initializing SparkSession with Hadoop-AWS S3A connectors...")
    
    # Strip protocol prefix for S3A endpoint (S3A expects hostname:port)
    clean_endpoint = s3_endpoint.replace("https://", "").replace("http://", "")
    is_ssl = s3_endpoint.startswith("https://")

    return (
        SparkSession.builder
        .appName("CMS-FHIR-Transformer")
        # Core S3A Endpoint & Protocol
        .config("spark.hadoop.fs.s3a.endpoint", clean_endpoint)
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true" if is_ssl else "false")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Disable certificate path validation in the S3A client
        .config("spark.hadoop.fs.s3a.ssl.channel.mode", "default")
        .config("spark.hadoop.fs.s3a.experimental.aws.s3.client.factory.impl", "org.apache.hadoop.fs.s3a.DefaultS3ClientFactory")
        # Credentials
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        # Register the official ZStandardCodec
        .config("spark.hadoop.io.compression.codecs", "org.apache.hadoop.io.compress.GzipCodec,org.apache.hadoop.io.compress.DefaultCodec,org.apache.hadoop.io.compress.ZStandardCodec")
        # Performance & Retry tuning (fail fast instead of hanging)
        .config("spark.hadoop.fs.s3a.connection.timeout", "10000")
        .config("spark.hadoop.fs.s3a.attempts.maximum", "3")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )

def main():
    logger.info("Starting Spark Transformation Worker...")

    s3_endpoint = get_env_or_fail("S3_ENDPOINT")
    s3_bucket = get_env_or_fail("S3_BUCKET")
    access_key = get_env_or_fail("AWS_ACCESS_KEY_ID")
    secret_key = get_env_or_fail("AWS_SECRET_ACCESS_KEY")
    
    # Target our first queued dataset
    target_date = os.environ.get("RELEASE_DATE", "2026-11-03")
    target_file = os.environ.get("TARGET_FILE", "04-HealthcareService.ndjson.zst")
    
    raw_s3_path = f"s3a://{s3_bucket}/raw/{target_date}/{target_file}"
    curated_s3_path = f"s3a://{s3_bucket}/curated/healthcareservice/"

    spark = create_spark_session(s3_endpoint, access_key, secret_key)
    spark.sparkContext.setLogLevel("WARN")

    logger.info(f"Reading raw data from: {raw_s3_path}")
    
    # Spark 3.x natively reads .zst compressed json!
    df_raw = spark.read.json(raw_s3_path)

    logger.info("Schema inferred successfully:")
    df_raw.printSchema()

    record_count = df_raw.count()
    logger.info(f"Total raw records loaded: {record_count}")

    # Inspect the first 5 records
    logger.info("Sample preview:")
    df_raw.show(5, truncate=False)

    # Write to Curated Parquet
    logger.info(f"Writing curated Parquet to: {curated_s3_path}")
    df_raw.write.mode("overwrite").parquet(curated_s3_path)

    logger.info("Transformation & Curated Parquet write completed successfully!")
    spark.stop()
    sys.exit(0)

if __name__ == "__main__":
    main()
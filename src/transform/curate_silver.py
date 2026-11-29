import os
import sys
import logging
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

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

def get_env_or_fail(var: str) -> str:
    v = os.environ.get(var)
    if not v:
        logger.error(f"Missing required environment variable: {var}")
        sys.exit(1)
    return v

def build_spark_session(s3_endpoint: str, access_key: str, secret_key: str) -> SparkSession:
    logger.info("Initializing Distributed SparkSession for Silver Curation...")
    clean_endpoint = s3_endpoint.replace("https://", "").replace("http://", "")
    is_ssl = s3_endpoint.startswith("https://")

    return (
        SparkSession.builder
        .appName("NPD-v2-Silver-Curation")
        .config("spark.hadoop.fs.s3a.endpoint", clean_endpoint)
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true" if is_ssl else "false")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.ssl.channel.mode", "default")
        .config("spark.hadoop.fs.s3a.experimental.aws.s3.client.factory.impl", "org.apache.hadoop.fs.s3a.DefaultS3ClientFactory")
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        # Distributed shuffle partitions tuned for 5-node cluster
        .config("spark.sql.shuffle.partitions", "20")
        .getOrCreate()
    )

def curate_practitioner_directory(spark: SparkSession, s3_bucket: str, release_date: str):
    bronze_base = f"s3a://{s3_bucket}/bronze"
    silver_out = f"s3a://{s3_bucket}/silver/practitioner_directory/release_date={release_date}/"

    logger.info(f"Loading Bronze Parquet tables from {bronze_base}...")

    # 1. Read Bronze tables produced by DuckDB
    df_practitioners = spark.read.parquet(f"{bronze_base}/practitioner/release_date={release_date}/")
    df_roles = spark.read.parquet(f"{bronze_base}/practitionerrole/release_date={release_date}/")
    df_orgs = spark.read.parquet(f"{bronze_base}/organization/release_date={release_date}/")

    logger.info("Extracting core Practitioner attributes...")
    # Clean Practitioner: NPI, Name, Gender, Active
    # Extract NPI from identifier array where system = 'http://hl7.org/fhir/sid/us-npi'
    df_pract_clean = df_practitioners.select(
        F.col("id").alias("practitioner_id"),
        F.expr("filter(identifier, x -> x.system like '%us-npi%')[0].value").alias("npi"),
        F.concat_ws(" ", 
            F.expr("name[0].given[0]"), 
            F.expr("name[0].family")
        ).alias("provider_name"),
        F.expr("name[0].prefix[0]").alias("name_prefix"),
        F.expr("name[0].suffix[0]").alias("credential"),
        F.col("gender"),
        F.col("active").alias("is_active")
    ).filter(F.col("npi").isNotNull())

    logger.info("Extracting PractitionerRole specialties and organization links...")
    # Clean PractitionerRole: Links practitioner -> organization + specialties/taxonomies
    df_roles_clean = df_roles.select(
        F.col("id").alias("role_id"),
        F.regexp_replace(F.col("practitioner.reference"), "^Practitioner/", "").alias("practitioner_id"),
        F.regexp_replace(F.col("organization.reference"), "^Organization/", "").alias("organization_id"),
        # Extract specialty display or coding
        F.expr("transform(specialty, s -> s.coding[0].display)").alias("specialties"),
        F.expr("transform(specialty, s -> s.coding[0].code)").alias("taxonomy_codes")
    )

    logger.info("Extracting Organization metadata...")
    df_orgs_clean = df_orgs.select(
        F.col("id").alias("organization_id"),
        F.col("name").alias("organization_name"),
        F.expr("address[0].line[0]").alias("address_line"),
        F.expr("address[0].city").alias("city"),
        F.expr("address[0].state").alias("state"),
        F.expr("address[0].postalCode").alias("postal_code")
    )

    logger.info("Executing distributed joins across Bronze entities...")
    # Join Practitioner -> Role -> Organization
    df_silver = (
        df_pract_clean
        .join(df_roles_clean, on="practitioner_id", how="left")
        .join(df_orgs_clean, on="organization_id", how="left")
        .select(
            F.col("npi"),
            F.col("provider_name"),
            F.col("credential"),
            F.col("gender"),
            F.col("is_active"),
            F.col("specialties"),
            F.col("taxonomy_codes"),
            F.col("organization_name"),
            F.col("address_line"),
            F.col("city"),
            F.coalesce(F.col("state"), F.lit("UNKNOWN")).alias("state"),
            F.col("postal_code"),
            F.lit(release_date).alias("release_date"),
            F.current_timestamp().alias("curated_at")
        )
    )

    logger.info(f"Writing partitioned Silver Parquet to: {silver_out} (Partitioned by state)")
    (
        df_silver
        .write
        .mode("overwrite")
        .partitionBy("state")
        .parquet(silver_out)
    )

    logger.info("Silver curation finished successfully!")

def main():
    s3_endpoint = get_env_or_fail("S3_ENDPOINT")
    s3_bucket = get_env_or_fail("S3_BUCKET")
    access_key = get_env_or_fail("AWS_ACCESS_KEY_ID")
    secret_key = get_env_or_fail("AWS_SECRET_ACCESS_KEY")
    release_date = os.environ.get("RELEASE_DATE", "2026-11-03")

    spark = build_spark_session(s3_endpoint, access_key, secret_key)
    spark.sparkContext.setLogLevel("WARN")

    try:
        curate_practitioner_directory(spark, s3_bucket, release_date)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()

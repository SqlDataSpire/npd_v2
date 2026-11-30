import os
import duckdb
from dotenv import load_dotenv

load_dotenv()
config = os.environ

raw_endpoint = config.get("S3_ENDPOINT", "192.168.50.80:9000")
clean_endpoint = raw_endpoint.replace("http://", "").replace("https://", "")
use_ssl = raw_endpoint.startswith("https://")
bucket = config.get("S3_BUCKET", "cms-lake")

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(f"""
    SET s3_endpoint = '{clean_endpoint}';
    SET s3_use_ssl = {'true' if use_ssl else 'false'};
    SET s3_url_style = 'path';
    SET s3_access_key_id = '{config.get("AWS_ACCESS_KEY_ID", "")}';
    SET s3_secret_access_key = '{config.get("AWS_SECRET_ACCESS_KEY", "")}';
""")

silver_base = f"s3://{bucket}/silver/practitioner_directory/release_date=2026-11-03"

print("="*70)
print("1. TOTAL RECORDS IN SILVER DIRECTORY:")
print("="*70)
total = con.execute(f"SELECT count(*) FROM read_parquet('{silver_base}/*/*.parquet')").fetchone()[0]
print(f"Total curated provider records: {total:,}")

print("\n" + "="*70)
print("2. TOP 10 STATES BY PRACTITIONER COUNT:")
print("="*70)
df_states = con.execute(f"""
    SELECT state, count(*) as count 
    FROM read_parquet('{silver_base}/*/*.parquet') 
    GROUP BY state 
    ORDER BY count DESC 
    LIMIT 10
""").df()
print(df_states.to_string(index=False))

print("\n" + "="*70)
print("3. SAMPLE SILVER PROVIDER RECORDS:")
print("="*70)
df_sample = con.execute(f"""
    SELECT npi, provider_name, credential, specialty, organization_name, city, state 
    FROM read_parquet('{silver_base}/*/*.parquet') 
    WHERE specialty IS NOT NULL AND organization_name IS NOT NULL
    LIMIT 5
""").df()
print(df_sample.to_string(index=False))

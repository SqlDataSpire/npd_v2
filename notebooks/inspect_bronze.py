import os
import json
import duckdb
from pathlib import Path
from dotenv import load_dotenv
load_dotenv()

config = os.environ
## S3_ENDPOINT 
## S3_BUCKET 
## AWS_ACCESS_KEY_ID 
## AWS_SECRET_ACCESS_KEY 

# Clean S3 endpoint (strip http:// or https:// for DuckDB endpoint)
raw_endpoint = config.get("S3_ENDPOINT", "192.168.50.80:9000")
clean_endpoint = raw_endpoint.replace("http://", "").replace("https://", "")
use_ssl = raw_endpoint.startswith("https://")

# Connect to DuckDB and MinIO
con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(f"""
    SET s3_endpoint = '{clean_endpoint}';
    SET s3_use_ssl = {'true' if use_ssl else 'false'};
    SET s3_url_style = 'path';
    SET s3_access_key_id = '{config.get("AWS_ACCESS_KEY_ID", "")}';
    SET s3_secret_access_key = '{config.get("AWS_SECRET_ACCESS_KEY", "")}';
""")
base_url = f"s3://{config['S3_BUCKET']}/bronze"
print("="*60)
print("1. BRONZE PRACTITIONER SAMPLE:")
print("="*60)
row = con.execute(f"SELECT json FROM read_parquet('{base_url}/practitioner/release_date=2026-11-03/*.parquet') LIMIT 1").fetchone()
if row:
    d = json.loads(row[0])
    print(json.dumps(d, indent=2)[:1000] + "\n...")

print("\n" + "="*60)
print("2. BRONZE PRACTITIONER_ROLE SAMPLE:")
print("="*60)
row = con.execute(f"SELECT json FROM read_parquet('{base_url}/practitionerrole/release_date=2026-11-03/*.parquet') LIMIT 1").fetchone()
if row:
    d = json.loads(row[0])
    print(json.dumps(d, indent=2)[:1000] + "\n...")

print("\n" + "="*60)
print("3. BRONZE ORGANIZATION SAMPLE:")
print("="*60)
row = con.execute(f"SELECT json FROM read_parquet('{base_url}/organization/release_date=2026-11-03/*.parquet') LIMIT 1").fetchone()
if row:
    d = json.loads(row[0])
    print(json.dumps(d, indent=2)[:1000] + "\n...")

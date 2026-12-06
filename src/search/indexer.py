import os
import sys
import json
import logging
from pathlib import Path
import duckdb
import requests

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
logger = logging.getLogger("opensearch_indexer")

INDEX_NAME = os.environ.get("OPENSEARCH_INDEX", "practitioners")
BATCH_SIZE = int(os.environ.get("INDEX_BATCH_SIZE", "5000"))

INDEX_MAPPING = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "refresh_interval": "30s"
    },
    "mappings": {
        "properties": {
            "practitioner_id": {"type": "keyword"},
            "npi": {"type": "keyword"},
            "provider_name": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
            "credential": {"type": "keyword"},
            "gender": {"type": "keyword"},
            "is_active": {"type": "boolean"},
            "role_id": {"type": "keyword"},
            "specialty": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
            "taxonomy_code": {"type": "keyword"},
            "organization_id": {"type": "keyword"},
            "organization_name": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
            "address_line": {"type": "text"},
            "city": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
            "state": {"type": "keyword"},
            "postal_code": {"type": "keyword"},
            "npi_bucket": {"type": "keyword"},
            "release_date": {"type": "keyword"}
        }
    }
}

def get_env_or_fail(name: str) -> str:
    v = os.environ.get(name)
    if not v:
        logger.error(f"Missing required environment variable: {name}")
        sys.exit(1)
    return v

def ensure_index(opensearch_url: str):
    r = requests.head(f"{opensearch_url}/{INDEX_NAME}", timeout=10)
    if r.status_code == 404:
        logger.info(f"Creating OpenSearch index '{INDEX_NAME}'...")
        resp = requests.put(
            f"{opensearch_url}/{INDEX_NAME}",
            json=INDEX_MAPPING,
            timeout=15
        )
        resp.raise_for_status()
        logger.info(f"Index '{INDEX_NAME}' created.")
    else:
        logger.info(f"Index '{INDEX_NAME}' already exists.")

def configure_duckdb_s3(con: duckdb.DuckDBPyConnection, s3_endpoint: str, access_key: str, secret_key: str):
    con.execute("INSTALL httpfs; LOAD httpfs;")
    clean_host = s3_endpoint.replace("https://", "").replace("http://", "")
    use_ssl = s3_endpoint.startswith("https://")
    con.execute(f"SET s3_endpoint = '{clean_host}';")
    con.execute(f"SET s3_use_ssl = {'true' if use_ssl else 'false'};")
    con.execute("SET s3_url_style = 'path';")
    con.execute(f"SET s3_access_key_id = '{access_key}';")
    con.execute(f"SET s3_secret_access_key = '{secret_key}';")
    con.execute("SET preserve_insertion_order = false;")

def flush_bulk(opensearch_url: str, lines: list[str]) -> int:
    if not lines:
        return 0
    payload = "\n".join(lines) + "\n"
    resp = requests.post(
        f"{opensearch_url}/_bulk",
        data=payload.encode("utf-8"),
        headers={"Content-Type": "application/x-ndjson"},
        timeout=60
    )
    resp.raise_for_status()
    res_json = resp.json()
    if res_json.get("errors"):
        logger.warning("Bulk batch had partial item errors.")
    return len(lines) // 2

def index_bucket(con: duckdb.DuckDBPyConnection, opensearch_url: str, s3_bucket: str, release_date: str, npi_bucket: str):
    silver_glob = f"s3://{s3_bucket}/silver/practitioner_directory/release_date={release_date}/npi_bucket={npi_bucket}/*/*.parquet"
    logger.info(f"Streaming Silver Parquet from {silver_glob}...")

    cur = con.execute(f"""
        SELECT
            practitioner_id,
            npi,
            provider_name,
            credential,
            gender,
            is_active,
            role_id,
            specialty,
            taxonomy_code,
            organization_id,
            organization_name,
            address_line,
            city,
            state,
            postal_code,
            npi_bucket,
            release_date
        FROM read_parquet('{silver_glob}', hive_partitioning=true)
    """)

    cols = [d[0] for d in cur.description]
    lines = []
    total_indexed = 0

    while True:
        rows = cur.fetchmany(BATCH_SIZE)
        if not rows:
            break
        for row in rows:
            doc = dict(zip(cols, row))
            doc_id = f"{doc.get('npi')}_{doc.get('role_id') or '0'}"
            lines.append(json.dumps({"index": {"_index": INDEX_NAME, "_id": doc_id}}))
            lines.append(json.dumps(doc, default=str))
        total_indexed += flush_bulk(opensearch_url, lines)
        lines.clear()
        logger.info(f"Bucket [{npi_bucket}]: Indexed {total_indexed:,} documents...")

    logger.info(f"Completed Bucket [{npi_bucket}]: {total_indexed:,} total documents indexed.")

def main():
    s3_endpoint = get_env_or_fail("S3_ENDPOINT")
    s3_bucket = get_env_or_fail("S3_BUCKET")
    access_key = get_env_or_fail("AWS_ACCESS_KEY_ID")
    secret_key = get_env_or_fail("AWS_SECRET_ACCESS_KEY")
    release_date = os.environ.get("RELEASE_DATE", "2026-11-03")
    opensearch_url = os.environ.get("OPENSEARCH_URL", "http://127.0.0.1:9200").rstrip("/")

    ensure_index(opensearch_url)

    con = duckdb.connect()
    configure_duckdb_s3(con, s3_endpoint, access_key, secret_key)

    all_buckets = [str(i) for i in range(10, 20)]
    job_idx = os.environ.get("JOB_COMPLETION_INDEX")
    specific = os.environ.get("NPI_BUCKET")

    if job_idx is not None and job_idx.isdigit():
        idx = int(job_idx)
        target_buckets = [all_buckets[idx]] if idx < len(all_buckets) else []
    elif specific:
        target_buckets = [b.strip() for b in specific.split(",") if b.strip()]
    else:
        target_buckets = all_buckets

    for b in target_buckets:
        index_bucket(con, opensearch_url, s3_bucket, release_date, b)

    # Restore normal refresh interval after bulk load
    requests.put(
        f"{opensearch_url}/{INDEX_NAME}/_settings",
        json={"index": {"refresh_interval": "1s"}},
        timeout=10
    )
    logger.info("Indexing complete!")

if __name__ == "__main__":
    main()

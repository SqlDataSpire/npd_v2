# Metadata catalog tracking ETags & states
import logging
from datetime import datetime, timezone
import psycopg2
from psycopg2.extras import RealDictCursor

logger = logging.getLogger(__name__)

class PostgresLedger:
    def __init__(self, db_host: str, db_port: str, db_name: str, db_user: str, db_pass: str):
        self.conn_params = {
            "host": db_host,
            "port": db_port,
            "dbname": db_name,
            "user": db_user,
            "password": db_pass
        }
        self.conn = None
        self._connect()

    def _connect(self):
        try:
            self.conn = psycopg2.connect(**self.conn_params)
            self.conn.autocommit = False
            logger.info("Connected to PostgreSQL Catalog Ledger.")
        except Exception as e:
            logger.error(f"Failed to connect to catalog database: {e}")
            raise

    def start_run(self, manifest_data: dict, manifest_etag: str = "") -> str:
        now = datetime.now(timezone.utc)
        run_id = f"run_{now.strftime('%Y%m%d_%H%M%S')}"
        gen_at = manifest_data.get("generated_at")
        
        with self.conn.cursor() as cur:
            cur.execute("""
                INSERT INTO ingest_runs (
                    run_id, started_at, status, manifest_generated_at, manifest_etag, files_discovered
                ) VALUES (%s, %s, 'STARTED', %s, %s, %s)
            """, (run_id, now, gen_at, manifest_etag, len(manifest_data.get("files", {}))))
            self.conn.commit()
            
        logger.info(f"Initialized run: {run_id}")
        return run_id

    def evaluate_manifest_drift(self, run_id: str, manifest_files: dict, release_date: str) -> dict:
        categories = {"new": [], "modified": [], "unchanged": [], "deprecated": []}
        
        with self.conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM file_catalog WHERE current_status = 'ACTIVE';")
            existing_files = {row["file_key"]: row for row in cur.fetchall()}

            for file_key, meta in manifest_files.items():
                orig_bytes = meta.get("original_bytes", 0)
                comp_bytes = meta.get("compressed_bytes", 0)
                
                if file_key not in existing_files:
                    categories["new"].append((file_key, meta))
                else:
                    rec = existing_files[file_key]
                    if str(rec["last_release_date"]) != release_date or rec["compressed_bytes"] != comp_bytes:
                        categories["modified"].append((file_key, meta))
                    else:
                        categories["unchanged"].append(file_key)

            for file_key in existing_files:
                if file_key not in manifest_files:
                    categories["deprecated"].append(file_key)
                    cur.execute("""
                        UPDATE file_catalog 
                        SET current_status = 'DEPRECATED', last_seen_run_id = %s, last_updated = CURRENT_TIMESTAMP
                        WHERE file_key = %s;
                    """, (run_id, file_key))

            self.conn.commit()

        logger.info(
            f"Drift evaluation: New={len(categories['new'])}, "
            f"Modified={len(categories['modified'])}, "
            f"Unchanged={len(categories['unchanged'])}, "
            f"Deprecated={len(categories['deprecated'])}"
        )
        return categories

    def register_work_item(self, run_id: str, file_key: str, s3_raw_path: str, s3_curated_target: str) -> int:
        target_type = file_key.split("-")[-1].replace(".ndjson", "").upper()
        with self.conn.cursor() as cur:
            cur.execute("""
                INSERT INTO work_queue (
                    run_id, file_key, target_type, s3_raw_path, s3_curated_target, status
                ) VALUES (%s, %s, %s, %s, %s, 'PENDING')
                RETURNING work_id;
            """, (run_id, file_key, target_type, s3_raw_path, s3_curated_target))
            work_id = cur.fetchone()[0]
            self.conn.commit()
            
        logger.info(f"Queued work unit #{work_id} for {file_key} ({target_type})")
        return work_id

    def upsert_file_catalog(self, run_id: str, file_key: str, release_date: str, s3_raw_path: str, meta: dict, etag: str = ""):
        with self.conn.cursor() as cur:
            cur.execute("""
                INSERT INTO file_catalog (
                    file_key, first_seen_run_id, last_seen_run_id, current_status,
                    last_release_date, current_etag, compression, compressed_bytes,
                    original_bytes, last_s3_raw_path, last_updated
                ) VALUES (%s, %s, %s, 'ACTIVE', %s, %s, 'zstd', %s, %s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (file_key) DO UPDATE SET
                    last_seen_run_id = EXCLUDED.last_seen_run_id,
                    current_status = 'ACTIVE',
                    last_release_date = EXCLUDED.last_release_date,
                    current_etag = EXCLUDED.current_etag,
                    compressed_bytes = EXCLUDED.compressed_bytes,
                    original_bytes = EXCLUDED.original_bytes,
                    last_s3_raw_path = EXCLUDED.last_s3_raw_path,
                    last_updated = CURRENT_TIMESTAMP;
            """, (
                file_key, run_id, run_id, release_date, etag,
                meta.get("compressed_bytes", 0), meta.get("original_bytes", 0), s3_raw_path
            ))
            self.conn.commit()

    def complete_run(self, run_id: str, drift_stats: dict):
        with self.conn.cursor() as cur:
            cur.execute("""
                UPDATE ingest_runs SET
                    status = 'COMPLETED',
                    completed_at = CURRENT_TIMESTAMP,
                    files_new = %s,
                    files_modified = %s,
                    files_unchanged = %s,
                    files_deprecated = %s
                WHERE run_id = %s;
            """, (
                len(drift_stats["new"]),
                len(drift_stats["modified"]),
                len(drift_stats["unchanged"]),
                len(drift_stats["deprecated"]),
                run_id
            ))
            self.conn.commit()
        logger.info(f"Run {run_id} marked COMPLETED.")

    def fail_run(self, run_id: str, error_msg: str):
        try:
            with self.conn.cursor() as cur:
                cur.execute("""
                    UPDATE ingest_runs SET
                        status = 'FAILED',
                        completed_at = CURRENT_TIMESTAMP,
                        error_message = %s
                    WHERE run_id = %s;
                """, (error_msg, run_id))
                self.conn.commit()
        except Exception:
            pass

    def close(self):
        if self.conn:
            self.conn.close()
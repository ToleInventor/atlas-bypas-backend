"""Export surviving review data from PostgreSQL without modifying it."""
import argparse
import hashlib
import json
import os
from datetime import datetime, date, timezone
from decimal import Decimal
from pathlib import Path
import tempfile

import psycopg2
from psycopg2 import sql
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv

TABLES = (
    "users", "flr_batches", "flr_episodes", "flr_segments",
    "flr_assignments", "flr_segment_reviews", "flr_label_history",
    "flr_problem_reports", "flr_payouts",
)


def encode(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"Unsupported value type: {type(value).__name__}")


def write_private(path, content):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as out:
        out.write(content)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parent / "review_backups")
    args = parser.parse_args()
    load_dotenv(Path(__file__).resolve().parent / ".env")
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise SystemExit("DATABASE_URL is required.")
    args.output.mkdir(parents=True, exist_ok=True, mode=0o700)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    folder = Path(tempfile.mkdtemp(prefix=stamp + "-", dir=args.output))
    manifest = {"format_version": 1, "created_at": stamp, "tables": {}}
    conn = psycopg2.connect(url, connect_timeout=15)
    try:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn:
            for table in TABLES:
                name = table + ".jsonl"
                digest = hashlib.sha256()
                count = 0
                fd = os.open(folder / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "wb") as out:
                    with conn.cursor(name="export_" + table, cursor_factory=RealDictCursor) as cur:
                        cur.itersize = 1000
                        order = sql.SQL("assignment_id, segment_id") if table == "flr_segment_reviews" else sql.SQL("id")
                        cur.execute(sql.SQL("SELECT * FROM {} ORDER BY {}").format(
                            sql.Identifier("public", table), order))
                        for row in cur:
                            line = (json.dumps(dict(row), default=encode, ensure_ascii=False) + "\n").encode("utf-8")
                            out.write(line)
                            digest.update(line)
                            count += 1
                manifest["tables"][table] = {"file": name, "rows": count, "sha256": digest.hexdigest()}
    finally:
        conn.close()
    # A completed manifest marks a successful export.
    write_private(folder / "manifest.json", json.dumps(manifest, indent=2).encode("utf-8"))
    print("Export complete:", folder)
    for table, info in manifest["tables"].items():
        print(table, info["rows"])


if __name__ == "__main__":
    main()

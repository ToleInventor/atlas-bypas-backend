"""Preview or upload captured videos and link matching episodes. Never deletes files."""
import argparse
import json
import os
from pathlib import Path

from dotenv import load_dotenv
import psycopg2
from psycopg2.extras import RealDictCursor
from b2_storage import client

load_dotenv(Path(__file__).resolve().parent / ".env")
parser = argparse.ArgumentParser()
parser.add_argument("--directory", type=Path, default=Path(__file__).resolve().parent / "temp_uploads/videos")
parser.add_argument("--apply", action="store_true")
args = parser.parse_args()

with psycopg2.connect(os.environ["DATABASE_URL"], cursor_factory=RealDictCursor) as conn:
    for video in sorted(args.directory.rglob("*")):
        if video.suffix.lower() not in {".mp4", ".m4v", ".mov", ".webm"} or not video.is_file():
            continue
        sidecar = Path(str(video) + ".json")
        if not sidecar.exists():
            print("SKIP missing sidecar:", video.name)
            continue
        meta = json.loads(sidecar.read_text())
        batch = meta.get("batch_code")
        source = meta.get("source_key")
        episode_id = meta.get("source_episode_id")
        composite = f"{source}__{episode_id}" if source and episode_id else None
        # Legacy sidecars store the task key separately from the media ID.
        # Never match a shared task key when a media ID is available.
        keys = list(dict.fromkeys(k for k in (meta.get("episode_key"), composite,
                                               source if not episode_id else None) if k))
        with conn.cursor() as cur:
            cur.execute("""SELECT e.id, e.source_key FROM flr_episodes e
                JOIN flr_batches b ON b.id=e.batch_id
                WHERE b.batch_code=%s AND e.source_key = ANY(%s)""", (batch, keys))
            matches = cur.fetchall()
        if len(matches) != 1:
            print("SKIP ambiguous or missing episode:", video.name)
            continue
        key = "videos/" + video.name
        print(("UPLOAD" if args.apply else "PLAN"), video.name, "->", key, "episode", matches[0]["id"])
        if args.apply:
            storage, bucket = client()
            storage.upload_file(str(video), bucket, key,
                ExtraArgs={"ContentType": "video/webm" if video.suffix.lower() == ".webm" else "video/mp4"})
            if storage.head_object(Bucket=bucket, Key=key)["ContentLength"] != video.stat().st_size:
                raise RuntimeError("Uploaded size mismatch: " + video.name)
            with conn.cursor() as cur:
                cur.execute("UPDATE flr_episodes SET original_url=%s, preview_url=NULL WHERE id=%s",
                            ("b2:" + key, matches[0]["id"]))
            conn.commit()

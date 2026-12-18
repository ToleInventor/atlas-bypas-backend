"""
Recover FLR episode/video data from local video + adjacent .mp4.json sidecars.

Safe by default: performs a DRY RUN. Use --apply to write to PostgreSQL
and upload/link the video to private B2 storage.

The tool never deletes data, never overwrites existing segment rows, and
will not rebuild an episode that has assignment history.
"""
import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

import psycopg2
from psycopg2.extras import RealDictCursor

from dotenv import load_dotenv
from b2_storage import client as b2_client


VIDEO_EXTENSIONS = {".mp4", ".m4v", ".mov", ".webm"}
MAX_VIDEO_BYTES = 1024 * 1024 * 1024


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def candidate_episode_keys(meta):
    source = str(meta.get("source_key") or "").strip()
    source_episode_id = str(meta.get("source_episode_id") or "").strip()
    # Match the current import convention first. The task/source key alone is
    # intentionally excluded when a media-specific ID exists.
    candidates = [
        str(meta.get("episode_key") or "").strip(),
        f"{source}__{source_episode_id}" if source and source_episode_id else "",
    ]
    if not source_episode_id:
        candidates.append(source)
    return list(dict.fromkeys(k for k in candidates if k))


def validate_sidecar(video: Path, sidecar: Path):
    meta = json.loads(sidecar.read_text(encoding="utf-8"))
    if not isinstance(meta, dict):
        raise ValueError("sidecar root must be a JSON object")

    batch_code = str(meta.get("batch_code") or "").strip()
    keys = candidate_episode_keys(meta)
    if not batch_code:
        raise ValueError("sidecar is missing batch_code")
    if not keys:
        raise ValueError("sidecar has no usable episode_key/source_key identity")

    size = video.stat().st_size
    if size <= 0 or size > MAX_VIDEO_BYTES:
        raise ValueError(f"video size is invalid or exceeds 1 GiB: {size}")

    expected_hash = str(meta.get("sha256") or "").strip().lower()
    actual_hash = sha256_file(video)
    if expected_hash and expected_hash != actual_hash:
        raise ValueError(
            f"SHA-256 mismatch (sidecar={expected_hash}, local={actual_hash}); refusing recovery"
        )
    expected_bytes = meta.get("bytes")
    if expected_bytes is not None and int(expected_bytes) != size:
        raise ValueError(
            f"byte-size mismatch (sidecar={expected_bytes}, local={size}); refusing recovery"
        )
    return meta, batch_code, keys, actual_hash, size


def inspect_target(conn, batch_code, keys):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, batch_code, source_name, status, pay_cents "
            "FROM flr_batches WHERE batch_code = %s",
            (batch_code,),
        )
        batch = cur.fetchone()
        if not batch:
            return None, [], "batch not found"

        cur.execute(
            """SELECT e.id, e.source_key, e.description, e.duration_ms,
                      e.original_url, e.preview_url,
                      (SELECT COUNT(*) FROM flr_segments s WHERE s.episode_id=e.id) AS segment_count,
                      (SELECT COUNT(*) FROM flr_assignments a WHERE a.episode_id=e.id) AS assignment_count
               FROM flr_episodes e
               WHERE e.batch_id=%s AND e.source_key = ANY(%s)
               ORDER BY e.id""",
            (batch["id"], keys),
        )
        matches = cur.fetchall()
        if len(matches) == 1:
            return batch, matches, None
        if len(matches) > 1:
            return batch, matches, "ambiguous episode identity (multiple matching rows)"
        return batch, [], "episode not found"


def normalize_segments(meta):
    segments = meta.get("segments")
    if not isinstance(segments, list) or not segments:
        return []
    normalized = []
    seen_ordinals = set()
    for index, item in enumerate(segments, start=1):
        if not isinstance(item, dict):
            raise ValueError(f"segment {index} is not an object")
        ordinal = int(item.get("ordinal", index))
        start_ms = int(item.get("start_ms", 0))
        end_ms = int(item.get("end_ms", 0))
        label = str(item.get("original_label") or "")
        if ordinal < 1 or start_ms < 0 or end_ms <= start_ms or len(label) > 4000:
            raise ValueError(f"segment {index} has invalid ordinal/time/label")
        if ordinal in seen_ordinals:
            raise ValueError(f"duplicate segment ordinal: {ordinal}")
        seen_ordinals.add(ordinal)
        normalized.append((ordinal, start_ms, end_ms, label))
    return normalized


def recover_one(conn, video, apply, storage_state):
    sidecar = Path(str(video) + ".json")
    if not sidecar.is_file():
        print(f"SKIP  {video.name}: adjacent sidecar missing")
        return

    try:
        meta, batch_code, keys, digest, size = validate_sidecar(video, sidecar)
        segments = normalize_segments(meta)
        batch, matches, issue = inspect_target(conn, batch_code, keys)

        if issue == "batch not found":
            print(f"SKIP  {video.name}: batch {batch_code!r} does not exist")
            return
        if issue == "ambiguous episode identity (multiple matching rows)":
            print(f"SKIP  {video.name}: {issue}; keys={keys}")
            return

        if issue == "episode not found":
            if not segments:
                print(
                    f"SKIP  {video.name}: episode missing and sidecar has no segments; "
                    "cannot safely recreate the episode"
                )
                return
            print(
                f"{'CREATE' if apply else 'PLAN CREATE'} episode "
                f"{batch_code}/{keys[0]} with {len(segments)} segments"
            )
            if not apply:
                return
            source_key = next((key for key in keys if key), None)
            duration_ms = max(0, int(meta.get("duration_ms") or 0))
            description = meta.get("description")
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """INSERT INTO flr_episodes
                           (batch_id, source_key, description, duration_ms)
                           VALUES (%s, %s, %s, %s) RETURNING id""",
                        (batch["id"], source_key, description, duration_ms),
                    )
                    episode_id = cur.fetchone()["id"]
                    for ordinal, start_ms, end_ms, label in segments:
                        cur.execute(
                            """INSERT INTO flr_segments
                               (episode_id, ordinal, start_ms, end_ms, original_label)
                               VALUES (%s, %s, %s, %s, %s)""",
                            (episode_id, ordinal, start_ms, end_ms, label),
                        )
            batch, matches, issue = inspect_target(conn, batch_code, [source_key])
            if issue or len(matches) != 1:
                print(f"WARNING {video.name}: episode created but re-query failed: {issue}")
                return

        episode = matches[0]
        existing_segment_count = int(episode["segment_count"])
        assignment_count = int(episode["assignment_count"])
        if not existing_segment_count and segments:
            if assignment_count:
                print(
                    f"SKIP  {video.name}: episode {episode['id']} has assignment history; "
                    "refusing to rebuild its segments"
                )
                return
            print(f"{'RESTORE' if apply else 'PLAN RESTORE'} {len(segments)} segments "
                  f"for episode {episode['id']}")
            if apply:
                with conn:
                    with conn.cursor() as cur:
                        for ordinal, start_ms, end_ms, label in segments:
                            cur.execute(
                                """INSERT INTO flr_segments
                                   (episode_id, ordinal, start_ms, end_ms, original_label)
                                   VALUES (%s, %s, %s, %s, %s)
                                   ON CONFLICT (episode_id, ordinal) DO NOTHING""",
                                (episode["id"], ordinal, start_ms, end_ms, label),
                            )
        elif segments and existing_segment_count:
            print(f"KEEP  {video.name}: {existing_segment_count} DB segments already exist; "
                  "sidecar segments were not applied")

        # The filename is retained as the B2 object key, matching the existing
        # migration script's videos/<filename> convention.
        object_key = "videos/" + video.name
        content_type = {
            ".webm": "video/webm",
            ".mov": "video/quicktime",
        }.get(video.suffix.lower(), "video/mp4")

        current_url = episode.get("original_url") or ""
        if current_url == "b2:" + object_key:
            print(f"OK    {video.name}: database already points to {object_key}")
        else:
            print(f"{'LINK' if apply else 'PLAN LINK'} {video.name} -> {object_key} "
                  f"(episode {episode['id']})")

        if not apply:
            print(f"      batch={batch_code}, episode_key={episode['source_key']}, "
                  f"bytes={size}, sha256={digest}")
            return

        if storage_state[0] is None:
            storage_state[0], storage_state[1] = b2_client()

        storage, bucket = storage_state
        # Avoid silently replacing an existing object. If one exists, only
        # accept it when its size agrees with the local file.
        try:
            head = storage.head_object(Bucket=bucket, Key=object_key)
        except Exception as exc:
            response = getattr(exc, "response", {}) or {}
            status = (response.get("ResponseMetadata", {}) or {}).get("HTTPStatusCode")
            code = (response.get("Error", {}) or {}).get("Code")
            if status != 404 and code not in ("404", "NoSuchKey", "NotFound"):
                raise
            head = None

        if head:
            if int(head.get("ContentLength", -1)) != size:
                raise RuntimeError(
                    f"B2 object {object_key} already exists with a different size; "
                    "not overwriting it"
                )
            print(f"      B2 object exists with matching size; upload skipped")
        else:
            storage.upload_file(
                str(video), bucket, object_key,
                ExtraArgs={"ContentType": content_type},
            )
            uploaded = storage.head_object(Bucket=bucket, Key=object_key)
            if int(uploaded["ContentLength"]) != size:
                raise RuntimeError("B2 upload size verification failed")
            print(f"      uploaded and size-verified in B2")

        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """UPDATE flr_episodes
                       SET original_url=%s, preview_url=NULL
                       WHERE id=%s""",
                    ("b2:" + object_key, episode["id"]),
                )
        print(f"DONE  {video.name}: recovered episode link")

    except Exception as exc:
        print(f"ERROR {video.name}: {type(exc).__name__}: {exc}")


def main():
    parser = argparse.ArgumentParser(
        description="Recover FLR episode metadata and video links from sidecar files."
    )
    parser.add_argument(
        "--directory", type=Path,
        default=Path(__file__).resolve().parent / "temp_uploads" / "videos",
        help="Folder containing videos and adjacent <video>.json sidecars",
    )
    parser.add_argument(
        "--apply", action="store_true",
        help="Apply database changes and upload/link videos to B2 (default is dry-run)",
    )
    args = parser.parse_args()

    load_dotenv(Path(__file__).resolve().parent / ".env")
    if not os.environ.get("DATABASE_URL"):
        parser.error("DATABASE_URL is missing; put it in the .env beside this script")

    directory = args.directory.expanduser().resolve()
    if not directory.is_dir():
        parser.error(f"video directory does not exist: {directory}")

    print(f"Mode: {'APPLY' if args.apply else 'DRY RUN'}")
    print(f"Folder: {directory}")
    print("No files will be deleted. Existing segment rows are never overwritten.\n")

    storage_state = [None, None]
    with psycopg2.connect(
        os.environ["DATABASE_URL"], cursor_factory=RealDictCursor
    ) as conn:
        videos = sorted(
            p for p in directory.rglob("*")
            if p.is_file() and p.suffix.lower() in VIDEO_EXTENSIONS
        )
        if not videos:
            print("No supported video files found.")
            return
        for video in videos:
            recover_one(conn, video, args.apply, storage_state)


if __name__ == "__main__":
    main()

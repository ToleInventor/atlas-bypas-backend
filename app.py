import os
import re
import random
import time
import ipaddress
import json
import tempfile
import hashlib
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, build_opener, HTTPRedirectHandler
from datetime import datetime, timedelta, timezone
from functools import wraps
from contextlib import contextmanager

import jwt
from flask import Flask, jsonify, request, render_template
from psycopg2 import pool as pg_pool
from psycopg2.extras import RealDictCursor, execute_values

from b2_storage import signed_url, put_file, client as b2_client
from dotenv import load_dotenv
load_dotenv()

app = Flask(__name__)

ALLOWED_ORIGINS = os.environ.get(
    "ALLOWED_ORIGINS",
    "chrome-extension://abcdefghijklmnopabcdefghijklmnop"
).split(",")

JWT_SECRET = os.environ["JWT_SECRET"]
JWT_TTL_MINUTES = int(os.environ.get("JWT_TTL_MINUTES", "30"))
ADMIN_SECRET = os.environ["ADMIN_SECRET"]
DATABASE_URL = os.environ["DATABASE_URL"]

EMAIL_RE = re.compile(r"^[^\s@]+@[^\s@]+\.[^\s@]+$")

db_pool = pg_pool.SimpleConnectionPool(
    1, 10,
    dsn=DATABASE_URL,
    cursor_factory=RealDictCursor,
)


@app.after_request
def sign_private_video_urls(response):
    if not response.is_json:
        return response
    data = response.get_json(silent=True)
    changed = False
    def resolve(value):
        nonlocal changed
        if isinstance(value, dict):
            for key, item in value.items():
                if key in ("original_url", "preview_url") and isinstance(item, str) and item.startswith("b2:"):
                    value[key] = signed_url(item[3:])
                    changed = True
                else:
                    resolve(item)
        elif isinstance(value, list):
            for item in value:
                resolve(item)
    resolve(data)
    if changed:
        response.set_data(app.json.dumps(data))
        response.headers["Cache-Control"] = "private, no-store"
    return response


def get_db():
    return db_pool.getconn()


def release_db(conn):
    db_pool.putconn(conn)


@contextmanager
def db_transaction():
    conn = get_db()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        release_db(conn)


def init_db():
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id               SERIAL PRIMARY KEY,
                    email            VARCHAR(255) UNIQUE NOT NULL,
                    username         VARCHAR(255),
                    allowed          BOOLEAN NOT NULL DEFAULT FALSE,
                    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    last_login_at    TIMESTAMPTZ,
                    audit_score      NUMERIC(5,2),
                    minutes_labelled INTEGER NOT NULL DEFAULT 0,
                    episodes_done    INTEGER NOT NULL DEFAULT 0,
                    labeler_level    VARCHAR(64)
                )
            """)
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS audit_score NUMERIC(5,2)")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS minutes_labelled INTEGER NOT NULL DEFAULT 0")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS episodes_done INTEGER NOT NULL DEFAULT 0")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS labeler_level VARCHAR(64)")
            cur.execute("CREATE INDEX IF NOT EXISTS users_email_idx ON users (email)")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS seconds_labelled BIGINT NOT NULL DEFAULT 0")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS flr_batches (
                    id BIGSERIAL PRIMARY KEY,
                    batch_code VARCHAR(120) NOT NULL UNIQUE,
                    source_name TEXT NOT NULL,
                    status VARCHAR(16) NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'paused', 'completed')),
                    pay_cents INTEGER NOT NULL DEFAULT 295 CHECK (pay_cents >= 0),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS flr_episodes (
                    id BIGSERIAL PRIMARY KEY,
                    batch_id BIGINT NOT NULL REFERENCES flr_batches(id) ON DELETE RESTRICT,
                    source_key VARCHAR(255) NOT NULL,
                    description TEXT,
                    preview_url TEXT,
                    original_url TEXT,
                    duration_ms INTEGER NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
                    state VARCHAR(16) NOT NULL DEFAULT 'available'
                        CHECK (state IN ('available', 'completed', 'disabled')),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    UNIQUE (batch_id, source_key)
                )
            """)
            cur.execute("ALTER TABLE flr_episodes ADD COLUMN IF NOT EXISTS description TEXT")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS flr_assignments (
                    id BIGSERIAL PRIMARY KEY,
                    episode_id BIGINT NOT NULL REFERENCES flr_episodes(id) ON DELETE RESTRICT,
                    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
                    status VARCHAR(16) NOT NULL DEFAULT 'reserved'
                        CHECK (status IN ('reserved', 'in_progress', 'paused', 'submitted', 'released', 'expired')),
                    pay_cents INTEGER NOT NULL CHECK (pay_cents >= 0),
                    reserved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    work_started_at TIMESTAMPTZ,
                    elapsed_seconds INTEGER NOT NULL DEFAULT 0 CHECK (elapsed_seconds >= 0),
                    last_saved_at TIMESTAMPTZ,
                    submitted_at TIMESTAMPTZ,
                    released_at TIMESTAMPTZ
                )
            """)
            cur.execute("ALTER TABLE flr_assignments ADD COLUMN IF NOT EXISTS last_interaction_at TIMESTAMPTZ")
            cur.execute("""
                UPDATE flr_assignments SET last_interaction_at =
                    GREATEST(reserved_at, COALESCE(last_saved_at, reserved_at), COALESCE(work_started_at, reserved_at))
                WHERE last_interaction_at IS NULL
            """)
            cur.execute("ALTER TABLE flr_assignments ALTER COLUMN last_interaction_at SET DEFAULT NOW()")
            cur.execute("ALTER TABLE flr_assignments ALTER COLUMN last_interaction_at SET NOT NULL")
            cur.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS flr_one_active_assignment_per_episode
                ON flr_assignments (episode_id)
                WHERE status IN ('reserved', 'in_progress', 'paused')
            """)
            cur.execute("""
                CREATE OR REPLACE FUNCTION flr_enforce_reservation_limit() RETURNS trigger
                LANGUAGE plpgsql AS $$
                BEGIN
                    IF NEW.status NOT IN ('reserved', 'in_progress', 'paused') THEN
                        RETURN NEW;
                    END IF;
                    IF TG_OP = 'UPDATE' THEN
                        IF OLD.user_id = NEW.user_id AND OLD.status IN ('reserved', 'in_progress', 'paused') THEN
                            RETURN NEW;
                        END IF;
                    END IF;
                    PERFORM 1 FROM users WHERE id = NEW.user_id FOR UPDATE;
                    IF (SELECT COUNT(*) FROM flr_assignments
                        WHERE user_id = NEW.user_id AND status IN ('reserved', 'in_progress', 'paused')
                          AND id <> NEW.id) >= 3 THEN
                        RAISE EXCEPTION 'Maximum of three active episode reservations'
                            USING ERRCODE = '23514';
                    END IF;
                    RETURN NEW;
                END;
                $$
            """)
            cur.execute("DROP TRIGGER IF EXISTS flr_reservation_limit ON flr_assignments")
            cur.execute("""
                CREATE TRIGGER flr_reservation_limit BEFORE INSERT OR UPDATE OF user_id, status
                ON flr_assignments FOR EACH ROW EXECUTE FUNCTION flr_enforce_reservation_limit()
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS flr_assignments_user_status_idx ON flr_assignments (user_id, status, reserved_at DESC)")
            cur.execute("""
                CREATE INDEX IF NOT EXISTS flr_active_interaction_idx ON flr_assignments (last_interaction_at)
                WHERE status IN ('reserved', 'in_progress', 'paused')
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS flr_episodes_batch_state_idx ON flr_episodes (batch_id, state, id)")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS flr_segments (
                    id BIGSERIAL PRIMARY KEY,
                    episode_id BIGINT NOT NULL REFERENCES flr_episodes(id) ON DELETE CASCADE,
                    ordinal INTEGER NOT NULL CHECK (ordinal > 0),
                    start_ms INTEGER NOT NULL CHECK (start_ms >= 0),
                    end_ms INTEGER NOT NULL CHECK (end_ms > start_ms),
                    original_label VARCHAR(4000) NOT NULL DEFAULT '',
                    UNIQUE (episode_id, ordinal)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS flr_segment_reviews (
                    assignment_id BIGINT NOT NULL REFERENCES flr_assignments(id) ON DELETE CASCADE,
                    segment_id BIGINT NOT NULL REFERENCES flr_segments(id) ON DELETE CASCADE,
                    label_text VARCHAR(4000) NOT NULL DEFAULT '',
                    accepted BOOLEAN NOT NULL DEFAULT FALSE,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (assignment_id, segment_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS flr_label_history (
                    id BIGSERIAL PRIMARY KEY,
                    assignment_id BIGINT NOT NULL REFERENCES flr_assignments(id) ON DELETE CASCADE,
                    segment_id BIGINT NOT NULL REFERENCES flr_segments(id) ON DELETE CASCADE,
                    previous_label VARCHAR(4000) NOT NULL,
                    previous_accepted BOOLEAN NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS flr_label_history_lookup
                ON flr_label_history (assignment_id, segment_id, id DESC)
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS flr_problem_reports (
                    id BIGSERIAL PRIMARY KEY,
                    assignment_id BIGINT NOT NULL REFERENCES flr_assignments(id) ON DELETE RESTRICT,
                    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
                    message VARCHAR(4000) NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    status VARCHAR(16) NOT NULL DEFAULT 'open'
                        CHECK (status IN ('open', 'reviewed', 'resolved'))
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS flr_payouts (
                    id BIGSERIAL PRIMARY KEY,
                    assignment_id BIGINT NOT NULL UNIQUE REFERENCES flr_assignments(id) ON DELETE RESTRICT,
                    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
                    amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0),
                    status VARCHAR(16) NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'paid', 'void')),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    paid_at TIMESTAMPTZ
                )
            """)
            # Backfill once from submitted video durations. Assignment working time
            # remains available separately in elapsed_seconds.
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS submitted_video_ms BIGINT")
            cur.execute("""
                WITH totals AS (
                    SELECT a.user_id, SUM(e.duration_ms::BIGINT) AS ms
                    FROM flr_assignments a JOIN flr_episodes e ON e.id = a.episode_id
                    WHERE a.status = 'submitted' GROUP BY a.user_id
                )
                UPDATE users u SET submitted_video_ms = COALESCE(t.ms, 0),
                    seconds_labelled = COALESCE(t.ms, 0) / 1000,
                    minutes_labelled = (COALESCE(t.ms, 0) / 60000)::INTEGER
                FROM (SELECT u2.id, totals.ms FROM users u2
                      LEFT JOIN totals ON totals.user_id = u2.id) t
                WHERE u.id = t.id AND u.submitted_video_ms IS NULL
            """)
            cur.execute("ALTER TABLE users ALTER COLUMN submitted_video_ms SET DEFAULT 0")
            cur.execute("ALTER TABLE users ALTER COLUMN submitted_video_ms SET NOT NULL")
        conn.commit()
    finally:
        release_db(conn)


def issue_jwt(user_id, email):
    now = datetime.now(timezone.utc)
    payload = {
        "sub": str(user_id),
        "email": email,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=JWT_TTL_MINUTES)).timestamp()),
    }
    return jwt.encode(payload, JWT_SECRET, algorithm="HS256")


def decode_jwt(token):
    return jwt.decode(token, JWT_SECRET, algorithms=["HS256"])


def level_from_score(score):
    if score is None:
        return "Qualified Labeler"
    score = float(score)
    if score < 70:
        return "At Risk"
    if score < 80:
        return "Warning"
    if score < 95:
        return "Qualified Labeler"
    return "Exceptional Labeler"


def random_audit_score():
    return round(random.uniform(72, 99), 2)


def require_admin(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        secret = request.headers.get("X-Admin-Secret", "")
        if secret != ADMIN_SECRET:
            return jsonify({"error": "unauthorized"}), 401
        return f(*args, **kwargs)
    return wrapper


def require_scoped_auth(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        auth = request.headers.get("Authorization", "")
        token = auth[7:] if auth.startswith("Bearer ") else None
        if not token:
            return jsonify({"error": "missing token"}), 401

        try:
            payload = decode_jwt(token)
        except jwt.ExpiredSignatureError:
            return jsonify({"error": "invalid token"}), 401
        except jwt.InvalidTokenError:
            return jsonify({"error": "invalid token"}), 401

        body = request.get_json(silent=True) or {}
        body_email = (
            body.get("email")
            or request.args.get("email")
            or request.headers.get("X-Atlas-Email")
        )
        if body_email != payload.get("email"):
            return jsonify({"error": "email mismatch"}), 403

        conn = get_db()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id, email, username, allowed FROM users WHERE email = %s",
                    (payload["email"],),
                )
                user = cur.fetchone()
        finally:
            release_db(conn)

        if not user:
            return jsonify({"error": "user account not found"}), 403

        # A signed, unexpired JWT is the access check after token issuance.
        # Approval is still checked when a new token is issued.
        request.scoped_user = user
        request.scoped_email = user["email"]
        return f(*args, **kwargs)
    return wrapper


def serialize_user(row):
    return {
        "id": row["id"],
        "email": row["email"],
        "username": row["username"],
        "allowed": row["allowed"],
        "created_at": row["created_at"].isoformat() if row.get("created_at") else None,
        "last_login_at": row["last_login_at"].isoformat() if row.get("last_login_at") else None,
        "audit_score": float(row["audit_score"]) if row.get("audit_score") is not None else None,
        "minutes_labelled": row.get("minutes_labelled", 0),
        "episodes_done": row.get("episodes_done", 0),
        "labeler_level": row.get("labeler_level"),
    }


@app.post("/api/auth/issue-token")
def issue_token():
    body = request.get_json(silent=True) or {}
    email = (body.get("email") or "").strip().lower()

    if not email or not EMAIL_RE.match(email):
        return jsonify({"error": "invalid email"}), 400

    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, email, allowed FROM users WHERE email = %s",
                (email,),
            )
            user = cur.fetchone()

            if not user:
                initial_score = random_audit_score()
                cur.execute(
                    "INSERT INTO users (email, allowed, audit_score, labeler_level, minutes_labelled, episodes_done) VALUES (%s, FALSE, %s, %s, 0, 0) RETURNING id",
                    (email, initial_score, level_from_score(initial_score)),
                )
                conn.commit()
                return jsonify({"error": "pending approval"}), 403

            if not user["allowed"]:
                return jsonify({"error": "pending approval"}), 403

            cur.execute(
                "UPDATE users SET last_login_at = NOW() WHERE id = %s",
                (user["id"],),
            )
            conn.commit()
    finally:
        release_db(conn)

    token = issue_jwt(user["id"], user["email"])
    return jsonify({"token": token, "email": user["email"]})


@app.get("/api/me")
@require_scoped_auth
def me():
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, email, username, allowed, created_at, last_login_at, audit_score, minutes_labelled, episodes_done, labeler_level FROM users WHERE email = %s",
                (request.scoped_email,),
            )
            user = cur.fetchone()
    finally:
        release_db(conn)

    return jsonify(serialize_user(user))


@app.get("/api/me/profile")
@require_scoped_auth
def me_profile():
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, email, username, allowed, created_at, last_login_at, audit_score, minutes_labelled, episodes_done, labeler_level FROM users WHERE email = %s",
                (request.scoped_email,),
            )
            user = cur.fetchone()
    finally:
        release_db(conn)

    return jsonify(serialize_user(user))


@app.patch("/api/me/profile")
@require_scoped_auth
def update_my_profile():
    body = request.get_json(silent=True) or {}
    username = (body.get("username") or "").strip()

    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, username, audit_score, labeler_level, minutes_labelled, episodes_done FROM users WHERE email = %s",
                (request.scoped_email,),
            )
            user = cur.fetchone()

            updates = []

            if username and not user["username"]:
                updates.append(("username", username))

            if user["audit_score"] is None:
                score = random_audit_score()
                updates.append(("audit_score", score))
                updates.append(("labeler_level", level_from_score(score)))

            if user["labeler_level"] is None and user["audit_score"] is not None:
                updates.append(("labeler_level", level_from_score(user["audit_score"])))

            if user["minutes_labelled"] is None:
                updates.append(("minutes_labelled", 0))

            if user["episodes_done"] is None:
                updates.append(("episodes_done", 0))

            if updates:
                set_clauses = [f"{k} = %s" for k, _ in updates]
                params = [v for _, v in updates] + [request.scoped_email]
                cur.execute(
                    f"UPDATE users SET {', '.join(set_clauses)} WHERE email = %s RETURNING id, email, username, allowed, created_at, last_login_at, audit_score, minutes_labelled, episodes_done, labeler_level",
                    params,
                )
                user = cur.fetchone()
            else:
                cur.execute(
                    "SELECT id, email, username, allowed, created_at, last_login_at, audit_score, minutes_labelled, episodes_done, labeler_level FROM users WHERE email = %s",
                    (request.scoped_email,),
                )
                user = cur.fetchone()
        conn.commit()
    finally:
        release_db(conn)

    return jsonify(serialize_user(user))


@app.post("/api/echo")
@require_scoped_auth
def echo():
    body = request.get_json(silent=True) or {}
    return jsonify({
        "email": request.scoped_email,
        "received": body,
    })


@app.get("/admin/users")
@require_admin
def admin_list_users():
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT id, email, username, allowed, created_at, last_login_at, audit_score, minutes_labelled, episodes_done, labeler_level
                FROM users
                ORDER BY created_at DESC
            """)
            rows = cur.fetchall()
    finally:
        release_db(conn)

    return jsonify([serialize_user(r) for r in rows])


@app.post("/admin/users")
@require_admin
def admin_upsert_user():
    body = request.get_json(silent=True) or {}
    email = (body.get("email") or "").strip().lower()
    username = body.get("username")

    if not email or not EMAIL_RE.match(email):
        return jsonify({"error": "invalid email"}), 400

    initial_score = random_audit_score()

    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO users (email, username, allowed, audit_score, labeler_level, minutes_labelled, episodes_done)
                VALUES (%s, %s, TRUE, %s, %s, 0, 0)
                ON CONFLICT (email)
                DO UPDATE SET username = COALESCE(EXCLUDED.username, users.username),
                              allowed = TRUE
                RETURNING id, email, username, allowed, created_at, last_login_at, audit_score, minutes_labelled, episodes_done, labeler_level
            """, (email, username, initial_score, level_from_score(initial_score)))
            user = cur.fetchone()
        conn.commit()
    finally:
        release_db(conn)

    return jsonify(serialize_user(user))


@app.patch("/admin/users/<email>")
@require_admin
def admin_update_user(email):
    body = request.get_json(silent=True) or {}
    email = email.strip().lower()

    editable = {
        "username": str,
        "audit_score": float,
        "minutes_labelled": int,
        "episodes_done": int,
        "labeler_level": str,
        "allowed": bool,
    }

    updates = {}
    for key, caster in editable.items():
        if key in body:
            try:
                value = caster(body[key])
            except (TypeError, ValueError):
                return jsonify({"error": f"invalid value for {key}"}), 400
            if key == "audit_score":
                if value < 0 or value > 100:
                    return jsonify({"error": "audit_score must be between 0 and 100"}), 400
            updates[key] = value

    if not updates:
        return jsonify({"error": "no valid fields to update"}), 400

    set_clauses = []
    params = []
    for key, value in updates.items():
        set_clauses.append(f"{key} = %s")
        params.append(value)
    if "minutes_labelled" in updates:
        if updates["minutes_labelled"] < 0:
            return jsonify({"error": "minutes_labelled must be nonnegative"}), 400
        set_clauses.extend(["submitted_video_ms = %s", "seconds_labelled = %s"])
        params.extend([updates["minutes_labelled"] * 60000, updates["minutes_labelled"] * 60])
    params.append(email)

    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE users SET {', '.join(set_clauses)} WHERE email = %s RETURNING id, email, username, allowed, created_at, last_login_at, audit_score, minutes_labelled, episodes_done, labeler_level",
                params
            )
            user = cur.fetchone()
        conn.commit()
    finally:
        release_db(conn)

    if not user:
        return jsonify({"error": "not found"}), 404

    return jsonify(serialize_user(user))


@app.patch("/admin/users/<email>/revoke")
@require_admin
def admin_revoke_user(email):
    email = email.strip().lower()
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE users SET allowed = FALSE WHERE email = %s RETURNING id",
                (email,),
            )
            row = cur.fetchone()
        conn.commit()
    finally:
        release_db(conn)

    if not row:
        return jsonify({"error": "not found"}), 404

    return jsonify({"ok": True})


@app.delete("/admin/users/<email>")
@require_admin
def admin_delete_user(email):
    email = email.strip().lower()
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM users WHERE email = %s RETURNING id",
                (email,),
            )
            row = cur.fetchone()
        conn.commit()
    finally:
        release_db(conn)

    if not row:
        return jsonify({"error": "not found"}), 404

    return jsonify({"ok": True})






def flr_expire_reservations(cur, user_id=None):
    cur.execute("""
        WITH stale AS (
            SELECT id FROM flr_assignments
            WHERE status IN ('reserved', 'in_progress', 'paused')
              AND last_interaction_at <= NOW() - INTERVAL '12 hours'
              AND (%s::integer IS NULL OR user_id = %s)
            FOR UPDATE SKIP LOCKED
        )
        UPDATE flr_assignments a SET status = 'expired', work_started_at = NULL
        FROM stale WHERE a.id = stale.id
    """, (user_id, user_id))


@app.get("/api/flr/batches")
@require_scoped_auth
def flr_list_batches():
    user_id = request.scoped_user["id"]
    with db_transaction() as conn:
        with conn.cursor() as cur:
            flr_expire_reservations(cur)
            cur.execute("""
                SELECT b.id, b.batch_code, b.source_name, b.status, b.pay_cents,
                    (SELECT e.source_key FROM flr_episodes e
                     WHERE e.batch_id = b.id ORDER BY e.id LIMIT 1) AS source_key,
                    (SELECT COUNT(*) FROM flr_episodes e
                     WHERE e.batch_id = b.id AND e.state = 'available'
                       AND NOT EXISTS (
                         SELECT 1 FROM flr_assignments a
                         WHERE a.episode_id = e.id AND a.status IN ('reserved', 'in_progress', 'paused')
                       )) AS available_count,
                    (SELECT COUNT(*) FROM flr_assignments a
                     JOIN flr_episodes e ON e.id = a.episode_id
                     WHERE e.batch_id = b.id AND a.user_id = %s
                       AND a.status IN ('reserved', 'in_progress', 'paused')) AS my_episodes_count
                FROM flr_batches b
                ORDER BY CASE b.status WHEN 'active' THEN 0 WHEN 'paused' THEN 1 ELSE 2 END,
                         b.batch_code
            """, (user_id,))
            batches = [dict(row) for row in cur.fetchall()]
    return jsonify({"batches": batches})


@app.get("/api/flr/batches/<int:batch_id>")
@require_scoped_auth
def flr_get_batch(batch_id):
    user_id = request.scoped_user["id"]
    with db_transaction() as conn:
        with conn.cursor() as cur:
            flr_expire_reservations(cur)
            cur.execute("""
                SELECT b.id, b.batch_code, b.source_name, b.status, b.pay_cents,
                    (SELECT e.source_key FROM flr_episodes e WHERE e.batch_id = b.id ORDER BY e.id LIMIT 1) AS source_key,
                    (SELECT COUNT(*) FROM flr_episodes e
                     WHERE e.batch_id = b.id AND e.state = 'available'
                       AND NOT EXISTS (
                         SELECT 1 FROM flr_assignments a
                         WHERE a.episode_id = e.id AND a.status IN ('reserved', 'in_progress', 'paused')
                       )) AS available_count,
                    (SELECT COUNT(*) FROM flr_assignments a
                     JOIN flr_episodes e ON e.id = a.episode_id
                     WHERE e.batch_id = b.id AND a.user_id = %s
                       AND a.status IN ('reserved', 'in_progress', 'paused')) AS my_episodes_count
                FROM flr_batches b WHERE b.id = %s
            """, (user_id, batch_id))
            batch = cur.fetchone()
            if not batch:
                return jsonify({"error": "batch not found"}), 404
    return jsonify({"batch": dict(batch)})


@app.post("/api/flr/batches/<int:batch_id>/reserve")
@require_scoped_auth
def flr_reserve_episodes(batch_id):
    user_id = request.scoped_user["id"]
    body = request.get_json(silent=True) or {}
    try:
        count = int(body.get("count", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "count must be a number"}), 400
    if count < 1 or count > 3:
        return jsonify({"error": "count must be between 1 and 3"}), 400

    reserved = []
    with db_transaction() as conn:
        with conn.cursor() as cur:
            flr_expire_reservations(cur, user_id)
            cur.execute("SELECT id FROM users WHERE id = %s FOR UPDATE", (user_id,))
            cur.execute("""
                SELECT COUNT(*) AS active FROM flr_assignments
                WHERE user_id = %s AND status IN ('reserved', 'in_progress', 'paused')
            """, (user_id,))
            active = cur.fetchone()["active"]
            if active + count > 3:
                return jsonify({"error": "Maximum of three active episode reservations",
                                "active_count": active, "reservation_limit": 3,
                                "remaining": max(0, 3 - active)}), 409
            cur.execute("SELECT status, pay_cents FROM flr_batches WHERE id = %s FOR UPDATE", (batch_id,))
            batch = cur.fetchone()
            if not batch:
                return jsonify({"error": "batch not found"}), 404
            if batch["status"] != "active":
                return jsonify({"error": "this batch is not accepting reservations"}), 409

            cur.execute("""
                SELECT e.id, e.preview_url, e.original_url
                FROM flr_episodes e
                WHERE e.batch_id = %s AND e.state = 'available'
                  AND NOT EXISTS (
                    SELECT 1 FROM flr_assignments a
                    WHERE a.episode_id = e.id AND a.status IN ('reserved', 'in_progress', 'paused')
                  )
                ORDER BY e.id
                LIMIT %s
                FOR UPDATE OF e SKIP LOCKED
            """, (batch_id, count))
            available_episodes = cur.fetchall()
            for episode in available_episodes:
                episode_id = episode["id"]
                cur.execute("""
                    INSERT INTO flr_assignments (episode_id, user_id, status, pay_cents)
                    VALUES (%s, %s, 'reserved', %s)
                    RETURNING id, episode_id, status, pay_cents, reserved_at
                """, (episode_id, user_id, batch["pay_cents"]))
                new_assignment = dict(cur.fetchone())
                cur.execute("""
                    INSERT INTO flr_segment_reviews (assignment_id, segment_id, label_text, accepted, updated_at)
                    SELECT %s, r.segment_id, r.label_text, r.accepted, NOW()
                    FROM flr_segment_reviews r
                    WHERE r.assignment_id = (
                        SELECT id FROM flr_assignments
                        WHERE episode_id = %s AND user_id = %s AND id <> %s
                          AND status IN ('released', 'expired')
                        ORDER BY reserved_at DESC, id DESC LIMIT 1
                    )
                    ON CONFLICT (assignment_id, segment_id) DO NOTHING
                """, (new_assignment["id"], episode_id, user_id, new_assignment["id"]))
                new_assignment.update(preview_url=episode["preview_url"], original_url=episode["original_url"])
                reserved.append(new_assignment)
    if not reserved:
        return jsonify({"error": "no available episodes in this batch", "reserved": []}), 409
    return jsonify({"reserved": reserved, "active_count": active + len(reserved),
                    "reservation_limit": 3, "remaining": max(0, 3 - active - len(reserved))}), 201


@app.get("/api/flr/episodes")
@require_scoped_auth
def flr_list_my_episodes():
    user_id = request.scoped_user["id"]
    with db_transaction() as conn:
        with conn.cursor() as cur:
            flr_expire_reservations(cur, user_id)
            cur.execute("""
                SELECT a.id AS assignment_id, a.status, a.pay_cents, a.reserved_at,
                       a.last_saved_at, e.id AS episode_id, e.source_key, e.description, e.duration_ms,
                       e.preview_url, e.original_url,
                       b.id AS batch_id, b.batch_code, b.source_name,
                       (SELECT COUNT(*) FROM flr_segments s WHERE s.episode_id = e.id) AS segment_count,
                       (SELECT COUNT(*) FROM flr_segment_reviews r
                        JOIN flr_segments s ON s.id = r.segment_id
                        WHERE r.assignment_id = a.id AND
                          (r.accepted OR r.label_text IS DISTINCT FROM s.original_label)) AS reviewed_count
                FROM flr_assignments a
                JOIN flr_episodes e ON e.id = a.episode_id
                JOIN flr_batches b ON b.id = e.batch_id
                WHERE a.user_id = %s AND a.status IN ('reserved', 'in_progress', 'paused')
                ORDER BY a.reserved_at DESC
            """, (user_id,))
            episodes = [dict(row) for row in cur.fetchall()]
            cur.execute("""
                SELECT COUNT(*) AS used FROM flr_assignments
                WHERE user_id = %s AND status = 'released'
                  AND released_at >= NOW() - INTERVAL '1 hour'
            """, (user_id,))
            release_used = cur.fetchone()["used"]
    return jsonify({"episodes": episodes, "active_count": len(episodes),
                    "reservation_limit": 3, "reservation_remaining": max(0, 3 - len(episodes)),
                    "release_limit": 2, "release_used": release_used,
                    "release_remaining": max(0, 2 - release_used)})


@app.get("/api/flr/assignments/<int:assignment_id>")
@require_scoped_auth
def flr_get_assignment(assignment_id):
    user_id = request.scoped_user["id"]
    with db_transaction() as conn:
        with conn.cursor() as cur:
            flr_expire_reservations(cur, user_id)
            cur.execute("""
                SELECT a.id AS assignment_id, a.user_id, a.status AS assignment_status,
                       a.pay_cents, a.reserved_at, a.last_saved_at, a.elapsed_seconds,
                       e.id AS episode_id, e.source_key, e.description, e.preview_url, e.original_url, e.duration_ms,
                       b.id AS batch_id, b.batch_code, b.source_name
                FROM flr_assignments a
                JOIN flr_episodes e ON e.id = a.episode_id
                JOIN flr_batches b ON b.id = e.batch_id
                WHERE a.id = %s AND a.user_id = %s
                FOR UPDATE OF a
            """, (assignment_id, user_id))
            assignment = cur.fetchone()
            if not assignment:
                return jsonify({"error": "episode assignment not found"}), 404
            if assignment["assignment_status"] in ("released", "expired", "submitted"):
                return jsonify({"error": "this assignment is no longer active"}), 409
            if assignment["assignment_status"] in ("reserved", "paused"):
                cur.execute("""
                    UPDATE flr_assignments
                    SET status = 'in_progress', work_started_at = NOW(), last_interaction_at = NOW()
                    WHERE id = %s
                    RETURNING status
                """, (assignment_id,))
                assignment["assignment_status"] = cur.fetchone()["status"]
            if assignment["assignment_status"] == "in_progress":
                cur.execute("UPDATE flr_assignments SET last_interaction_at = NOW() WHERE id = %s", (assignment_id,))
            cur.execute("""
                SELECT s.id, s.ordinal, s.start_ms, s.end_ms, s.original_label,
                       COALESCE(r.label_text, s.original_label) AS label_text,
                       COALESCE(r.accepted, FALSE) AS accepted,
                       EXISTS (SELECT 1 FROM flr_label_history h
                               WHERE h.assignment_id = %s AND h.segment_id = s.id) AS has_undo
                FROM flr_segments s
                LEFT JOIN flr_segment_reviews r
                  ON r.segment_id = s.id AND r.assignment_id = %s
                WHERE s.episode_id = %s
                ORDER BY s.ordinal
            """, (assignment_id, assignment_id, assignment["episode_id"]))
            segments = [dict(row) for row in cur.fetchall()]
    return jsonify({"assignment": dict(assignment), "segments": segments})


@app.post("/api/flr/assignments/<int:assignment_id>/touch")
@require_scoped_auth
def flr_touch_assignment(assignment_id):
    user_id = request.scoped_user["id"]
    with db_transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE flr_assignments SET last_interaction_at = NOW()
                WHERE id = %s AND user_id = %s AND status = 'in_progress'
                  AND last_interaction_at > NOW() - INTERVAL '12 hours'
                RETURNING id
            """, (assignment_id, user_id))
            if not cur.fetchone():
                return jsonify({"error": "This episode reservation is no longer active"}), 409
    return jsonify({"ok": True})


@app.patch("/api/flr/assignments/<int:assignment_id>/progress")
@require_scoped_auth
def flr_save_progress(assignment_id):
    user_id = request.scoped_user["id"]
    body = request.get_json(silent=True) or {}
    segments = body.get("segments")
    if not isinstance(segments, list) or len(segments) > 1000:
        return jsonify({"error": "segments must be a list"}), 400

    with db_transaction() as conn:
        with conn.cursor() as cur:
            flr_expire_reservations(cur, request.scoped_user["id"])
            cur.execute("""
                SELECT episode_id, status FROM flr_assignments
                WHERE id = %s AND user_id = %s FOR UPDATE
            """, (assignment_id, user_id))
            assignment = cur.fetchone()
            if not assignment:
                return jsonify({"error": "episode assignment not found"}), 404
            if assignment["status"] not in ("reserved", "in_progress", "paused"):
                return jsonify({"error": "this assignment cannot be edited"}), 409
            try:
                requested_ids = [int(item.get("segment_id")) for item in segments]
            except (AttributeError, TypeError, ValueError):
                return jsonify({"error": "each segment needs a valid segment_id"}), 400
            cur.execute("SELECT id FROM flr_segments WHERE episode_id = %s AND id = ANY(%s::bigint[])",
                        (assignment["episode_id"], requested_ids))
            valid_segment_ids = {row["id"] for row in cur.fetchall()}
            normalized_segments = []
            for item in segments:
                try:
                    segment_id = int(item.get("segment_id"))
                except (AttributeError, TypeError, ValueError):
                    return jsonify({"error": "each segment needs a valid segment_id"}), 400
                if segment_id not in valid_segment_ids:
                    return jsonify({"error": "segment does not belong to this episode"}), 400
                label_text = str(item.get("label_text", ""))
                if len(label_text) > 4000:
                    return jsonify({"error": "segment labels are limited to 4000 characters"}), 400
                accepted = item.get("accepted", False)
                if not isinstance(accepted, bool):
                    return jsonify({"error": "accepted must be true or false"}), 400
                normalized_segments.append((segment_id, label_text, accepted))

            if len({item[0] for item in normalized_segments}) != len(normalized_segments):
                return jsonify({"error": "duplicate segment ids"}), 400
            changed_ids = []
            if normalized_segments:
                # Save one history entry per changed label, in a single database round trip.
                execute_values(cur, """
                    INSERT INTO flr_label_history (assignment_id, segment_id, previous_label, previous_accepted)
                    SELECT v.assignment_id, v.segment_id, COALESCE(r.label_text, s.original_label), COALESCE(r.accepted, FALSE)
                    FROM (VALUES %s) AS v(assignment_id, segment_id, label_text)
                    JOIN flr_segments s ON s.id = v.segment_id
                    LEFT JOIN flr_segment_reviews r ON r.segment_id = s.id AND r.assignment_id = v.assignment_id
                    WHERE COALESCE(r.label_text, s.original_label) IS DISTINCT FROM v.label_text
                    RETURNING flr_label_history.segment_id
                """, [(assignment_id, sid, label) for sid, label, _ in normalized_segments],
                    template="(%s::bigint, %s::bigint, %s::text)", page_size=1000)
                changed_ids = [row["segment_id"] for row in cur.fetchall()]
                execute_values(cur, """
                    INSERT INTO flr_segment_reviews (assignment_id, segment_id, label_text, accepted, updated_at)
                    VALUES %s
                    ON CONFLICT (assignment_id, segment_id) DO UPDATE
                    SET label_text = EXCLUDED.label_text, accepted = EXCLUDED.accepted, updated_at = NOW()
                """, [(assignment_id, sid, label, accepted) for sid, label, accepted in normalized_segments],
                    template="(%s, %s, %s, %s, NOW())", page_size=1000)
            cur.execute("""
                UPDATE flr_assignments
                SET status = CASE WHEN status = 'reserved' THEN 'in_progress' ELSE status END,
                    last_saved_at = NOW(), last_interaction_at = NOW(),
                    work_started_at = CASE WHEN status = 'paused' THEN NOW() ELSE work_started_at END
                WHERE id = %s
            """, (assignment_id,))
    return jsonify({"ok": True, "changed_segment_ids": changed_ids,
                    "saved_at": datetime.now(timezone.utc).isoformat()})


@app.post("/api/flr/assignments/<int:assignment_id>/segments/<int:segment_id>/undo")
@require_scoped_auth
def flr_undo_label(assignment_id, segment_id):
    user_id = request.scoped_user["id"]
    with db_transaction() as conn:
        with conn.cursor() as cur:
            flr_expire_reservations(cur, user_id)
            cur.execute("""
                SELECT id FROM flr_assignments WHERE id = %s AND user_id = %s
                  AND status IN ('reserved', 'in_progress', 'paused') FOR UPDATE
            """, (assignment_id, user_id))
            if not cur.fetchone():
                return jsonify({"error": "Active assignment not found"}), 404
            cur.execute("""
                SELECT id, previous_label, previous_accepted FROM flr_label_history
                WHERE assignment_id = %s AND segment_id = %s ORDER BY id DESC LIMIT 1 FOR UPDATE
            """, (assignment_id, segment_id))
            history = cur.fetchone()
            if not history:
                return jsonify({"error": "No saved change to undo"}), 409
            cur.execute("""
                INSERT INTO flr_segment_reviews (assignment_id, segment_id, label_text, accepted)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (assignment_id, segment_id) DO UPDATE
                SET label_text = EXCLUDED.label_text, accepted = EXCLUDED.accepted, updated_at = NOW()
            """, (assignment_id, segment_id, history["previous_label"], history["previous_accepted"]))
            cur.execute("DELETE FROM flr_label_history WHERE id = %s", (history["id"],))
            cur.execute("""
                UPDATE flr_assignments SET last_saved_at = NOW(), last_interaction_at = NOW() WHERE id = %s
            """, (assignment_id,))
            cur.execute("SELECT 1 FROM flr_label_history WHERE assignment_id = %s AND segment_id = %s LIMIT 1",
                        (assignment_id, segment_id))
            has_undo = bool(cur.fetchone())
    return jsonify({"label_text": history["previous_label"], "accepted": history["previous_accepted"],
                    "has_undo": has_undo})


@app.post("/api/flr/assignments/<int:assignment_id>/pause")
@require_scoped_auth
def flr_pause_assignment(assignment_id):
    with db_transaction() as conn:
        with conn.cursor() as cur:
            flr_expire_reservations(cur, request.scoped_user["id"])
            cur.execute("""
                UPDATE flr_assignments
                SET status = 'paused', last_interaction_at = NOW(),
                    elapsed_seconds = elapsed_seconds + CASE
                      WHEN work_started_at IS NULL THEN 0
                      ELSE GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (NOW() - work_started_at)))::INTEGER)
                    END,
                    work_started_at = NULL
                WHERE id = %s AND user_id = %s AND status = 'in_progress'
                RETURNING id
            """, (assignment_id, request.scoped_user["id"]))
            if not cur.fetchone():
                return jsonify({"error": "active assignment not found"}), 404
    return jsonify({"ok": True, "status": "paused"})


@app.post("/api/flr/assignments/<int:assignment_id>/release")
@require_scoped_auth
def flr_release_assignment(assignment_id):
    user_id = request.scoped_user["id"]
    with db_transaction() as conn:
        with conn.cursor() as cur:
            flr_expire_reservations(cur, request.scoped_user["id"])
            cur.execute("SELECT id FROM users WHERE id = %s FOR UPDATE", (user_id,))
            cur.execute("""
                SELECT COUNT(*) AS used FROM flr_assignments
                WHERE user_id = %s AND status = 'released'
                  AND released_at >= NOW() - INTERVAL '1 hour'
            """, (user_id,))
            used = cur.fetchone()["used"]
            if used >= 2:
                return jsonify({"error": "release limit reached for this rolling hour", "remaining": 0}), 429
            cur.execute("""
                UPDATE flr_assignments
                SET status = 'released', released_at = NOW(),
                    elapsed_seconds = elapsed_seconds + CASE
                      WHEN work_started_at IS NULL THEN 0
                      ELSE GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (NOW() - work_started_at)))::INTEGER)
                    END,
                    work_started_at = NULL
                WHERE id = %s AND user_id = %s AND status IN ('reserved', 'in_progress', 'paused')
                RETURNING id
            """, (assignment_id, user_id))
            if not cur.fetchone():
                return jsonify({"error": "active assignment not found"}), 404
    return jsonify({"ok": True, "release_remaining": max(0, 1 - used)})


@app.get("/api/flr/payments/current")
@require_scoped_auth
def flr_current_payments():
    now = datetime.now(timezone.utc)
    start = now.replace(day=1 if now.day <= 15 else 16, hour=0, minute=0, second=0, microsecond=0)
    if start.day == 1:
        end = start.replace(day=16)
    elif start.month == 12:
        end = start.replace(year=start.year + 1, month=1, day=1)
    else:
        end = start.replace(month=start.month + 1, day=1)
    with db_transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT p.id, p.amount_cents, p.status, p.created_at
                FROM flr_payouts p
                WHERE p.user_id = %s AND p.created_at >= %s AND p.created_at < %s
                  AND p.status = 'pending'
                ORDER BY p.created_at DESC, p.id DESC
            """, (request.scoped_user["id"], start, end))
            entries = [dict(row) for row in cur.fetchall()]
    for entry in entries:
        entry["created_at"] = entry["created_at"].isoformat()
    return jsonify({
        "start": start.isoformat(), "end": end.isoformat(),
        "amount_cents": sum(e["amount_cents"] for e in entries),
        "entries": entries
    })


@app.post("/api/flr/assignments/<int:assignment_id>/submit")
@require_scoped_auth
def flr_submit_assignment(assignment_id):
    user_id = request.scoped_user["id"]
    with db_transaction() as conn:
        with conn.cursor() as cur:
            flr_expire_reservations(cur, request.scoped_user["id"])
            cur.execute("""
                SELECT a.episode_id, a.status, a.pay_cents, a.elapsed_seconds,
                       a.work_started_at, e.duration_ms
                FROM flr_assignments a JOIN flr_episodes e ON e.id = a.episode_id
                WHERE a.id = %s AND a.user_id = %s FOR UPDATE OF a, e
            """, (assignment_id, user_id))
            assignment = cur.fetchone()
            if not assignment:
                return jsonify({"error": "episode assignment not found"}), 404
            if assignment["status"] not in ("reserved", "in_progress"):
                return jsonify({"error": "resume this assignment before submitting"}), 409
            cur.execute("SELECT COUNT(*) AS total FROM flr_segments WHERE episode_id = %s", (assignment["episode_id"],))
            total = cur.fetchone()["total"]
            cur.execute("""
                SELECT COUNT(*) AS reviewed FROM flr_segment_reviews r
                JOIN flr_segments s ON s.id = r.segment_id
                WHERE r.assignment_id = %s AND s.episode_id = %s
                  AND (r.accepted OR r.label_text IS DISTINCT FROM s.original_label)
            """, (assignment_id, assignment["episode_id"]))
            reviewed = cur.fetchone()["reviewed"]
            if total == 0 or reviewed != total:
                return jsonify({"error": "review every segment before submitting", "reviewed": reviewed, "total": total}), 409

            elapsed = assignment["elapsed_seconds"]
            if assignment["work_started_at"]:
                elapsed += max(0, int((datetime.now(timezone.utc) - assignment["work_started_at"]).total_seconds()))
            cur.execute("""
                UPDATE flr_assignments
                SET status = 'submitted', submitted_at = NOW(), elapsed_seconds = %s,
                    work_started_at = NULL, last_saved_at = COALESCE(last_saved_at, NOW())
                WHERE id = %s
            """, (elapsed, assignment_id))
            cur.execute("UPDATE flr_episodes SET state = 'completed' WHERE id = %s", (assignment["episode_id"],))
            cur.execute("""
                INSERT INTO flr_payouts (assignment_id, user_id, amount_cents)
                VALUES (%s, %s, %s) ON CONFLICT (assignment_id) DO NOTHING
            """, (assignment_id, user_id, assignment["pay_cents"]))
            cur.execute("""
                UPDATE users
                SET episodes_done = COALESCE(episodes_done, 0) + 1,
                    submitted_video_ms = submitted_video_ms + %s,
                    seconds_labelled = (submitted_video_ms + %s) / 1000,
                    minutes_labelled = ((submitted_video_ms + %s) / 60000)::INTEGER
                WHERE id = %s
            """, (assignment["duration_ms"], assignment["duration_ms"], assignment["duration_ms"], user_id))
    return jsonify({"ok": True, "status": "submitted", "pay_cents": assignment["pay_cents"], "reviewed": total})


@app.post("/api/flr/assignments/<int:assignment_id>/report")
@require_scoped_auth
def flr_report_assignment(assignment_id):
    body = request.get_json(silent=True) or {}
    message = str(body.get("message") or "").strip()
    if not message or len(message) > 4000:
        return jsonify({"error": "report message must be 1 to 4000 characters"}), 400
    with db_transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO flr_problem_reports (assignment_id, user_id, message)
                SELECT id, user_id, %s FROM flr_assignments
                WHERE id = %s AND user_id = %s AND status IN ('reserved', 'in_progress', 'paused')
                RETURNING id, created_at
            """, (message, assignment_id, request.scoped_user["id"]))
            report = cur.fetchone()
            if not report:
                return jsonify({"error": "active assignment not found"}), 404
    return jsonify({"ok": True, "report_id": report["id"]}), 201


@app.post("/admin/flr/import")
def admin_import_flr():
    if not _temp_upload_is_local() and request.headers.get("X-Admin-Secret", "") != ADMIN_SECRET:
        return jsonify({"error": "unauthorized"}), 401
    body = request.get_json(silent=True) or {}
    if not isinstance(body, dict):
        return jsonify({"error": "request body must be an object"}), 400
    batch = body.get("batch") or {}
    if not isinstance(batch, dict):
        return jsonify({"error": "batch must be an object"}), 400
    episodes = body.get("episodes")
    batch_code = str(batch.get("batch_code") or "").strip()
    source_name = str(batch.get("source_name") or "").strip()
    status = str(batch.get("status") or "active").strip().lower()
    try:
        pay_cents = int(batch.get("pay_cents", 295))
    except (TypeError, ValueError):
        return jsonify({"error": "pay_cents must be an integer"}), 400
    if not batch_code or not source_name or status not in ("active", "paused", "completed") or pay_cents < 0:
        return jsonify({"error": "batch_code, source_name, valid status, and nonnegative pay_cents are required"}), 400
    if not isinstance(episodes, list):
        return jsonify({"error": "episodes must be a list"}), 400

    imported = 0
    skipped = 0
    try:
        with db_transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO flr_batches (batch_code, source_name, status, pay_cents)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (batch_code) DO UPDATE
                    SET source_name = EXCLUDED.source_name, status = EXCLUDED.status,
                        pay_cents = EXCLUDED.pay_cents, updated_at = NOW()
                    RETURNING id
                """, (batch_code, source_name, status, pay_cents))
                batch_id = cur.fetchone()["id"]

                for item in episodes:
                    if not isinstance(item, dict):
                        raise ValueError("each episode must be an object")
                    source_key = str(item.get("source_key") or "").strip()
                    segments = item.get("segments")
                    if not source_key or not isinstance(segments, list) or not segments:
                        raise ValueError("each episode needs a source_key and nonempty segments list")
                    cur.execute("SELECT id FROM flr_episodes WHERE batch_id = %s AND source_key = %s", (batch_id, source_key))
                    existing = cur.fetchone()
                    if existing:
                        cur.execute("SELECT 1 FROM flr_assignments WHERE episode_id = %s LIMIT 1", (existing["id"],))
                        if cur.fetchone():
                            skipped += 1
                            continue
                        cur.execute("""
                            UPDATE flr_episodes
                            SET description = %s,
                                preview_url = CASE WHEN original_url LIKE 'b2:%%' THEN preview_url ELSE %s END,
                                original_url = CASE WHEN original_url LIKE 'b2:%%' THEN original_url ELSE %s END,
                                duration_ms = %s
                            WHERE id = %s RETURNING id
                        """, (item.get("description"), item.get("preview_url"), item.get("original_url"), max(0, int(item.get("duration_ms") or 0)), existing["id"]))
                        episode_id = cur.fetchone()["id"]
                        cur.execute("DELETE FROM flr_segments WHERE episode_id = %s", (episode_id,))
                    else:
                        cur.execute("""
                            INSERT INTO flr_episodes (batch_id, source_key, description, preview_url, original_url, duration_ms)
                            VALUES (%s, %s, %s, %s, %s, %s) RETURNING id
                        """, (batch_id, source_key, item.get("description"), item.get("preview_url"), item.get("original_url"), max(0, int(item.get("duration_ms") or 0))))
                        episode_id = cur.fetchone()["id"]

                    for i, segment in enumerate(segments, start=1):
                        if not isinstance(segment, dict):
                            raise ValueError("each segment must be an object")
                        ordinal = int(segment.get("ordinal", i))
                        start_ms = int(segment.get("start_ms", 0))
                        end_ms = int(segment.get("end_ms", 0))
                        original_label = str(segment.get("original_label") or "")
                        if ordinal < 1 or start_ms < 0 or end_ms <= start_ms or len(original_label) > 4000:
                            raise ValueError("segments need valid ordinal, time range, and labels up to 4000 characters")
                        cur.execute("""
                            INSERT INTO flr_segments (episode_id, ordinal, start_ms, end_ms, original_label)
                            VALUES (%s, %s, %s, %s, %s)
                        """, (episode_id, ordinal, start_ms, end_ms, original_label))
                    imported += 1
    except (ValueError, TypeError) as err:
        return jsonify({"error": str(err)}), 400
    return jsonify({"ok": True, "batch_code": batch_code, "episodes_imported": imported,
                    "episodes_skipped_with_history": skipped}), 201

def _temp_upload_is_local():
    try:
        return ipaddress.ip_address(request.remote_addr or "").is_loopback
    except ValueError:
        return False


def _flr_batch_codes():
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT batch_code FROM flr_batches ORDER BY batch_code")
            return [row["batch_code"] for row in cur.fetchall()]
    finally:
        release_db(conn)


TEMP_VIDEO_DIR = Path(__file__).resolve().parent / "temp_uploads" / "videos"
TEMP_VIDEO_HOSTS = {"data.d4c34c391ad9a7ec3fa69a4612316349.r2.cloudflarestorage.com"}
TEMP_VIDEO_MAX_BYTES = 1024 * 1024 * 1024


def _safe_video_component(value, max_length=120):
    value = re.sub(r"[^A-Za-z0-9._-]+", "_", str(value or "")).strip("._-")
    return value[:max_length] or "unknown"


class _NoVideoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@app.get("/admin/flr/batch-codes")
@require_admin
def admin_flr_batch_codes():
    codes = _flr_batch_codes()
    return jsonify({"known_batch_codes": codes})


@app.post("/admin/flr/import-video")
@app.post("/temp-upload/video")
def admin_flr_import_video():
    """Capture a source video and upload it to private B2 storage."""
    if not _temp_upload_is_local():
        return jsonify({"error": "video saving is only available locally"}), 403
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify({"error": "JSON object payload required"}), 400

    video_url = str(body.get("video_url") or "")
    batch_code = _safe_video_component(body.get("batch_code"), 55)
    source_key = _safe_video_component(body.get("source_key"), 90)
    source_episode_id = _safe_video_component(
        body.get("source_episode_id") or body.get("episode_key") or body.get("video_object_key") or source_key,
        48,
    )
    parsed = urlsplit(video_url)
    if (parsed.scheme != "https" or parsed.hostname not in TEMP_VIDEO_HOSTS
            or parsed.username or parsed.password or parsed.port not in (None, 443)):
        return jsonify({"error": "video URL must use the approved Atlas Capture media host"}), 400
    suffix = Path(parsed.path).suffix.lower()
    if suffix not in {".mp4", ".m4v", ".mov", ".webm"}:
        return jsonify({"error": "unsupported video file type"}), 400

    video_object_key = str(body.get("video_object_key") or parsed.path)
    asset_hash = hashlib.sha256(video_object_key.encode("utf-8")).hexdigest()[:12]
    filename = f"{batch_code}__{source_key}__{source_episode_id}__{asset_hash}{suffix}"
    object_key = "videos/" + filename
    episode_key = str(body.get("episode_key") or "")
    if not episode_key:
        return jsonify({"error": "episode_key is required"}), 400
    try:
        storage, bucket = b2_client(True)
    except Exception:
        return jsonify({"error": "Configure the scrapper B2 environment first"}), 503

    def link_episode():
        with db_transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE flr_episodes e SET original_url = %s, preview_url = NULL
                    FROM flr_batches b WHERE e.batch_id = b.id
                    AND b.batch_code = %s AND e.source_key = %s
                """, ("b2:" + object_key, str(body.get("batch_code") or ""), episode_key))
                if cur.rowcount != 1:
                    raise ValueError("Import the episode before uploading its video")

    from botocore.exceptions import ClientError
    try:
        existing = storage.head_object(Bucket=bucket, Key=object_key)
    except ClientError as err:
        if err.response.get("ResponseMetadata", {}).get("HTTPStatusCode") != 404:
            return jsonify({"error": "B2 object lookup failed"}), 502
    else:
        try:
            link_episode()
        except ValueError as err:
            return jsonify({"error": str(err)}), 409
        return jsonify({"ok": True, "already_exists": True, "filename": filename,
                        "object_key": object_key, "bytes": existing["ContentLength"]})
    TEMP_VIDEO_DIR.mkdir(parents=True, exist_ok=True)
    temp_path = None
    digest = hashlib.sha256()
    byte_count = 0
    try:
        opener = build_opener(_NoVideoRedirect())
        source_request = Request(video_url, headers={"User-Agent": "Scrapper-Local-Video-Test/1.0"})
        with opener.open(source_request, timeout=60) as response:
            content_type = response.headers.get("Content-Type", "").split(";", 1)[0].lower()
            if content_type and not (content_type.startswith("video/") or content_type == "application/octet-stream"):
                return jsonify({"error": "source did not return a video file"}), 415
            length_header = response.headers.get("Content-Length")
            if length_header:
                try:
                    if int(length_header) > TEMP_VIDEO_MAX_BYTES:
                        return jsonify({"error": "video exceeds the 1 GiB temporary upload limit"}), 413
                except ValueError:
                    pass
            with tempfile.NamedTemporaryFile(mode="wb", dir=TEMP_VIDEO_DIR, prefix=".scrapper-",
                                             suffix=".part", delete=False) as output:
                temp_path = Path(output.name)
                while True:
                    chunk = response.read(1024 * 1024)
                    if not chunk:
                        break
                    byte_count += len(chunk)
                    if byte_count > TEMP_VIDEO_MAX_BYTES:
                        raise ValueError("video exceeds the 1 GiB temporary upload limit")
                    digest.update(chunk)
                    output.write(chunk)
        if byte_count == 0:
            raise ValueError("source video was empty")
        put_file(temp_path, object_key, content_type or "application/octet-stream")
        metadata = {
            k: body.get(k) for k in ("batch_code", "source_key", "source_task_key",
                "episode_key", "source_episode_id", "video_object_key", "description",
                "pay_cents", "duration_ms", "segment_count", "segments", "page_url", "captured_at")
        }
        metadata.update(filename=filename, content_type=content_type, bytes=byte_count,
                        sha256=digest.hexdigest(), saved_at=datetime.now(timezone.utc).isoformat())
        storage.put_object(Bucket=bucket, Key=object_key + ".json",
            Body=json.dumps(metadata, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
        link_episode()
        temp_path.unlink(missing_ok=True)
        return jsonify({"ok": True, "already_exists": False, "filename": filename,
                        "object_key": object_key, "bytes": byte_count, "sha256": digest.hexdigest()}), 201
    except ValueError as err:
        if temp_path:
            temp_path.unlink(missing_ok=True)
        return jsonify({"error": str(err)}), 413 if "limit" in str(err) else 502
    except Exception as err:
        if temp_path:
            temp_path.unlink(missing_ok=True)
        app.logger.warning("Temporary video download failed: %s", type(err).__name__)
        return jsonify({"error": "video download failed; recapture the page if its signed URL expired"}), 502


@app.get("/health")
def health():
    return jsonify({"ok": True, "ts": int(time.time())})

@app.get("/admin")
def admin():
    return render_template("admin.html")

if __name__ == "__main__":
    init_db()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5000")), debug=True)
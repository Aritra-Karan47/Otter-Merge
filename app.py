"""Stateless otter-merge: Flask + Neon (Postgres & S3) + Layerbase (Redis-compatible).

No local disk writes. All PDF work happens in memory (io.BytesIO + pypdf),
binaries live in Neon S3-compatible object storage, metadata lives in Neon
Postgres, and caching/rate-limiting/tokens live in Layerbase Redis.
"""

import functools
import hashlib
import hmac
import io
import json
import logging
import os
import random
import re
import secrets
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import boto3
import psycopg
import redis
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from flask import Flask, g, jsonify, make_response, redirect, render_template, request
from pypdf import PdfReader, PdfWriter
from pypdf.annotations import FreeText, Highlight, PolyLine
from pypdf.generic import ArrayObject, FloatObject
from werkzeug.exceptions import HTTPException, RequestEntityTooLarge
from werkzeug.security import check_password_hash, generate_password_hash

load_dotenv()

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
DATABASE_URL = os.environ.get("DATABASE_URL", "")
LAYERBASE_URL = os.environ.get("LAYERBASE_URL", "")
CRON_SECRET = os.environ.get("CRON_SECRET", "")

AWS_ENDPOINT_URL_S3 = os.environ.get("S3_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT_URL_S3", "")
AWS_ACCESS_KEY_ID = os.environ.get("S3_ACCESS_KEY_ID") or os.environ.get("AWS_ACCESS_KEY_ID", "")
AWS_SECRET_ACCESS_KEY = os.environ.get("S3_SECRET_ACCESS_KEY") or os.environ.get("AWS_SECRET_ACCESS_KEY", "")
AWS_REGION = os.environ.get("S3_REGION") or os.environ.get("AWS_REGION", "")
AWS_BUCKET = os.environ.get("S3_BUCKET") or os.environ.get("AWS_BUCKET", "")

MAX_UPLOAD_BYTES = 4 * 1024 * 1024  # per-file cap (Vercel body limit is 4.5MB)
MAX_REQUEST_BYTES = int(4.4 * 1024 * 1024)  # hard cap incl. multipart overhead
MAX_FILES_PER_MERGE = 10
MAX_MERGE_TOTAL_BYTES = 25 * 1024 * 1024
MAX_PAGES_PER_FILE = 500
MAX_MERGE_TOTAL_PAGES = 1000
MIN_FILES_PER_MERGE = 2
MAX_USER_ACTIVE_FILES = 25
MAX_USER_ACTIVE_BYTES = 100 * 1024 * 1024  # 100MB active storage cap per user

UPLOAD_TTL_SECONDS = 24 * 60 * 60  # staged uploads live 24 hours
MERGED_TTL_SECONDS = 24 * 60 * 60  # merged files live 24 hours
BUCKET_RETENTION_SECONDS = 24 * 60 * 60  # sweep S3 bucket objects > 24h old
CACHE_TTL_SECONDS = 15 * 60  # Layerbase merge cache + download token
MIN_REUSE_TTL_SECONDS = 60  # re-merge if existing DB row has <60s left
PRESIGNED_URL_TTL_SECONDS = 5 * 60  # S3 presigned download URL lifetime
SESSION_TTL_SECONDS = 7 * 24 * 60 * 60  # Layerbase user session lifetime
ROOM_TTL_SECONDS = 24 * 60 * 60  # shared collaborative rooms live 24 hours
SESSION_COOKIE_NAME = "otter_session"
TRUSTED_PROXY_HOPS = int(os.environ.get("TRUSTED_PROXY_HOPS", "1") or "1")
ROOM_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

RATE_LIMITS = {  # (max requests, window seconds)
    "auth": (10, 60),
    "upload": (30, 60),
    "merge": (10, 60),
    "download": (30, 60),
    "files": (60, 60),
    "delete": (30, 60),
    "rooms": (30, 60),
}
CLEANUP_PROBABILITY = 0.0 if os.environ.get("AWS_LAMBDA_FUNCTION_NAME") else 0.02
SKIP_RUNTIME_DDL = os.environ.get("SKIP_RUNTIME_DDL", "1" if os.environ.get("AWS_LAMBDA_FUNCTION_NAME") else "0") == "1"
AWS_SECRETS_ARN = os.environ.get("AWS_SECRETS_ARN", "")

UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
ROOM_CODE_RE = re.compile(r"^[A-Za-z0-9]{6,16}$")

app = Flask(__name__, static_folder="static", template_folder="templates")
app.config["MAX_CONTENT_LENGTH"] = MAX_REQUEST_BYTES

# --------------------------------------------------------------------------
# Structured logging (JSON to stdout -> Vercel Logs)
# --------------------------------------------------------------------------
logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(message)s")
log = logging.getLogger("otter-merge")


def emit(**fields):
    log.info(json.dumps(fields, default=str))


BASE_CSP = (
    "default-src 'self'; "
    "style-src 'self' 'unsafe-inline'; "
    "script-src 'self' 'unsafe-inline' https://cdnjs.cloudflare.com; "
    "worker-src 'self' blob: https://cdnjs.cloudflare.com; "
    "img-src 'self' data: blob:; "
    "connect-src 'self' https://cdnjs.cloudflare.com; "
    "frame-src 'self' https: blob:; "
    "object-src 'none'; "
    "base-uri 'self'; "
    "form-action 'self'; "
    "frame-ancestors 'none'"
)


@app.before_request
def _start():
    g.start = time.perf_counter()
    g.request_id = (
        request.headers.get("x-vercel-id") or request.headers.get("x-amzn-requestid") or uuid.uuid4().hex[:12]
    )
    g.cache_hit = None
    if request.method in ("POST", "PUT", "PATCH", "DELETE") and request.path.startswith("/api/"):
        origin = request.headers.get("Origin")
        if origin:
            host_origin = request.host_url.rstrip("/")
            if origin.rstrip("/") != host_origin:
                raise ApiError(403, "Cross-origin request blocked.")
    g.file_count = None
    g.user_id = None
    g.user_email = None


@app.after_request
def _finish(resp):
    inline_preview = request.path.startswith("/api/download/") and request.args.get("inline") == "1"
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("Referrer-Policy", "no-referrer")
    resp.headers.setdefault("X-Frame-Options", "SAMEORIGIN" if inline_preview else "DENY")
    csp = BASE_CSP.replace("frame-ancestors 'none'", "frame-ancestors 'self'") if inline_preview else BASE_CSP
    resp.headers.setdefault("Content-Security-Policy", csp)
    if request.path.startswith("/static/"):
        return resp
    emit(
        request_id=getattr(g, "request_id", None),
        route=request.path,
        method=request.method,
        cache_hit=getattr(g, "cache_hit", None),
        file_count=getattr(g, "file_count", None),
        duration_ms=round((time.perf_counter() - getattr(g, "start", time.perf_counter())) * 1000, 1),
        status=resp.status_code,
    )
    resp.headers["X-Request-Id"] = getattr(g, "request_id", "")
    return resp


class ApiError(Exception):
    def __init__(self, status, message, headers=None):
        self.status, self.message, self.headers = status, message, headers or {}


@app.errorhandler(ApiError)
def _api_error(e):
    resp = jsonify({"error": e.message})
    resp.status_code = e.status
    for k, v in e.headers.items():
        resp.headers[k] = v
    return resp


@app.errorhandler(RequestEntityTooLarge)
def _too_large(_):
    return _api_error(ApiError(413, "Request too large. Each PDF must be 4MB or smaller."))


@app.errorhandler(HTTPException)
def _http_error(e):
    if request.path.startswith("/api/"):
        return _api_error(ApiError(e.code or 500, e.description or "Error"))
    return e


@app.errorhandler(Exception)
def _unhandled(e):
    emit(request_id=getattr(g, "request_id", None), route=request.path, level="error", error=repr(e))
    return _api_error(ApiError(500, "Internal server error."))


# --------------------------------------------------------------------------
# Neon (Postgres). Use the "-pooler" connection string; one short-lived
# connection per use, always closed by the context manager.
# --------------------------------------------------------------------------
_schema_ready = False
_schema_lock = threading.Lock()
SCHEMA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schema.sql")


def db():
    if not DATABASE_URL:
        raise ApiError(503, "DATABASE_URL is not configured.")
    # prepare_threshold=None: required for PgBouncer transaction pooling (Neon pooler)
    return psycopg.connect(DATABASE_URL, prepare_threshold=None, connect_timeout=10)


def load_aws_secrets():
    """Populate missing env config from AWS Secrets Manager when AWS_SECRETS_ARN is set."""
    if not AWS_SECRETS_ARN:
        return
    try:
        sm = boto3.client("secretsmanager")
        resp = sm.get_secret_value(SecretId=AWS_SECRETS_ARN)
        secret_str = resp.get("SecretString") or "{}"
        data = json.loads(secret_str)
        for key in (
            "DATABASE_URL",
            "LAYERBASE_URL",
            "CRON_SECRET",
            "S3_ACCESS_KEY_ID",
            "S3_SECRET_ACCESS_KEY",
            "S3_ENDPOINT_URL",
            "S3_REGION",
            "S3_BUCKET",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
        ):
            if key in data and not os.environ.get(key):
                os.environ[key] = str(data[key])
                globals()[key] = str(data[key])
    except Exception as e:
        emit(level="warn", msg="aws secrets load failed", error=repr(e))


def ensure_schema():
    """Run schema.sql once per warm instance (idempotent)."""
    global _schema_ready
    if _schema_ready or SKIP_RUNTIME_DDL:
        _schema_ready = True
        return
    with _schema_lock:
        if _schema_ready:
            return
        with open(SCHEMA_PATH, "r", encoding="utf-8") as f:
            ddl = f.read()
        try:
            with db() as conn:
                conn.execute(ddl)
            _schema_ready = True
        except psycopg.Error as e:
            sqlstate = getattr(e, "sqlstate", None)
            if sqlstate in ("42P07", "42710", "23505"):
                try:
                    with db() as conn:
                        cnt = conn.execute(
                            "SELECT COUNT(*) FROM information_schema.tables "
                            "WHERE table_schema='public' AND table_name IN "
                            "('users', 'rooms', 'room_members', 'uploaded_files', 'merged_files')"
                        ).fetchone()[0]
                    if cnt == 5:
                        _schema_ready = True
                        return
                except psycopg.Error:
                    pass
            emit(level="error", msg="schema init failed", error=repr(e))
            raise ApiError(503, "Database is temporarily unavailable. Please try again.")


def run_cleanup(sweep_bucket=True):
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=BUCKET_RETENTION_SECONDS)
    with db() as conn:
        up_rows = conn.execute("SELECT id, s3_key FROM uploaded_files WHERE expires_at < NOW()").fetchall()
        mg_rows = conn.execute("SELECT id, s3_key FROM merged_files WHERE expires_at < NOW()").fetchall()
        expired_up_keys = {r[1] for r in up_rows}
        still_referenced = set()
        if expired_up_keys:
            rows = conn.execute(
                "SELECT DISTINCT s3_key FROM uploaded_files WHERE s3_key = ANY(%s) AND expires_at >= NOW()",
                (list(expired_up_keys),),
            ).fetchall()
            still_referenced = {r[0] for r in rows}
        tracked_keys = (expired_up_keys - still_referenced) | {r[1] for r in mg_rows}
        orphan_keys = (
            [k for k in s3_list_expired_keys(cutoff) if k not in tracked_keys and k not in still_referenced]
            if sweep_bucket
            else []
        )
        failed_keys = s3_delete_keys(list(tracked_keys) + orphan_keys)
        up_del_ids = [r[0] for r in up_rows if r[1] in still_referenced or r[1] not in failed_keys]
        mg_del_ids = [r[0] for r in mg_rows if r[1] not in failed_keys]
        a = 0
        if up_del_ids:
            a = conn.execute("DELETE FROM uploaded_files WHERE id = ANY(%s::uuid[])", (up_del_ids,)).rowcount
        b = 0
        if mg_del_ids:
            b = conn.execute("DELETE FROM merged_files WHERE id = ANY(%s::uuid[])", (mg_del_ids,)).rowcount
        conn.execute("DELETE FROM rooms WHERE expires_at < NOW()")
    orphan_deleted = sum(1 for k in orphan_keys if k not in failed_keys)
    return {
        "uploaded_files_deleted": a,
        "merged_files_deleted": b,
        "bucket_orphans_deleted": orphan_deleted,
    }


def maybe_cleanup():
    if random.random() < CLEANUP_PROBABILITY:
        try:
            emit(request_id=g.request_id, route=request.path, lazy_cleanup=run_cleanup(sweep_bucket=False))
        except Exception as e:  # never fail a request because of cleanup
            emit(level="warn", msg="lazy cleanup failed", error=repr(e))


# --------------------------------------------------------------------------
# Neon Object Storage (S3-compatible, path-style addressing)
# --------------------------------------------------------------------------
_s3 = None
_s3_lock = threading.Lock()


def s3():
    global _s3
    if _s3 is None:
        with _s3_lock:
            if _s3 is None:
                if not all([AWS_ENDPOINT_URL_S3, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_BUCKET]):
                    raise ApiError(503, "S3 storage is not configured.")
                _s3 = boto3.client(
                    "s3",
                    endpoint_url=AWS_ENDPOINT_URL_S3,
                    aws_access_key_id=AWS_ACCESS_KEY_ID,
                    aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
                    region_name=AWS_REGION or "us-east-1",
                    config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
                )
    return _s3


def s3_put_pdf(key, data, download_name=None):
    kwargs = {
        "Bucket": AWS_BUCKET,
        "Key": key,
        "Body": data,
        "ContentType": "application/pdf",
    }
    if download_name:
        safe_name = clean_filename(download_name).replace('"', "")
        kwargs["ContentDisposition"] = f'attachment; filename="{safe_name}"'
    s3().put_object(**kwargs)


def s3_get_bytes(key):
    try:
        return s3().get_object(Bucket=AWS_BUCKET, Key=key)["Body"].read()
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404", "NotFound"):
            return None
        raise


def s3_list_expired_keys(cutoff, prefixes=("uploads/", "merged/")):
    client = s3()
    expired = []
    for prefix in prefixes:
        token = None
        while True:
            kwargs = {"Bucket": AWS_BUCKET, "Prefix": prefix}
            if token:
                kwargs["ContinuationToken"] = token
            resp = client.list_objects_v2(**kwargs) or {}
            for obj in resp.get("Contents", []):
                key = obj.get("Key")
                lm = obj.get("LastModified")
                if not key or lm is None:
                    continue
                if lm.tzinfo is None:
                    lm = lm.replace(tzinfo=timezone.utc)
                if lm <= cutoff:
                    expired.append(key)
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
            if not token:
                break
    return expired


def s3_delete_keys(keys):
    unique_keys = [k for k in dict.fromkeys(keys) if k]
    if not unique_keys:
        return set()
    client = s3()
    failed = set()
    for i in range(0, len(unique_keys), 1000):
        batch = [{"Key": k} for k in unique_keys[i : i + 1000]]
        resp = client.delete_objects(Bucket=AWS_BUCKET, Delete={"Objects": batch, "Quiet": True}) or {}
        batch_errors = [
            err for err in resp.get("Errors", []) if err.get("Code") not in ("NoSuchKey", "404", "NotFound")
        ]
        if batch_errors:
            for err in batch_errors:
                if err.get("Key"):
                    failed.add(err["Key"])
            emit(
                request_id=getattr(g, "request_id", None),
                level="warn",
                msg="s3 delete_objects partial failure",
                errors=batch_errors,
            )
    return failed


def s3_presigned_download_url(key, download_name, expires_in=PRESIGNED_URL_TTL_SECONDS, inline=False):
    safe_name = clean_filename(download_name).replace('"', "")
    disposition = "inline" if inline else "attachment"
    return s3().generate_presigned_url(
        "get_object",
        Params={
            "Bucket": AWS_BUCKET,
            "Key": key,
            "ResponseContentType": "application/pdf",
            "ResponseContentDisposition": f'{disposition}; filename="{safe_name}"',
        },
        ExpiresIn=expires_in,
    )


# --------------------------------------------------------------------------
# Layerbase (Redis-compatible)
# --------------------------------------------------------------------------
_redis = None


def cache():
    global _redis
    if _redis is None:
        if not LAYERBASE_URL:
            raise ApiError(503, "LAYERBASE_URL is not configured.")
        _redis = redis.from_url(
            LAYERBASE_URL,
            decode_responses=True,
            socket_connect_timeout=3,
            socket_timeout=3,
            health_check_interval=30,
        )
    return _redis


def client_ip():
    if TRUSTED_PROXY_HOPS > 0:
        vff = request.headers.get("x-vercel-forwarded-for", "").strip()
        if vff:
            parts = [p.strip() for p in vff.split(",") if p.strip()]
            if parts:
                return parts[0]
        xri = request.headers.get("x-real-ip", "").strip()
        if xri:
            return xri
        xff = request.headers.get("x-forwarded-for", "").strip()
        if xff:
            parts = [p.strip() for p in xff.split(",") if p.strip()]
            if parts:
                idx = -TRUSTED_PROXY_HOPS if len(parts) >= TRUSTED_PROXY_HOPS else 0
                return parts[idx]
    return request.remote_addr or "unknown"


def rate_limit(bucket, by_user=False):
    """Fixed-window limiter per user_id (authenticated) or per client IP. Fails open if Layerbase is down."""
    limit, window = RATE_LIMITS[bucket]
    uid = getattr(g, "user_id", None) if by_user else None
    actor = f"user:{uid}" if uid else f"ip:{client_ip()}"
    key = f"rl:{bucket}:{actor}:{int(time.time() // window)}"
    try:
        r = cache()
        pipe = r.pipeline()
        pipe.incr(key)
        pipe.expire(key, window + 1)
        count = pipe.execute()[0]
    except (redis.RedisError, ApiError) as e:
        emit(request_id=g.request_id, level="warn", msg="rate limiter unavailable", error=repr(e))
        return
    if count > limit:
        retry = window - int(time.time() % window)
        raise ApiError(429, "Too many requests. Please wait a moment.", {"Retry-After": str(retry)})


def cookie_secure():
    return bool(os.environ.get("VERCEL")) or request.is_secure or request.headers.get("x-forwarded-proto") == "https"


def _set_session_cookie(resp, token):
    resp.set_cookie(
        SESSION_COOKIE_NAME,
        token,
        max_age=SESSION_TTL_SECONDS,
        httponly=True,
        samesite="Lax",
        secure=cookie_secure(),
        path="/",
    )


def _clear_session_cookie(resp):
    resp.delete_cookie(
        SESSION_COOKIE_NAME,
        httponly=True,
        samesite="Lax",
        secure=cookie_secure(),
        path="/",
    )


def _create_session(user_id, email):
    token = secrets.token_urlsafe(32)
    try:
        cache().setex(f"sess:{token}", SESSION_TTL_SECONDS, json.dumps({"user_id": user_id, "email": email}))
    except (redis.RedisError, ApiError) as e:
        emit(request_id=g.request_id, level="error", msg="session store unavailable", error=repr(e))
        raise ApiError(503, "Session service is temporarily unavailable. Please try again.")
    return token


def _load_session_from_cookie():
    token = request.cookies.get(SESSION_COOKIE_NAME)
    if not token:
        return None
    try:
        raw = cache().get(f"sess:{token}")
    except (redis.RedisError, ApiError) as e:
        emit(request_id=g.request_id, level="warn", msg="session lookup failed", error=repr(e))
        raise ApiError(503, "Session service is temporarily unavailable. Please try again.")
    if not raw:
        return None
    try:
        data = json.loads(raw)
        uid = data.get("user_id")
        email = data.get("email")
        if not uid or not UUID_RE.match(str(uid)):
            return None
        return {"user_id": str(uuid.UUID(str(uid))), "email": email or "", "token": token}
    except (ValueError, TypeError):
        return None


def require_auth(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        sess = _load_session_from_cookie()
        if not sess:
            raise ApiError(401, "Authentication required. Please sign in.")
        g.user_id = sess["user_id"]
        g.user_email = sess["email"]
        return fn(*args, **kwargs)

    return wrapper


def new_download_token(merged_id, ttl=CACHE_TTL_SECONDS):
    token = secrets.token_urlsafe(32)
    cache().setex(f"dl:{token}", ttl, merged_id)
    return token


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def clean_filename(name):
    name = os.path.basename((name or "document.pdf").replace("\\", "/"))
    name = re.sub(r"[\x00-\x1f\x7f]", "", name).strip()[:255]
    return name or "document.pdf"


def clean_merged_filename(name):
    cleaned = clean_filename(name)
    if not cleaned.lower().endswith(".pdf"):
        cleaned = f"{cleaned[:251]}.pdf"
    return cleaned


def validate_pdf(data):
    """Return page count or raise ApiError(400)."""
    if not data.startswith(b"%PDF-"):
        raise ApiError(400, "File is not a valid PDF (missing %PDF- header).")
    try:
        reader = PdfReader(io.BytesIO(data), strict=False)
        if reader.is_encrypted:
            raise ApiError(400, "Password-protected PDFs are not supported.")
        pages = len(reader.pages)
    except ApiError:
        raise
    except Exception:
        raise ApiError(400, "PDF is corrupt or unreadable.")
    if pages < 1:
        raise ApiError(400, "PDF has no pages.")
    if pages > MAX_PAGES_PER_FILE:
        raise ApiError(413, f"Each PDF must have {MAX_PAGES_PER_FILE} pages or fewer.")
    return pages


def download_url(token):
    return f"/api/download/{token}"


# --------------------------------------------------------------------------
# Routes
# --------------------------------------------------------------------------
@app.get("/")
def landing():
    room_code = (request.args.get("room") or "").strip()
    if room_code and ROOM_CODE_RE.match(room_code):
        return redirect(f"/app?room={room_code.upper()}", code=302)
    return render_template("landing.html")


@app.get("/app")
def index():
    return render_template("index.html", upload_ttl=UPLOAD_TTL_SECONDS)


@app.get("/healthz")
def healthz():
    deep = request.args.get("deep", "").lower() in ("1", "true", "yes")
    if not deep:
        return jsonify({"ok": True})

    checks = {}
    try:
        with db() as conn:
            conn.execute("SELECT 1")
        checks["postgres"] = "ok"
    except Exception as e:
        emit(request_id=g.request_id, level="warn", msg="healthz postgres failed", error=repr(e))
        checks["postgres"] = "error"

    try:
        checks["redis"] = "ok" if cache().ping() else "error"
    except Exception as e:
        emit(request_id=g.request_id, level="warn", msg="healthz redis failed", error=repr(e))
        checks["redis"] = "error"

    try:
        if not all([AWS_ENDPOINT_URL_S3, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_BUCKET]):
            raise ApiError(503, "S3 storage is not configured.")
        s3().head_bucket(Bucket=AWS_BUCKET)
        checks["s3"] = "ok"
    except Exception as e:
        emit(request_id=g.request_id, level="warn", msg="healthz s3 failed", error=repr(e))
        checks["s3"] = "error"

    all_ok = all(status == "ok" for status in checks.values())
    return jsonify({"ok": all_ok, "checks": checks}), (200 if all_ok else 503)


@app.post("/api/auth/register")
def auth_register():
    rate_limit("auth")
    ensure_schema()

    body = request.get_json(silent=True) or {}
    email = str(body.get("email") or "").strip().lower()
    password = body.get("password")
    if not email or len(email) > 254 or not EMAIL_RE.match(email):
        raise ApiError(400, "Enter a valid email address.")
    if not isinstance(password, str) or len(password) < 8 or len(password) > 128:
        raise ApiError(400, "Password must be 8 to 128 characters.")

    user_id = str(uuid.uuid4())
    pw_hash = generate_password_hash(password, method="pbkdf2:sha256")
    with db() as conn:
        ins = conn.execute(
            "INSERT INTO users (id, email, password_hash) VALUES (%s, %s, %s) "
            "ON CONFLICT (email) DO NOTHING RETURNING id",
            (user_id, email, pw_hash),
        ).fetchone()
    if ins is None:
        raise ApiError(409, "An account with this email already exists.")

    token = _create_session(user_id, email)
    resp = make_response(jsonify({"user": {"id": user_id, "email": email}}), 201)
    _set_session_cookie(resp, token)
    return resp


@app.post("/api/auth/login")
def auth_login():
    rate_limit("auth")
    ensure_schema()

    body = request.get_json(silent=True) or {}
    email = str(body.get("email") or "").strip().lower()
    password = body.get("password")
    if not email or not isinstance(password, str) or not password:
        raise ApiError(400, "Email and password are required.")

    with db() as conn:
        row = conn.execute("SELECT id::text, email, password_hash FROM users WHERE email=%s", (email,)).fetchone()
    if not row or not check_password_hash(row[2], password):
        raise ApiError(401, "Invalid email or password.")

    user_id, norm_email = str(row[0]), row[1]
    token = _create_session(user_id, norm_email)
    resp = make_response(jsonify({"user": {"id": user_id, "email": norm_email}}), 200)
    _set_session_cookie(resp, token)
    return resp


@app.post("/api/auth/logout")
def auth_logout():
    token = request.cookies.get(SESSION_COOKIE_NAME)
    if token:
        try:
            cache().delete(f"sess:{token}")
        except (redis.RedisError, ApiError) as e:
            emit(request_id=g.request_id, level="warn", msg="logout redis delete failed", error=repr(e))
    resp = make_response(jsonify({"ok": True}), 200)
    _clear_session_cookie(resp)
    return resp


@app.post("/api/auth/forgot-password")
def auth_forgot_password():
    rate_limit("auth")
    ensure_schema()
    body = request.get_json(silent=True) or {}
    email = (body.get("email") or "").strip().lower()
    if not EMAIL_RE.match(email):
        raise ApiError(400, "Please enter a valid email address.")
    with db() as conn:
        row = conn.execute("SELECT id::text FROM users WHERE email=%s", (email,)).fetchone()
    if row:
        token = secrets.token_urlsafe(24)
        try:
            cache().setex(f"pwdreset:{token}", 900, row[0])
            emit(request_id=g.request_id, msg="password reset token issued", user_id=row[0])
        except (redis.RedisError, ApiError) as e:
            emit(request_id=g.request_id, level="warn", msg="pwdreset redis write failed", error=repr(e))
    return jsonify({"ok": True}), 200


@app.post("/api/auth/reset-password")
def auth_reset_password():
    rate_limit("auth")
    ensure_schema()
    body = request.get_json(silent=True) or {}
    token = (body.get("token") or "").strip()
    new_pw = body.get("password") or ""
    if not token or not isinstance(new_pw, str) or len(new_pw) < 8 or len(new_pw) > 128:
        raise ApiError(400, "Valid reset token and password (8-128 chars) are required.")
    try:
        uid = cache().get(f"pwdreset:{token}")
    except (redis.RedisError, ApiError):
        raise ApiError(503, "Password reset service unavailable.")
    if not uid:
        raise ApiError(400, "Reset token is invalid or expired.")
    pw_hash = generate_password_hash(new_pw)
    with db() as conn:
        conn.execute("UPDATE users SET password_hash=%s WHERE id=%s", (pw_hash, uid))
    try:
        cache().delete(f"pwdreset:{token}")
    except (redis.RedisError, ApiError):
        pass
    return jsonify({"ok": True}), 200


@app.post("/api/auth/verify-email")
def auth_verify_email():
    rate_limit("auth")
    body = request.get_json(silent=True) or {}
    token = (body.get("token") or "").strip()
    if not token:
        raise ApiError(400, "Verification token is required.")
    try:
        uid = cache().get(f"verify:{token}")
    except (redis.RedisError, ApiError):
        raise ApiError(503, "Verification service unavailable.")
    if not uid:
        raise ApiError(400, "Verification token is invalid or expired.")
    try:
        cache().delete(f"verify:{token}")
    except (redis.RedisError, ApiError):
        pass
    return jsonify({"ok": True, "verified": True}), 200


@app.delete("/api/auth/account")
@require_auth
def auth_delete_account():
    rate_limit("auth", by_user=True)
    ensure_schema()

    s3_keys = []
    with db() as conn:
        up_rows = conn.execute(
            "DELETE FROM uploaded_files WHERE user_id=%s RETURNING s3_key",
            (g.user_id,),
        ).fetchall()
        mg_rows = conn.execute(
            "DELETE FROM merged_files WHERE user_id=%s RETURNING s3_key",
            (g.user_id,),
        ).fetchall()
        s3_keys.extend(r[0] for r in up_rows if r[0])
        s3_keys.extend(r[0] for r in mg_rows if r[0])
        conn.execute("DELETE FROM room_members WHERE user_id=%s", (g.user_id,))
        conn.execute("DELETE FROM users WHERE id=%s", (g.user_id,))

    if s3_keys:
        try:
            s3_delete_keys(s3_keys)
        except Exception as e:
            emit(request_id=g.request_id, level="warn", msg="account s3 cleanup failed", error=repr(e))

    token = request.cookies.get(SESSION_COOKIE_NAME)
    if token:
        try:
            cache().delete(f"sess:{token}")
        except (redis.RedisError, ApiError) as e:
            emit(request_id=g.request_id, level="warn", msg="account session delete failed", error=repr(e))

    resp = make_response(jsonify({"ok": True}), 200)
    _clear_session_cookie(resp)
    return resp


@app.get("/api/auth/me")
def auth_me():
    sess = _load_session_from_cookie()
    if not sess:
        raise ApiError(401, "Authentication required. Please sign in.")
    return jsonify({"user": {"id": sess["user_id"], "email": sess["email"]}})


def _clean_room_name(raw):
    text = re.sub(r"[\x00-\x1f\x7f]", "", str(raw or "")).strip()[:80]
    return text or "Shared Merge Room"


def _require_room_member(conn, raw_code, user_id):
    if not isinstance(raw_code, str) or not ROOM_CODE_RE.match(raw_code.strip()):
        raise ApiError(400, "Invalid room code.")
    code = raw_code.strip().upper()
    row = conn.execute(
        """SELECT r.id::text, r.code, r.name,
                  GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (r.expires_at - NOW())))::int)
           FROM rooms r
           JOIN room_members rm ON rm.room_id = r.id
           WHERE r.code=%s AND rm.user_id=%s AND r.expires_at > NOW()""",
        (code, user_id),
    ).fetchone()
    if not row:
        raise ApiError(404, "Shared room not found.")
    return {"id": str(row[0]), "code": row[1], "name": row[2], "expires_in": int(row[3])}


@app.post("/api/rooms")
@require_auth
def create_room():
    rate_limit("rooms", by_user=True)
    ensure_schema()

    body = request.get_json(silent=True) or {}
    name = _clean_room_name(body.get("name"))
    room_id = str(uuid.uuid4())
    code = None
    with db() as conn:
        for _ in range(5):
            cand = "".join(secrets.choice(ROOM_ALPHABET) for _ in range(8))
            ins = conn.execute(
                """INSERT INTO rooms (id, code, name, created_by, expires_at)
                   VALUES (%s, %s, %s, %s, NOW() + make_interval(secs => %s))
                   ON CONFLICT (code) DO NOTHING RETURNING code""",
                (room_id, cand, name, g.user_id, ROOM_TTL_SECONDS),
            ).fetchone()
            if ins:
                code = ins[0]
                break
        if not code:
            raise ApiError(500, "Could not allocate a unique room code. Please try again.")
        conn.execute(
            "INSERT INTO room_members (room_id, user_id, role) VALUES (%s, %s, 'owner') "
            "ON CONFLICT (room_id, user_id) DO NOTHING",
            (room_id, g.user_id),
        )
    return jsonify({"room": {"id": room_id, "code": code, "name": name, "expires_in": ROOM_TTL_SECONDS}}), 201


@app.post("/api/rooms/<code>/join")
@require_auth
def join_room(code):
    rate_limit("rooms", by_user=True)
    ensure_schema()

    if not ROOM_CODE_RE.match(code.strip()):
        raise ApiError(400, "Invalid room code.")
    norm_code = code.strip().upper()
    with db() as conn:
        row = conn.execute(
            """SELECT id::text, code, name,
                      GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (expires_at - NOW())))::int)
               FROM rooms WHERE code=%s AND expires_at > NOW()""",
            (norm_code,),
        ).fetchone()
        if not row:
            raise ApiError(404, "Shared room not found or expired.")
        conn.execute(
            "INSERT INTO room_members (room_id, user_id, role) VALUES (%s, %s, 'member') "
            "ON CONFLICT (room_id, user_id) DO NOTHING",
            (str(row[0]), g.user_id),
        )
    return jsonify({"room": {"id": str(row[0]), "code": row[1], "name": row[2], "expires_in": int(row[3])}})


@app.get("/api/rooms/<code>")
@require_auth
def get_room(code):
    rate_limit("files", by_user=True)
    ensure_schema()

    with db() as conn:
        room = _require_room_member(conn, code, g.user_id)
        member_rows = conn.execute(
            """SELECT u.id::text, u.email, rm.role
               FROM room_members rm
               JOIN users u ON u.id = rm.user_id
               WHERE rm.room_id=%s
               ORDER BY rm.joined_at ASC""",
            (room["id"],),
        ).fetchall()
        up_rows = conn.execute(
            """SELECT id::text, filename, file_size, page_count, position,
                      COALESCE(uploaded_by_email, ''), user_id::text, created_at,
                      GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (expires_at - NOW())))::int)
               FROM uploaded_files
               WHERE room_id=%s AND expires_at > NOW()
               ORDER BY position ASC, created_at ASC""",
            (room["id"],),
        ).fetchall()
        mg_rows = conn.execute(
            """SELECT id::text, filename, file_size, page_count, created_at,
                      GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (expires_at - NOW())))::int)
               FROM merged_files
               WHERE room_id=%s AND expires_at > NOW()
               ORDER BY created_at DESC LIMIT 5""",
            (room["id"],),
        ).fetchall()

    uploads = []
    for r in up_rows:
        created = r[7].isoformat() if hasattr(r[7], "isoformat") else str(r[7])
        uploads.append(
            {
                "file_id": str(r[0]),
                "filename": r[1],
                "file_size": r[2],
                "pages": r[3],
                "position": int(r[4]),
                "uploaded_by": r[5],
                "uploaded_by_user_id": str(r[6]),
                "created_at": created,
                "expires_in": int(r[8]),
            }
        )

    merged = []
    for r in mg_rows:
        created = r[4].isoformat() if hasattr(r[4], "isoformat") else str(r[4])
        merged.append(
            {
                "merged_id": str(r[0]),
                "filename": r[1],
                "file_size": r[2],
                "pages": r[3],
                "created_at": created,
                "expires_in": int(r[5]),
            }
        )

    latest_merge = None
    if merged:
        top = merged[0]
        dl_ttl = max(1, min(CACHE_TTL_SECONDS, top["expires_in"]))
        token = None
        try:
            rd = cache()
            cached_raw = rd.get(f"room_latest:{room['id']}")
            if cached_raw:
                info = json.loads(cached_raw)
                if info.get("merged_id") == top["merged_id"] and info.get("token") and rd.exists(f"dl:{info['token']}"):
                    token = info["token"]
                    if "expires_at" in info:
                        dl_ttl = max(1, min(CACHE_TTL_SECONDS, int(info["expires_at"] - time.time())))
            if not token:
                token = new_download_token(top["merged_id"], ttl=dl_ttl)
                rd.setex(
                    f"room_latest:{room['id']}",
                    dl_ttl,
                    json.dumps(
                        {
                            "merged_id": top["merged_id"],
                            "token": token,
                            "expires_at": int(time.time()) + dl_ttl,
                        }
                    ),
                )
        except (redis.RedisError, ApiError, ValueError, KeyError) as e:
            emit(request_id=g.request_id, level="warn", msg="room latest token lookup failed", error=repr(e))
            token = None

        latest_merge = {
            "merged_id": top["merged_id"],
            "filename": top["filename"],
            "pages": top["pages"],
            "expires_in": dl_ttl,
            "download_token": token,
            "download_url": download_url(token) if token else None,
        }

    return jsonify(
        {
            "room": room,
            "members": [{"user_id": str(m[0]), "email": m[1], "role": m[2]} for m in member_rows],
            "uploads": uploads,
            "merged": merged,
            "latest_merge": latest_merge,
        }
    )


@app.patch("/api/rooms/<code>/order")
@require_auth
def reorder_room_files(code):
    rate_limit("rooms", by_user=True)
    ensure_schema()

    body = request.get_json(silent=True) or {}
    raw_ids = body.get("file_ids")
    if not isinstance(raw_ids, list) or not all(isinstance(i, str) and UUID_RE.match(i) for i in raw_ids):
        raise ApiError(400, "'file_ids' must be a list of UUID strings.")
    norm_ids = [str(uuid.UUID(i)) for i in dict.fromkeys(raw_ids)]

    with db() as conn:
        room = _require_room_member(conn, code, g.user_id)
        for pos, fid in enumerate(norm_ids):
            conn.execute(
                "UPDATE uploaded_files SET position=%s WHERE id=%s AND room_id=%s",
                (pos, fid, room["id"]),
            )
    return jsonify({"ok": True, "order": norm_ids})


@app.delete("/api/files")
@require_auth
def purge_files():
    rate_limit("delete", by_user=True)
    ensure_schema()

    s3_keys = []
    with db() as conn:
        up_rows = conn.execute(
            "DELETE FROM uploaded_files WHERE user_id=%s AND room_id IS NULL RETURNING s3_key",
            (g.user_id,),
        ).fetchall()
        mg_rows = conn.execute(
            "DELETE FROM merged_files WHERE user_id=%s AND room_id IS NULL RETURNING s3_key",
            (g.user_id,),
        ).fetchall()
        s3_keys.extend(r[0] for r in up_rows if r[0])
        s3_keys.extend(r[0] for r in mg_rows if r[0])

    if s3_keys:
        try:
            s3_delete_keys(s3_keys)
        except Exception as e:
            emit(request_id=g.request_id, level="warn", msg="purge s3 cleanup failed", error=repr(e))

    return jsonify({"deleted_uploads": len(up_rows), "deleted_merged": len(mg_rows)}), 200


@app.get("/api/files")
@require_auth
def list_files():
    rate_limit("files", by_user=True)
    ensure_schema()

    with db() as conn:
        up_rows = conn.execute(
            """SELECT id::text, filename, file_size, page_count, created_at,
                      GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (expires_at - NOW())))::int)
               FROM uploaded_files
               WHERE user_id=%s AND room_id IS NULL AND expires_at > NOW()
               ORDER BY created_at ASC""",
            (g.user_id,),
        ).fetchall()
        mg_rows = conn.execute(
            """SELECT id::text, filename, file_size, page_count, created_at,
                      GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (expires_at - NOW())))::int)
               FROM merged_files
               WHERE user_id=%s AND room_id IS NULL AND expires_at > NOW()
               ORDER BY created_at DESC LIMIT 10""",
            (g.user_id,),
        ).fetchall()

    def _fmt(rows, id_key):
        out = []
        for r in rows:
            created = r[4].isoformat() if hasattr(r[4], "isoformat") else str(r[4])
            out.append(
                {
                    id_key: str(r[0]),
                    "filename": r[1],
                    "file_size": r[2],
                    "pages": r[3],
                    "created_at": created,
                    "expires_in": int(r[5]),
                }
            )
        return out

    return jsonify({"uploads": _fmt(up_rows, "file_id"), "merged": _fmt(mg_rows, "merged_id")})


@app.post("/api/upload/presign")
@require_auth
def presign_upload():
    rate_limit("upload", by_user=True)
    body = request.get_json(silent=True) or {}
    filename = clean_filename(body.get("filename") or "document.pdf")
    size = body.get("size")
    if isinstance(size, bool) or not isinstance(size, int) or size < 1 or size > MAX_MERGE_TOTAL_BYTES:
        raise ApiError(400, f"'size' must be between 1 and {MAX_MERGE_TOTAL_BYTES} bytes.")
    file_id = str(uuid.uuid4())
    s3_key = f"uploads/{g.user_id}/{file_id}.pdf"
    try:
        url = s3().generate_presigned_url(
            "put_object",
            Params={"Bucket": AWS_BUCKET, "Key": s3_key, "ContentType": "application/pdf"},
            ExpiresIn=PRESIGNED_URL_TTL_SECONDS,
        )
    except Exception as e:
        emit(request_id=g.request_id, level="error", msg="presign upload failed", error=repr(e))
        raise ApiError(503, "Object storage unavailable.")
    return (
        jsonify(
            {
                "file_id": file_id,
                "s3_key": s3_key,
                "filename": filename,
                "upload_url": url,
                "expires_in": PRESIGNED_URL_TTL_SECONDS,
            }
        ),
        200,
    )


@app.post("/api/upload")
@require_auth
def upload():
    rate_limit("upload", by_user=True)
    ensure_schema()

    f = request.files.get("file")
    if f is None:
        raise ApiError(400, "No file provided (multipart field 'file').")
    if f.mimetype not in ("application/pdf", "application/x-pdf", "application/octet-stream"):
        raise ApiError(400, "Only PDF files are accepted.")

    data = f.read(MAX_UPLOAD_BYTES + 1)
    if len(data) > MAX_UPLOAD_BYTES:
        raise ApiError(413, "Each PDF must be 4MB or smaller.")
    if not data:
        raise ApiError(400, "File is empty.")

    pages = validate_pdf(data)
    content_hash = hashlib.sha256(data).hexdigest()
    file_id = str(uuid.uuid4())
    filename = clean_filename(f.filename)
    raw_room_code = (request.form.get("room_code") or "").strip()

    room = None
    next_pos = 0
    with db() as conn:
        if raw_room_code:
            room = _require_room_member(conn, raw_room_code, g.user_id)
            active_cnt, active_bytes = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(file_size), 0) FROM uploaded_files "
                "WHERE room_id=%s AND expires_at > NOW()",
                (room["id"],),
            ).fetchone()
            next_pos = int(
                conn.execute(
                    "SELECT COALESCE(MAX(position), -1) + 1 FROM uploaded_files "
                    "WHERE room_id=%s AND expires_at > NOW()",
                    (room["id"],),
                ).fetchone()[0]
            )
            existing = conn.execute(
                "SELECT s3_key FROM uploaded_files WHERE room_id=%s AND content_hash=%s AND expires_at > NOW() "
                "ORDER BY expires_at DESC LIMIT 1",
                (room["id"], content_hash),
            ).fetchone()
        else:
            active_cnt, active_bytes = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(file_size), 0) FROM uploaded_files "
                "WHERE user_id=%s AND room_id IS NULL AND expires_at > NOW()",
                (g.user_id,),
            ).fetchone()
            existing = conn.execute(
                "SELECT s3_key FROM uploaded_files WHERE user_id=%s AND room_id IS NULL "
                "AND content_hash=%s AND expires_at > NOW() ORDER BY expires_at DESC LIMIT 1",
                (g.user_id, content_hash),
            ).fetchone()

        if int(active_cnt) >= MAX_USER_ACTIVE_FILES:
            raise ApiError(429, f"Active upload limit reached ({MAX_USER_ACTIVE_FILES} files). Remove old files first.")
        if int(active_bytes) + len(data) > MAX_USER_ACTIVE_BYTES:
            raise ApiError(413, "Active storage quota (100MB) exceeded. Remove old files first.")

    uploaded_new_s3 = existing is None
    prefix = f"room-{room['id']}" if room else g.user_id
    s3_key = existing[0] if existing else f"uploads/{prefix}/{file_id}.pdf"
    if uploaded_new_s3:
        s3_put_pdf(s3_key, data)
    try:
        with db() as conn:
            conn.execute(
                """INSERT INTO uploaded_files
                   (id, user_id, room_id, position, uploaded_by_email, filename,
                    file_size, page_count, content_hash, s3_key, expires_at)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW() + make_interval(secs => %s))""",
                (
                    file_id,
                    g.user_id,
                    room["id"] if room else None,
                    next_pos,
                    g.user_email,
                    filename,
                    len(data),
                    pages,
                    content_hash,
                    s3_key,
                    UPLOAD_TTL_SECONDS,
                ),
            )
    except Exception:
        if uploaded_new_s3:
            try:
                s3_delete_keys([s3_key])
            except Exception as cleanup_err:
                emit(request_id=g.request_id, level="warn", msg="orphan s3 cleanup failed", error=repr(cleanup_err))
        raise
    g.file_count = 1
    maybe_cleanup()
    resp_body = {"file_id": file_id, "filename": filename, "pages": pages, "expires_in": UPLOAD_TTL_SECONDS}
    if room:
        resp_body["room_code"] = room["code"]
        resp_body["position"] = next_pos
        resp_body["uploaded_by"] = g.user_email
    return jsonify(resp_body), 201


def _authorize_upload(conn, file_id, user_id, require_active=False):
    if not UUID_RE.match(file_id):
        raise ApiError(400, "Invalid file ID.")
    norm_id = str(uuid.UUID(file_id))
    clause = " AND expires_at > NOW()" if require_active else ""
    info = conn.execute(
        f"SELECT user_id::text, room_id::text, s3_key, filename FROM uploaded_files WHERE id=%s{clause}",
        (norm_id,),
    ).fetchone()
    if not info:
        raise ApiError(404, "Uploaded file not found.")
    owner_id, room_id, s3_key, filename = info
    if room_id is None:
        if owner_id != user_id:
            raise ApiError(404, "Uploaded file not found.")
    else:
        is_member = conn.execute(
            "SELECT 1 FROM room_members WHERE room_id=%s AND user_id=%s",
            (room_id, user_id),
        ).fetchone()
        if not is_member:
            raise ApiError(404, "Uploaded file not found.")
    return norm_id, s3_key, filename


@app.get("/api/upload/<file_id>/content")
@require_auth
def get_upload_content(file_id):
    rate_limit("download", by_user=True)
    ensure_schema()

    with db() as conn:
        _, s3_key, _ = _authorize_upload(conn, file_id, g.user_id, require_active=True)

    blob = s3_get_bytes(s3_key)
    if blob is None:
        raise ApiError(404, "Uploaded file not found.")
    resp = make_response(blob, 200)
    resp.headers["Content-Type"] = "application/pdf"
    resp.headers["Cache-Control"] = "private, max-age=300"
    return resp


@app.delete("/api/upload/<file_id>")
@require_auth
def delete_upload(file_id):
    rate_limit("delete", by_user=True)
    ensure_schema()

    with db() as conn:
        norm_id, _, _ = _authorize_upload(conn, file_id, g.user_id, require_active=False)
        row = conn.execute("DELETE FROM uploaded_files WHERE id=%s RETURNING s3_key", (norm_id,)).fetchone()
        if not row:
            raise ApiError(404, "Uploaded file not found.")
        still_used = conn.execute("SELECT 1 FROM uploaded_files WHERE s3_key=%s LIMIT 1", (row[0],)).fetchone()
    if not still_used:
        s3_delete_keys([row[0]])
    return jsonify({"deleted": True, "file_id": norm_id})


def _validate_rotations(raw):
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ApiError(400, "'rotations' must be an object mapping page numbers to degrees.")
    out = {}
    for k, v in raw.items():
        if not str(k).isdigit() or int(k) < 1:
            raise ApiError(400, "'rotations' keys must be positive page numbers.")
        if isinstance(v, bool) or v not in (0, 90, 180, 270):
            raise ApiError(400, "Rotation angle must be 0, 90, 180, or 270.")
        if v:
            out[int(k)] = v
    return out


def _validate_coord(val, name):
    if isinstance(val, bool) or not isinstance(val, (int, float)) or not (0.0 <= float(val) <= 1.0):
        raise ApiError(400, f"Annotation '{name}' must be a number between 0 and 1.")
    return float(val)


def _validate_annotations(raw):
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ApiError(400, "'annotations' must be an object mapping page numbers to lists.")
    out = {}
    for k, items in raw.items():
        if not str(k).isdigit() or int(k) < 1:
            raise ApiError(400, "'annotations' keys must be positive page numbers.")
        if not isinstance(items, list) or len(items) > 50:
            raise ApiError(400, "Each page can have at most 50 annotations.")
        cleaned = []
        for ann in items:
            if not isinstance(ann, dict):
                raise ApiError(400, "Each annotation must be an object.")
            atype = ann.get("type")
            if atype == "text":
                text = ann.get("text")
                if not isinstance(text, str) or not text.strip() or len(text) > 500:
                    raise ApiError(400, "Text annotation must be 1 to 500 characters.")
                x = _validate_coord(ann.get("x"), "x")
                y = _validate_coord(ann.get("y"), "y")
                cleaned.append({"type": "text", "x": x, "y": y, "text": text.strip()})
            elif atype == "highlight":
                x = _validate_coord(ann.get("x"), "x")
                y = _validate_coord(ann.get("y"), "y")
                w = _validate_coord(ann.get("w"), "w")
                h = _validate_coord(ann.get("h"), "h")
                cleaned.append({"type": "highlight", "x": x, "y": y, "w": max(0.01, w), "h": max(0.01, h)})
            elif atype == "draw":
                pts = ann.get("points")
                if not isinstance(pts, list) or len(pts) < 2 or len(pts) > 500:
                    raise ApiError(400, "Draw annotation 'points' must contain 2 to 500 points.")
                norm_pts = []
                for pt in pts:
                    if not isinstance(pt, (list, tuple)) or len(pt) != 2:
                        raise ApiError(400, "Each draw point must be [x, y].")
                    norm_pts.append([_validate_coord(pt[0], "x"), _validate_coord(pt[1], "y")])
                cleaned.append({"type": "draw", "points": norm_pts})
            else:
                raise ApiError(400, "Unsupported annotation type.")
        if cleaned:
            out[int(k)] = cleaned
    return out


def _apply_page_annotations(writer, page_idx, page_obj, anns):
    if not anns:
        return
    box = page_obj.mediabox
    pw = float(box.width)
    ph = float(box.height)
    for ann in anns:
        atype = ann["type"]
        if atype == "text":
            px = pw * ann["x"]
            py = ph * (1.0 - ann["y"])
            x2 = min(pw, px + max(120.0, pw * 0.25))
            y1 = max(0.0, py - 28.0)
            writer.add_annotation(
                page_number=page_idx,
                annotation=FreeText(
                    text=ann["text"],
                    rect=(px, y1, x2, py),
                    font_size="12pt",
                    border_color=None,
                    background_color="fff9c4",
                ),
            )
        elif atype == "highlight":
            x1 = pw * ann["x"]
            x2 = min(pw, pw * (ann["x"] + ann["w"]))
            y2 = ph * (1.0 - ann["y"])
            y1 = max(0.0, ph * (1.0 - (ann["y"] + ann["h"])))
            quad = ArrayObject(
                [
                    FloatObject(x1),
                    FloatObject(y2),
                    FloatObject(x2),
                    FloatObject(y2),
                    FloatObject(x1),
                    FloatObject(y1),
                    FloatObject(x2),
                    FloatObject(y1),
                ]
            )
            writer.add_annotation(
                page_number=page_idx,
                annotation=Highlight(rect=(x1, y1, x2, y2), quad_points=quad, highlight_color="ffeb3b"),
            )
        elif atype == "draw":
            verts = [(pw * pt[0], ph * (1.0 - pt[1])) for pt in ann["points"]]
            writer.add_annotation(page_number=page_idx, annotation=PolyLine(vertices=verts))


def _parse_merge_request(body):
    """Return (entries, source_hash, is_structured, custom_filename, options)."""
    raw_fn = body.get("filename")
    custom_filename = None
    if raw_fn is not None:
        if not isinstance(raw_fn, str):
            raise ApiError(400, "'filename' must be a string.")
        if raw_fn.strip():
            custom_filename = clean_merged_filename(raw_fn)
    fn_suffix = f"|fn:{custom_filename}" if custom_filename else ""

    compress = body.get("compress", False)
    if not isinstance(compress, bool):
        raise ApiError(400, "'compress' must be a boolean.")

    password = body.get("password")
    if password is not None:
        if not isinstance(password, str):
            raise ApiError(400, "'password' must be a string.")
        if len(password) > 128:
            raise ApiError(400, "'password' must be at most 128 characters.")
        if not password:
            password = None

    opt_suffix = "|cmp:1" if compress else ""
    if password:
        pw_digest = hashlib.sha256(password.encode("utf-8")).hexdigest()[:16]
        opt_suffix += f"|pw:{pw_digest}"
    options = {"compress": compress, "password": password}

    if "files" in body:
        raw = body.get("files")
        if not isinstance(raw, list) or not (1 <= len(raw) <= MAX_FILES_PER_MERGE):
            raise ApiError(400, f"'files' must be a list of 1 to {MAX_FILES_PER_MERGE} file entries.")
        entries = []
        total_sel = 0
        for item in raw:
            if not isinstance(item, dict):
                raise ApiError(400, "Each entry in 'files' must be an object.")
            fid = item.get("file_id")
            if not isinstance(fid, str) or not UUID_RE.match(fid):
                raise ApiError(400, "Each file entry must include a valid UUID 'file_id'.")
            fid = str(uuid.UUID(fid))
            pages = item.get("pages")
            if pages is not None:
                if (
                    not isinstance(pages, list)
                    or not pages
                    or not all(isinstance(p, int) and not isinstance(p, bool) and p >= 1 for p in pages)
                ):
                    raise ApiError(400, "'pages' must be a non-empty list of positive integers.")
                total_sel += len(pages)
                if total_sel > MAX_MERGE_TOTAL_PAGES:
                    raise ApiError(413, f"Combined page count exceeds the {MAX_MERGE_TOTAL_PAGES}-page limit.")
            rotations = _validate_rotations(item.get("rotations"))
            annotations = _validate_annotations(item.get("annotations"))
            entries.append((fid, pages, rotations, annotations))
        spec = json.dumps(
            [
                [
                    fid,
                    pages,
                    sorted(rotations.items()) if rotations else None,
                    sorted(annotations.items()) if annotations else None,
                ]
                for fid, pages, rotations, annotations in entries
            ],
            separators=(",", ":"),
        )
        source_hash = hashlib.sha256(f"v2:{spec}{fn_suffix}{opt_suffix}".encode()).hexdigest()
        return entries, source_hash, True, custom_filename, options

    ids = body.get("file_ids")
    if not isinstance(ids, list) or not all(isinstance(i, str) and UUID_RE.match(i) for i in ids):
        raise ApiError(400, "'file_ids' must be a list of UUID strings.")
    ids = [str(uuid.UUID(i)) for i in ids]  # normalise for stable hashing
    if not (MIN_FILES_PER_MERGE <= len(ids) <= MAX_FILES_PER_MERGE):
        raise ApiError(400, f"Provide between {MIN_FILES_PER_MERGE} and {MAX_FILES_PER_MERGE} files.")
    entries = [(fid, None, {}, {}) for fid in ids]
    source_hash = hashlib.sha256((",".join(ids) + fn_suffix + opt_suffix).encode()).hexdigest()
    return entries, source_hash, False, custom_filename, options


@app.post("/api/merge")
@require_auth
def merge():
    rate_limit("merge", by_user=True)
    ensure_schema()

    body = request.get_json(silent=True) or {}
    entries, source_hash, is_structured, custom_filename, merge_opts = _parse_merge_request(body)
    raw_room_code = body.get("room_code")
    if raw_room_code is not None and not isinstance(raw_room_code, str):
        raise ApiError(400, "'room_code' must be a string.")

    room = None
    if raw_room_code and raw_room_code.strip():
        with db() as conn:
            room = _require_room_member(conn, raw_room_code.strip(), g.user_id)

    ids = [fid for fid, *_ in entries]
    g.file_count = len(ids)
    cache_key = f"merge:room:{room['id']}:{source_hash}" if room else f"merge:{g.user_id}:{source_hash}"
    r = None
    cached = None
    try:
        r = cache()
        cached = r.get(cache_key)
    except (redis.RedisError, ApiError) as e:
        emit(request_id=g.request_id, level="warn", msg="redis cache read failed", error=repr(e))

    # 1) Layerbase cache hit -> reuse merged file and its token
    if cached:
        try:
            info = json.loads(cached)
            token = info["token"]
            ttl_left = CACHE_TTL_SECONDS
            if "expires_at" in info:
                ttl_left = max(1, min(CACHE_TTL_SECONDS, int(info["expires_at"] - time.time())))
            if not r.exists(f"dl:{token}"):
                token = new_download_token(info["merged_file_id"], ttl=ttl_left)
                info["token"] = token
                info["expires_at"] = int(time.time()) + ttl_left
                r.setex(cache_key, ttl_left, json.dumps(info))
            if room:
                r.setex(
                    f"room_latest:{room['id']}",
                    ttl_left,
                    json.dumps(
                        {
                            "merged_id": info["merged_file_id"],
                            "token": token,
                            "expires_at": int(time.time()) + ttl_left,
                        }
                    ),
                )
            g.cache_hit = True
            return jsonify(
                {
                    "download_token": token,
                    "download_url": download_url(token),
                    "pages": info.get("pages"),
                    "cached": True,
                    "expires_in": ttl_left,
                }
            )
        except (ValueError, KeyError):
            try:
                r.delete(cache_key)
            except (redis.RedisError, ApiError):
                pass
        except (redis.RedisError, ApiError) as e:
            emit(request_id=g.request_id, level="warn", msg="redis cache refresh failed", error=repr(e))

    g.cache_hit = False

    merged_id = None
    pages = None
    ttl = CACHE_TTL_SECONDS
    keys = {}
    resolved_entries = []
    merged_filename = custom_filename or f"merged-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}.pdf"
    with db() as conn:
        # 2) Neon-level dedupe (scoped per room or per user; survives Layerbase TTL expiry)
        if room:
            row = conn.execute(
                "SELECT id, page_count, GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (expires_at - NOW())))::int) "
                "FROM merged_files WHERE room_id=%s AND source_hash=%s AND expires_at > NOW()",
                (room["id"], source_hash),
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT id, page_count, GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (expires_at - NOW())))::int) "
                "FROM merged_files WHERE user_id=%s AND room_id IS NULL AND source_hash=%s AND expires_at > NOW()",
                (g.user_id, source_hash),
            ).fetchone()

        if row and row[2] >= MIN_REUSE_TTL_SECONDS:
            merged_id, pages = str(row[0]), row[1]
            ttl = min(CACHE_TTL_SECONDS, int(row[2]))
        else:
            # Validate ownership/room membership, presence, size, & selected pages before reading from S3
            unique_ids = list(set(ids))
            if room:
                meta = conn.execute(
                    "SELECT id::text, file_size, page_count, s3_key FROM uploaded_files "
                    "WHERE room_id=%s AND id = ANY(%s::uuid[]) AND expires_at > NOW()",
                    (room["id"], unique_ids),
                ).fetchall()
            else:
                meta = conn.execute(
                    "SELECT id::text, file_size, page_count, s3_key FROM uploaded_files "
                    "WHERE user_id=%s AND room_id IS NULL AND id = ANY(%s::uuid[]) AND expires_at > NOW()",
                    (g.user_id, unique_ids),
                ).fetchall()
            sizes = {m[0]: m[1] for m in meta}
            page_counts = {m[0]: m[2] for m in meta}
            keys = {m[0]: m[3] for m in meta}
            missing = [i for i in unique_ids if i not in sizes]
            if missing:
                if row and row[2] > 0:
                    merged_id, pages = str(row[0]), row[1]
                    ttl = max(1, min(CACHE_TTL_SECONDS, int(row[2])))
                else:
                    raise ApiError(404, "Some files were not found or have expired. Please upload them again.")
            else:
                size_ids = unique_ids if is_structured else ids
                if sum(sizes[i] for i in size_ids) > MAX_MERGE_TOTAL_BYTES:
                    raise ApiError(413, "Combined size exceeds the 25MB limit.")
                total_selected_pages = 0
                for uid, sel_pages, rots, anns in entries:
                    max_p = page_counts[uid]
                    if sel_pages is None:
                        eff = list(range(1, max_p + 1))
                    else:
                        bad = next((p for p in sel_pages if p > max_p), None)
                        if bad is not None:
                            raise ApiError(400, f"Page {bad} is out of range (PDF has {max_p} pages).")
                        eff = sel_pages
                    total_selected_pages += len(eff)
                    resolved_entries.append((uid, eff, rots, anns))
                if total_selected_pages > MAX_MERGE_TOTAL_PAGES:
                    raise ApiError(413, f"Combined page count exceeds the {MAX_MERGE_TOTAL_PAGES}-page limit.")
                if row:
                    near_exp = conn.execute(
                        "DELETE FROM merged_files WHERE id=%s RETURNING s3_key",
                        (row[0],),
                    ).fetchone()
                    if near_exp:
                        try:
                            s3_delete_keys([near_exp[0]])
                        except Exception as cleanup_err:
                            emit(
                                request_id=g.request_id,
                                level="warn",
                                msg="near-expired s3 cleanup failed",
                                error=repr(cleanup_err),
                            )

    if merged_id is None:
        blobs = {}
        for uid in set(ids):
            blob = s3_get_bytes(keys[uid])
            if blob is None:
                raise ApiError(404, "Some files were not found or have expired. Please upload them again.")
            blobs[uid] = blob

        # 3) In-memory merge, in the exact requested file & page order
        writer = PdfWriter()
        readers = {}
        pages = 0
        try:
            for uid, eff, rots, anns in resolved_entries:
                reader = readers.get(uid)
                if reader is None:
                    reader = PdfReader(io.BytesIO(blobs[uid]), strict=False)
                    readers[uid] = reader
                if (
                    not rots
                    and not anns
                    and len(eff) == len(reader.pages)
                    and eff == list(range(1, len(reader.pages) + 1))
                ):
                    writer.append(reader)
                elif not rots and not anns:
                    writer.append(reader, pages=[p - 1 for p in eff])
                else:
                    for p_num in eff:
                        writer.add_page(reader.pages[p_num - 1])
                        page_idx = len(writer.pages) - 1
                        deg = rots.get(p_num, 0)
                        if deg:
                            writer.pages[page_idx].rotate(deg)
                        _apply_page_annotations(writer, page_idx, writer.pages[page_idx], anns.get(p_num))
                pages += len(eff)
            if merge_opts["compress"]:
                for pg in writer.pages:
                    pg.compress_content_streams()
            if merge_opts["password"]:
                writer.encrypt(merge_opts["password"])
            out = io.BytesIO()
            writer.write(out)
        except Exception as e:
            emit(request_id=g.request_id, level="error", msg="merge failed", error=repr(e))
            raise ApiError(422, "Could not merge these PDFs. One may be damaged.")
        finally:
            writer.close()
        merged = out.getvalue()
        del blobs, readers

        merged_id = str(uuid.uuid4())
        merged_prefix = f"room-{room['id']}" if room else g.user_id
        merged_key = f"merged/{merged_prefix}/{merged_id}.pdf"
        s3_put_pdf(merged_key, merged, download_name=merged_filename)

        try:
            with db() as conn:
                if room:
                    expired = conn.execute(
                        "DELETE FROM merged_files WHERE room_id=%s AND source_hash=%s AND expires_at <= NOW() "
                        "RETURNING s3_key",
                        (room["id"], source_hash),
                    ).fetchone()
                else:
                    expired = conn.execute(
                        "DELETE FROM merged_files WHERE user_id=%s AND room_id IS NULL "
                        "AND source_hash=%s AND expires_at <= NOW() RETURNING s3_key",
                        (g.user_id, source_hash),
                    ).fetchone()
                if expired:
                    try:
                        s3_delete_keys([expired[0]])
                    except Exception as cleanup_err:
                        emit(
                            request_id=g.request_id,
                            level="warn",
                            msg="expired s3 cleanup failed",
                            error=repr(cleanup_err),
                        )
                if room:
                    ins = conn.execute(
                        """INSERT INTO merged_files
                           (id, user_id, room_id, source_hash, filename, file_size, page_count, s3_key, expires_at)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW() + make_interval(secs => %s))
                           ON CONFLICT (room_id, source_hash) WHERE room_id IS NOT NULL DO NOTHING RETURNING id""",
                        (
                            merged_id,
                            g.user_id,
                            room["id"],
                            source_hash,
                            merged_filename,
                            len(merged),
                            pages,
                            merged_key,
                            MERGED_TTL_SECONDS,
                        ),
                    ).fetchone()
                    if ins is None:
                        won = conn.execute(
                            "SELECT id, page_count FROM merged_files WHERE room_id=%s AND source_hash=%s",
                            (room["id"], source_hash),
                        ).fetchone()
                        merged_id, pages = str(won[0]), won[1]
                        s3_delete_keys([merged_key])
                else:
                    ins = conn.execute(
                        """INSERT INTO merged_files
                           (id, user_id, room_id, source_hash, filename, file_size, page_count, s3_key, expires_at)
                           VALUES (%s, %s, NULL, %s, %s, %s, %s, %s, NOW() + make_interval(secs => %s))
                           ON CONFLICT (user_id, source_hash) DO NOTHING RETURNING id""",
                        (
                            merged_id,
                            g.user_id,
                            source_hash,
                            merged_filename,
                            len(merged),
                            pages,
                            merged_key,
                            MERGED_TTL_SECONDS,
                        ),
                    ).fetchone()
                    if ins is None:
                        won = conn.execute(
                            "SELECT id, page_count FROM merged_files WHERE user_id=%s AND room_id IS NULL "
                            "AND source_hash=%s",
                            (g.user_id, source_hash),
                        ).fetchone()
                        merged_id, pages = str(won[0]), won[1]
                        s3_delete_keys([merged_key])
        except Exception:
            try:
                s3_delete_keys([merged_key])
            except Exception as cleanup_err:
                emit(
                    request_id=g.request_id,
                    level="warn",
                    msg="orphan merged s3 cleanup failed",
                    error=repr(cleanup_err),
                )
            raise

    token = secrets.token_urlsafe(32)
    try:
        if r is None:
            r = cache()
        r.setex(f"dl:{token}", ttl, merged_id)
        payload = {
            "merged_file_id": merged_id,
            "token": token,
            "pages": pages,
            "expires_at": int(time.time()) + ttl,
        }
        r.setex(cache_key, ttl, json.dumps(payload))
        if room:
            r.setex(
                f"room_latest:{room['id']}",
                ttl,
                json.dumps(
                    {
                        "merged_id": merged_id,
                        "token": token,
                        "expires_at": int(time.time()) + ttl,
                    }
                ),
            )
    except (redis.RedisError, ApiError) as e:
        emit(request_id=g.request_id, level="warn", msg="redis cache write failed", error=repr(e))
    maybe_cleanup()
    return jsonify(
        {
            "download_token": token,
            "download_url": download_url(token),
            "pages": pages,
            "cached": False,
            "expires_in": ttl,
        }
    )


@app.get("/api/download/<token>")
@require_auth
def download(token):
    rate_limit("download", by_user=True)
    ensure_schema()
    try:
        merged_id = cache().get(f"dl:{token}")
    except redis.RedisError as e:
        emit(request_id=g.request_id, level="warn", msg="redis download lookup failed", error=repr(e))
        raise ApiError(503, "Download cache is temporarily unavailable. Please try again.")
    if not merged_id:
        raise ApiError(410, "This download link has expired. Merge your files again.")

    with db() as conn:
        row = conn.execute(
            "SELECT user_id::text, room_id::text, filename, s3_key "
            "FROM merged_files WHERE id=%s AND expires_at > NOW()",
            (merged_id,),
        ).fetchone()
        if not row:
            raise ApiError(410, "The merged file is no longer available.")
        owner_id, room_id, fname, s3_key = row
        if room_id is None:
            if owner_id != g.user_id:
                raise ApiError(404, "Merged file not found.")
        else:
            is_member = conn.execute(
                "SELECT 1 FROM room_members WHERE room_id=%s AND user_id=%s",
                (room_id, g.user_id),
            ).fetchone()
            if not is_member:
                raise ApiError(404, "Merged file not found.")

    inline = request.args.get("inline") == "1"
    url = s3_presigned_download_url(s3_key, fname, inline=inline)
    resp = redirect(url, code=302)
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.get("/api/cron/cleanup")
def cron_cleanup():
    auth = request.headers.get("Authorization", "")
    if not CRON_SECRET or not hmac.compare_digest(auth, f"Bearer {CRON_SECRET}"):
        raise ApiError(401, "Unauthorized.")
    ensure_schema()
    return jsonify(run_cleanup())


if __name__ == "__main__":
    app.run(debug=True, port=5000)

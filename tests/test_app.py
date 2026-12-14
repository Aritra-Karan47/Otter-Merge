import io
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError
from pypdf import PdfReader, PdfWriter

import app as otter_app


def make_pdf_bytes(num_pages=1, text_hint=None):
    writer = PdfWriter()
    for _ in range(num_pages):
        writer.add_blank_page(width=200, height=200)
    if text_hint:
        writer.add_metadata({"/Title": text_hint})
    buf = io.BytesIO()
    writer.write(buf)
    writer.close()
    return buf.getvalue()


class FakePipeline:
    def __init__(self, store):
        self.store = store
        self.ops = []

    def incr(self, key):
        self.ops.append(("incr", key))

    def expire(self, key, ttl):
        self.ops.append(("expire", key, ttl))

    def execute(self):
        results = []
        for op in self.ops:
            if op[0] == "incr":
                val = int(self.store.data.get(op[1], 0)) + 1
                self.store.data[op[1]] = str(val)
                results.append(val)
            elif op[0] == "expire":
                results.append(True)
        return results


class FakeRedis:
    def __init__(self):
        self.data = {}

    def ping(self):
        return True

    def get(self, key):
        return self.data.get(key)

    def setex(self, key, _ttl, value):
        self.data[key] = value
        return True

    def exists(self, key):
        return 1 if key in self.data else 0

    def delete(self, *keys):
        for k in keys:
            self.data.pop(k, None)

    def pipeline(self):
        return FakePipeline(self)


class FakeBody:
    def __init__(self, payload):
        self._payload = payload

    def read(self):
        return self._payload


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.last_modified = {}
        self.presigned_calls = []

    def put_object(self, Bucket, Key, Body, **_kwargs):
        self.objects[(Bucket, Key)] = bytes(Body)
        self.last_modified[(Bucket, Key)] = datetime.now(timezone.utc)

    def get_object(self, Bucket, Key):
        data = self.objects.get((Bucket, Key))
        if data is None:
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "Not found"}}, "GetObject")
        return {"Body": FakeBody(data)}

    def delete_objects(self, Bucket, Delete):
        for item in Delete.get("Objects", []):
            self.objects.pop((Bucket, item["Key"]), None)
            self.last_modified.pop((Bucket, item["Key"]), None)
        return {"Deleted": Delete.get("Objects", [])}

    def list_objects_v2(self, Bucket, Prefix="", ContinuationToken=None):
        keys = sorted(k for (b, k) in self.objects if b == Bucket and k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        chunk = keys[start : start + 1000]
        contents = [
            {
                "Key": k,
                "LastModified": self.last_modified.get((Bucket, k), datetime.now(timezone.utc)),
            }
            for k in chunk
        ]
        is_trunc = start + 1000 < len(keys)
        res = {"Contents": contents, "IsTruncated": is_trunc}
        if is_trunc:
            res["NextContinuationToken"] = str(start + 1000)
        return res

    def generate_presigned_url(self, _op, Params, ExpiresIn):
        self.presigned_calls.append(dict(Params))
        return f"https://s3.example.test/{Params['Bucket']}/{Params['Key']}?expires={ExpiresIn}"

    def head_bucket(self, Bucket):
        return {"ResponseMetadata": {"HTTPStatusCode": 200}, "Bucket": Bucket}


class FakeResult:
    def __init__(self, rows=None, rowcount=0):
        self._rows = rows or []
        self.rowcount = rowcount

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class FakeDBState:
    def __init__(self):
        self.users = {}
        self.rooms = {}
        self.room_members = {}
        self.uploaded = {}
        self.merged = {}
        self.force_race_source_hash = None
        self.default_user_id = str(uuid.uuid4())


class FakeConn:
    def __init__(self, state):
        self.state = state

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, sql, params=None):
        norm = " ".join(sql.split())
        now = datetime.now(timezone.utc)

        if norm == "SELECT 1":
            return FakeResult([(1,)])

        if norm.startswith("INSERT INTO users"):
            uid, email, pw_hash = params
            if any(u["email"] == email for u in self.state.users.values()):
                return FakeResult([])
            self.state.users[uid] = {"id": uid, "email": email, "password_hash": pw_hash}
            return FakeResult([(uid,)], rowcount=1)

        if norm.startswith("SELECT id::text, email, password_hash FROM users WHERE email=%s"):
            email = params[0]
            for u in self.state.users.values():
                if u["email"] == email:
                    return FakeResult([(u["id"], u["email"], u["password_hash"])])
            return FakeResult([])

        if norm.startswith("INSERT INTO rooms"):
            rid, code, name, created_by, ttl = params
            if any(r["code"] == code for r in self.state.rooms.values()):
                return FakeResult([])
            self.state.rooms[rid] = {
                "id": rid,
                "code": code,
                "name": name,
                "created_by": created_by,
                "created_at": now,
                "expires_at": now + timedelta(seconds=ttl),
            }
            return FakeResult([(code,)], rowcount=1)

        if norm.startswith("INSERT INTO room_members"):
            if "role" in norm and "'owner'" in norm:
                rid, uid = params
                role = "owner"
            elif "role" in norm and "'member'" in norm:
                rid, uid = params
                role = "member"
            else:
                rid, uid, role = params
            self.state.room_members.setdefault(
                (rid, uid), {"room_id": rid, "user_id": uid, "role": role, "joined_at": now}
            )
            return FakeResult(rowcount=1)

        if norm.startswith("SELECT r.id::text, r.code, r.name, GREATEST"):
            code, uid = params
            for r in self.state.rooms.values():
                if r["code"] == code and r["expires_at"] > now and (r["id"], uid) in self.state.room_members:
                    rem = max(0, int((r["expires_at"] - now).total_seconds()))
                    return FakeResult([(r["id"], r["code"], r["name"], rem)])
            return FakeResult([])

        if norm.startswith("SELECT id::text, code, name, GREATEST"):
            code = params[0]
            for r in self.state.rooms.values():
                if r["code"] == code and r["expires_at"] > now:
                    rem = max(0, int((r["expires_at"] - now).total_seconds()))
                    return FakeResult([(r["id"], r["code"], r["name"], rem)])
            return FakeResult([])

        if norm.startswith("SELECT u.id::text, u.email, rm.role FROM room_members"):
            rid = params[0]
            members = [m for (r_id, _), m in self.state.room_members.items() if r_id == rid]
            members.sort(key=lambda m: m["joined_at"])
            rows = []
            for m in members:
                u = self.state.users.get(m["user_id"], {})
                rows.append((m["user_id"], u.get("email", ""), m["role"]))
            return FakeResult(rows)

        if norm.startswith("SELECT 1 FROM room_members WHERE room_id=%s AND user_id=%s"):
            rid, uid = params
            return FakeResult([(1,)]) if (rid, uid) in self.state.room_members else FakeResult([])

        if norm.startswith("SELECT COALESCE(MAX(position), -1) + 1 FROM uploaded_files WHERE room_id=%s"):
            rid = params[0]
            pos = [
                r.get("position", 0)
                for r in self.state.uploaded.values()
                if r.get("room_id") == rid and r["expires_at"] > now
            ]
            return FakeResult([((max(pos) + 1) if pos else 0,)])

        if norm.startswith("SELECT COUNT(*), COALESCE(SUM(file_size), 0) FROM uploaded_files WHERE room_id=%s"):
            rid = params[0]
            rows = [r for r in self.state.uploaded.values() if r.get("room_id") == rid and r["expires_at"] > now]
            return FakeResult([(len(rows), sum(r["file_size"] for r in rows))])

        if norm.startswith("SELECT COUNT(*), COALESCE(SUM(file_size), 0) FROM uploaded_files WHERE user_id=%s"):
            uid = params[0]
            rows = [
                r
                for r in self.state.uploaded.values()
                if r.get("user_id", self.state.default_user_id) == uid
                and r.get("room_id") is None
                and r["expires_at"] > now
            ]
            return FakeResult([(len(rows), sum(r["file_size"] for r in rows))])

        if norm.startswith("SELECT s3_key FROM uploaded_files WHERE room_id=%s AND content_hash=%s"):
            rid, ch = params
            matches = [
                r
                for r in self.state.uploaded.values()
                if r.get("room_id") == rid and r.get("content_hash") == ch and r["expires_at"] > now
            ]
            matches.sort(key=lambda r: r["expires_at"], reverse=True)
            return FakeResult([(matches[0]["s3_key"],)]) if matches else FakeResult([])

        if norm.startswith("SELECT s3_key FROM uploaded_files WHERE user_id=%s AND room_id IS NULL"):
            uid, ch = params
            matches = [
                r
                for r in self.state.uploaded.values()
                if r.get("user_id", self.state.default_user_id) == uid
                and r.get("room_id") is None
                and r.get("content_hash") == ch
                and r["expires_at"] > now
            ]
            matches.sort(key=lambda r: r["expires_at"], reverse=True)
            return FakeResult([(matches[0]["s3_key"],)]) if matches else FakeResult([])

        if norm.startswith("INSERT INTO uploaded_files"):
            fid, uid, rid, pos, email, filename, size, pages, ch, s3_key, ttl = params
            self.state.uploaded[fid] = {
                "id": fid,
                "user_id": uid,
                "room_id": rid,
                "position": pos,
                "uploaded_by_email": email,
                "filename": filename,
                "file_size": size,
                "page_count": pages,
                "content_hash": ch,
                "s3_key": s3_key,
                "created_at": now,
                "expires_at": now + timedelta(seconds=ttl),
            }
            return FakeResult(rowcount=1)

        if norm.startswith("UPDATE uploaded_files SET position=%s WHERE id=%s AND room_id=%s"):
            pos, fid, rid = params
            row = self.state.uploaded.get(fid)
            if row and row.get("room_id") == rid:
                row["position"] = pos
                return FakeResult(rowcount=1)
            return FakeResult(rowcount=0)

        if norm.startswith("SELECT id::text, filename, file_size, page_count, position,"):
            rid = params[0]
            rows = [r for r in self.state.uploaded.values() if r.get("room_id") == rid and r["expires_at"] > now]
            rows.sort(key=lambda r: (r.get("position", 0), r.get("created_at", now)))
            out = [
                (
                    r["id"],
                    r["filename"],
                    r["file_size"],
                    r["page_count"],
                    r.get("position", 0),
                    r.get("uploaded_by_email") or "",
                    r.get("user_id", self.state.default_user_id),
                    r.get("created_at", now),
                    max(0, int((r["expires_at"] - now).total_seconds())),
                )
                for r in rows
            ]
            return FakeResult(out)

        if norm.startswith("SELECT id::text, filename, file_size, page_count, created_at, GREATEST"):
            val = params[0]
            is_merged = "FROM merged_files" in norm
            is_room = "WHERE room_id=%s" in norm
            src = self.state.merged if is_merged else self.state.uploaded
            if is_room:
                rows = [r for r in src.values() if r.get("room_id") == val and r["expires_at"] > now]
                limit = 5 if is_merged else None
            else:
                rows = [
                    r
                    for r in src.values()
                    if r.get("user_id", self.state.default_user_id) == val
                    and r.get("room_id") is None
                    and r["expires_at"] > now
                ]
                limit = 10 if is_merged else None
            rows.sort(key=lambda r: r.get("created_at", now), reverse=is_merged)
            if limit:
                rows = rows[:limit]
            out = [
                (
                    r["id"],
                    r["filename"],
                    r["file_size"],
                    r["page_count"],
                    r.get("created_at", now),
                    max(0, int((r["expires_at"] - now).total_seconds())),
                )
                for r in rows
            ]
            return FakeResult(out)

        if norm.startswith("SELECT user_id::text, room_id::text, s3_key, filename FROM uploaded_files WHERE id=%s"):
            fid = params[0]
            row = self.state.uploaded.get(fid)
            if row and ("expires_at > NOW()" not in norm or row["expires_at"] > now):
                return FakeResult(
                    [
                        (
                            row.get("user_id", self.state.default_user_id),
                            row.get("room_id"),
                            row["s3_key"],
                            row["filename"],
                        )
                    ]
                )
            return FakeResult([])

        if norm.startswith("DELETE FROM uploaded_files WHERE id=%s RETURNING s3_key"):
            fid = params[0]
            row = self.state.uploaded.pop(fid, None)
            if row:
                return FakeResult([(row["s3_key"],)], rowcount=1)
            return FakeResult([])

        if norm.startswith("DELETE FROM uploaded_files WHERE user_id=%s AND room_id IS NULL RETURNING s3_key"):
            uid = params[0]
            keys = [
                (k, self.state.uploaded.pop(k)["s3_key"])
                for k, v in list(self.state.uploaded.items())
                if v["user_id"] == uid and v.get("room_id") is None
            ]
            return FakeResult([(sk,) for _, sk in keys], rowcount=len(keys))

        if norm.startswith("DELETE FROM uploaded_files WHERE user_id=%s RETURNING s3_key"):
            uid = params[0]
            keys = [
                (k, self.state.uploaded.pop(k)["s3_key"])
                for k, v in list(self.state.uploaded.items())
                if v["user_id"] == uid
            ]
            return FakeResult([(sk,) for _, sk in keys], rowcount=len(keys))

        if norm.startswith("DELETE FROM merged_files WHERE user_id=%s AND room_id IS NULL RETURNING s3_key"):
            uid = params[0]
            keys = [
                (k, self.state.merged.pop(k)["s3_key"])
                for k, v in list(self.state.merged.items())
                if v["user_id"] == uid and v.get("room_id") is None
            ]
            return FakeResult([(sk,) for _, sk in keys], rowcount=len(keys))

        if norm.startswith("DELETE FROM merged_files WHERE user_id=%s RETURNING s3_key"):
            uid = params[0]
            keys = [
                (k, self.state.merged.pop(k)["s3_key"])
                for k, v in list(self.state.merged.items())
                if v["user_id"] == uid
            ]
            return FakeResult([(sk,) for _, sk in keys], rowcount=len(keys))

        if norm.startswith("DELETE FROM room_members WHERE user_id=%s"):
            uid = params[0]
            for members in self.state.room_members.values():
                members.discard(uid)
            return FakeResult([])

        if norm.startswith("DELETE FROM users WHERE id=%s"):
            uid = params[0]
            self.state.users.pop(uid, None)
            return FakeResult([], rowcount=1)

        if norm.startswith("SELECT id::text FROM users WHERE email=%s"):
            email = params[0]
            uid = next((k for k, v in self.state.users.items() if v["email"] == email), None)
            return FakeResult([(uid,)] if uid else [])

        if norm.startswith("UPDATE users SET password_hash=%s WHERE id=%s"):
            pw_hash, uid = params
            if uid in self.state.users:
                self.state.users[uid]["password_hash"] = pw_hash
            return FakeResult([], rowcount=1)

        if norm.startswith("SELECT 1 FROM uploaded_files WHERE s3_key=%s LIMIT 1"):
            sk = params[0]
            if any(r["s3_key"] == sk for r in self.state.uploaded.values()):
                return FakeResult([(1,)])
            return FakeResult([])

        if norm.startswith("SELECT DISTINCT s3_key FROM uploaded_files WHERE s3_key = ANY"):
            wanted = set(params[0])
            keys = sorted(
                {r["s3_key"] for r in self.state.uploaded.values() if r["s3_key"] in wanted and r["expires_at"] >= now}
            )
            return FakeResult([(k,) for k in keys])

        if norm.startswith("SELECT id, page_count, GREATEST("):
            if "WHERE room_id=%s" in norm:
                rid, sh = params
                for row in self.state.merged.values():
                    if row.get("room_id") == rid and row["source_hash"] == sh and row["expires_at"] > now:
                        rem = max(0, int((row["expires_at"] - now).total_seconds()))
                        return FakeResult([(row["id"], row["page_count"], rem)])
                return FakeResult([])
            uid, sh = params
            for row in self.state.merged.values():
                if (
                    row.get("user_id", self.state.default_user_id) == uid
                    and row.get("room_id") is None
                    and row["source_hash"] == sh
                    and row["expires_at"] > now
                ):
                    remaining = max(0, int((row["expires_at"] - now).total_seconds()))
                    return FakeResult([(row["id"], row["page_count"], remaining)])
            return FakeResult([])

        if norm.startswith("SELECT id::text, file_size, page_count, s3_key FROM uploaded_files WHERE room_id=%s"):
            rid, wanted_list = params
            wanted = set(wanted_list)
            rows = [
                (r["id"], r["file_size"], r["page_count"], r["s3_key"])
                for r in self.state.uploaded.values()
                if r.get("room_id") == rid and r["id"] in wanted and r["expires_at"] > now
            ]
            return FakeResult(rows)

        if norm.startswith("SELECT id::text, file_size, page_count, s3_key FROM uploaded_files WHERE user_id=%s"):
            uid, wanted_list = params
            wanted = set(wanted_list)
            rows = [
                (r["id"], r["file_size"], r["page_count"], r["s3_key"])
                for r in self.state.uploaded.values()
                if r.get("user_id", self.state.default_user_id) == uid
                and r.get("room_id") is None
                and r["id"] in wanted
                and r["expires_at"] > now
            ]
            return FakeResult(rows)

        if norm.startswith("DELETE FROM merged_files WHERE id=%s RETURNING s3_key"):
            mid = params[0]
            row = self.state.merged.pop(mid, None)
            if row:
                return FakeResult([(row["s3_key"],)], rowcount=1)
            return FakeResult([])

        if norm.startswith("DELETE FROM merged_files WHERE room_id=%s AND source_hash=%s AND expires_at <= NOW()"):
            rid, sh = params
            for mid, row in list(self.state.merged.items()):
                if row.get("room_id") == rid and row["source_hash"] == sh and row["expires_at"] <= now:
                    del self.state.merged[mid]
                    return FakeResult([(row["s3_key"],)], rowcount=1)
            return FakeResult([])

        if norm.startswith("DELETE FROM merged_files WHERE user_id=%s AND room_id IS NULL"):
            uid, sh = params
            for mid, row in list(self.state.merged.items()):
                if (
                    row.get("user_id", self.state.default_user_id) == uid
                    and row.get("room_id") is None
                    and row["source_hash"] == sh
                    and row["expires_at"] <= now
                ):
                    del self.state.merged[mid]
                    return FakeResult([(row["s3_key"],)], rowcount=1)
            return FakeResult([])

        if norm.startswith("INSERT INTO merged_files"):
            if "VALUES (%s, %s, NULL," in norm:
                mid, uid, sh, filename, size, pages, s3_key, ttl = params
                rid = None
            else:
                mid, uid, rid, sh, filename, size, pages, s3_key, ttl = params
            if self.state.force_race_source_hash == sh or any(
                (
                    (
                        r.get("room_id") == rid
                        if rid is not None
                        else r.get("user_id", self.state.default_user_id) == uid
                    )
                    and r["source_hash"] == sh
                )
                for r in self.state.merged.values()
            ):
                return FakeResult([])
            self.state.merged[mid] = {
                "id": mid,
                "user_id": uid,
                "room_id": rid,
                "source_hash": sh,
                "filename": filename,
                "file_size": size,
                "page_count": pages,
                "s3_key": s3_key,
                "created_at": now,
                "expires_at": now + timedelta(seconds=ttl),
            }
            return FakeResult([(mid,)], rowcount=1)

        if norm.startswith("SELECT id, page_count FROM merged_files WHERE room_id=%s AND source_hash=%s"):
            rid, sh = params
            for row in self.state.merged.values():
                if row.get("room_id") == rid and row["source_hash"] == sh:
                    return FakeResult([(row["id"], row["page_count"])])
            return FakeResult([])

        if norm.startswith("SELECT id, page_count FROM merged_files WHERE user_id=%s AND room_id IS NULL"):
            uid, sh = params
            for row in self.state.merged.values():
                if (
                    row.get("user_id", self.state.default_user_id) == uid
                    and row.get("room_id") is None
                    and row["source_hash"] == sh
                ):
                    return FakeResult([(row["id"], row["page_count"])])
            return FakeResult([])

        if norm.startswith(
            "SELECT user_id::text, room_id::text, filename, s3_key FROM merged_files WHERE id=%s AND expires_at > NOW()"
        ):
            mid = params[0]
            row = self.state.merged.get(mid)
            if row and row["expires_at"] > now:
                return FakeResult(
                    [
                        (
                            row.get("user_id", self.state.default_user_id),
                            row.get("room_id"),
                            row["filename"],
                            row["s3_key"],
                        )
                    ]
                )
            return FakeResult([])

        if norm.startswith("SELECT id, s3_key FROM uploaded_files WHERE expires_at < NOW()"):
            rows = [(r["id"], r["s3_key"]) for r in self.state.uploaded.values() if r["expires_at"] < now]
            return FakeResult(rows)

        if norm.startswith("SELECT id, s3_key FROM merged_files WHERE expires_at < NOW()"):
            rows = [(r["id"], r["s3_key"]) for r in self.state.merged.values() if r["expires_at"] < now]
            return FakeResult(rows)

        if norm.startswith("DELETE FROM uploaded_files WHERE id = ANY"):
            ids = set(params[0])
            count = sum(
                1 for k in list(self.state.uploaded) if k in ids and self.state.uploaded.pop(k, None) is not None
            )
            return FakeResult(rowcount=count)

        if norm.startswith("DELETE FROM merged_files WHERE id = ANY"):
            ids = set(params[0])
            count = sum(1 for k in list(self.state.merged) if k in ids and self.state.merged.pop(k, None) is not None)
            return FakeResult(rowcount=count)

        if norm.startswith("DELETE FROM rooms WHERE expires_at < NOW()"):
            expired = [rid for rid, r in self.state.rooms.items() if r["expires_at"] < now]
            for rid in expired:
                del self.state.rooms[rid]
                for key in [k for k in self.state.room_members if k[0] == rid]:
                    del self.state.room_members[key]
            return FakeResult(rowcount=len(expired))

        raise AssertionError(f"Unhandled SQL in FakeConn: {norm}")


def authenticate_test_client(client, fake_redis, fake_db, user_id=None, email="tester@example.com"):
    import json as _json

    uid = user_id or fake_db.default_user_id
    fake_db.users[uid] = {"id": uid, "email": email, "password_hash": "pbkdf2:sha256:stub"}
    token = f"tok-{uid}"
    fake_redis.setex(f"sess:{token}", 3600, _json.dumps({"user_id": uid, "email": email}))
    client.set_cookie(otter_app.SESSION_COOKIE_NAME, token)
    return uid


@pytest.fixture
def env(monkeypatch):
    fake_redis = FakeRedis()
    fake_s3 = FakeS3()
    fake_db = FakeDBState()

    monkeypatch.setattr(otter_app, "AWS_BUCKET", "test-bucket")
    monkeypatch.setattr(otter_app, "AWS_ENDPOINT_URL_S3", "https://s3.example.test")
    monkeypatch.setattr(otter_app, "AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setattr(otter_app, "AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setattr(otter_app, "CRON_SECRET", "cron-secret-123")
    monkeypatch.setattr(otter_app, "_schema_ready", True)
    monkeypatch.setattr(otter_app, "CLEANUP_PROBABILITY", 0.0)
    monkeypatch.setattr(otter_app, "cache", lambda: fake_redis)
    monkeypatch.setattr(otter_app, "s3", lambda: fake_s3)
    monkeypatch.setattr(otter_app, "db", lambda: FakeConn(fake_db))

    client = otter_app.app.test_client()
    authenticate_test_client(client, fake_redis, fake_db)
    return client, fake_redis, fake_s3, fake_db


def test_smoke_routes(env):
    client, *_ = env
    home = client.get("/")
    assert home.status_code == 200
    html = home.get_data(as_text=True)
    assert "otter-merge" in html
    assert "Try for Free" in html
    assert "<style>" in html and "<script>" in html

    room_redir = client.get("/?room=team8899", follow_redirects=False)
    assert room_redir.status_code == 302
    assert room_redir.headers["Location"].endswith("/app?room=TEAM8899")

    app_page = client.get("/app")
    assert app_page.status_code == 200
    app_html = app_page.get_data(as_text=True)
    assert "otter-merge" in app_html
    assert "<style>" in app_html and "<script>" in app_html

    health = client.get("/healthz")
    assert health.status_code == 200
    assert health.get_json() == {"ok": True}

    logo = client.get("/static/logo/logo.png")
    assert logo.status_code == 200
    logo.close()


def test_upload_validation_and_success(env):
    client, _, fake_s3, fake_db = env

    assert client.post("/api/upload").status_code == 400
    assert (
        client.post(
            "/api/upload",
            data={"file": (io.BytesIO(b"not-a-pdf"), "bad.txt", "text/plain")},
            content_type="multipart/form-data",
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/upload",
            data={"file": (io.BytesIO(b"not-a-pdf"), "bad.pdf", "application/pdf")},
            content_type="multipart/form-data",
        ).status_code
        == 400
    )

    pdf = make_pdf_bytes(num_pages=2)
    res = client.post(
        "/api/upload",
        data={"file": (io.BytesIO(pdf), "../weird/doc.pdf", "application/pdf")},
        content_type="multipart/form-data",
    )
    assert res.status_code == 201
    body = res.get_json()
    assert body["pages"] == 2
    assert body["filename"] == "doc.pdf"
    fid = body["file_id"]
    uid = fake_db.default_user_id
    assert ("test-bucket", f"uploads/{uid}/{fid}.pdf") in fake_s3.objects
    assert fid in fake_db.uploaded


def test_merge_and_download_flow(env):
    client, fake_redis, fake_s3, fake_db = env
    pdf1 = make_pdf_bytes(num_pages=1, text_hint="first")
    pdf2 = make_pdf_bytes(num_pages=3, text_hint="second")

    id1 = client.post("/api/upload", data={"file": (io.BytesIO(pdf1), "a.pdf")}).get_json()["file_id"]
    id2 = client.post("/api/upload", data={"file": (io.BytesIO(pdf2), "b.pdf")}).get_json()["file_id"]

    # Bad merge inputs
    assert client.post("/api/merge", json={"file_ids": [id1]}).status_code == 400
    assert client.post("/api/merge", json={"file_ids": ["not-a-uuid", id2]}).status_code == 400
    assert client.post("/api/merge", json={"file_ids": [id1, str(uuid.uuid4())]}).status_code == 404

    # Merge miss -> creates merged PDF in S3 + DB + Redis
    m1 = client.post("/api/merge", json={"file_ids": [id1, id2]})
    assert m1.status_code == 200
    j1 = m1.get_json()
    assert j1["cached"] is False
    assert j1["pages"] == 4

    # Merge hit -> served from Layerbase Redis cache
    m2 = client.post("/api/merge", json={"file_ids": [id1, id2]})
    assert m2.status_code == 200
    j2 = m2.get_json()
    assert j2["cached"] is True
    assert j2["download_token"] == j1["download_token"]

    # Download redirects to presigned S3 URL
    dl = client.get(j2["download_url"], follow_redirects=False)
    assert dl.status_code == 302
    assert dl.headers["Cache-Control"] == "no-store"
    assert "https://s3.example.test/test-bucket/merged/" in dl.headers["Location"]
    assert fake_s3.presigned_calls[-1]["ResponseContentDisposition"].startswith("attachment;")

    # Inline preview redirects to presigned S3 URL with inline disposition
    pv = client.get(f"{j2['download_url']}?inline=1", follow_redirects=False)
    assert pv.status_code == 302
    assert pv.headers["Cache-Control"] == "no-store"
    assert fake_s3.presigned_calls[-1]["ResponseContentDisposition"].startswith("inline;")

    # Verify merged PDF pages in FakeS3 match combined pages
    merged_id = fake_redis.get(f"dl:{j2['download_token']}")
    uid = fake_db.default_user_id
    merged_bytes = fake_s3.objects[("test-bucket", f"merged/{uid}/{merged_id}.pdf")]
    assert len(PdfReader(io.BytesIO(merged_bytes)).pages) == 4

    # Expired token returns 410
    assert client.get("/api/download/missing-token").status_code == 410


def test_merge_size_limit(env):
    client, _, _, fake_db = env
    id1 = str(uuid.uuid4())
    id2 = str(uuid.uuid4())
    now = datetime.now(timezone.utc) + timedelta(minutes=30)
    fake_db.uploaded[id1] = {
        "id": id1,
        "filename": "1.pdf",
        "file_size": 15 * 1024 * 1024,
        "page_count": 1,
        "s3_key": "uploads/1.pdf",
        "expires_at": now,
    }
    fake_db.uploaded[id2] = {
        "id": id2,
        "filename": "2.pdf",
        "file_size": 15 * 1024 * 1024,
        "page_count": 1,
        "s3_key": "uploads/2.pdf",
        "expires_at": now,
    }

    res = client.post("/api/merge", json={"file_ids": [id1, id2]})
    assert res.status_code == 413


def test_cron_cleanup_auth_and_s3_deletion(env):
    client, _, fake_s3, fake_db = env

    assert client.get("/api/cron/cleanup").status_code == 401
    assert client.get("/api/cron/cleanup", headers={"Authorization": "Bearer wrong"}).status_code == 401

    past = datetime.now(timezone.utc) - timedelta(minutes=5)
    uid = str(uuid.uuid4())
    mid = str(uuid.uuid4())
    fake_db.uploaded[uid] = {
        "id": uid,
        "filename": "old.pdf",
        "file_size": 100,
        "page_count": 1,
        "s3_key": f"uploads/{uid}.pdf",
        "expires_at": past,
    }
    fake_db.merged[mid] = {
        "id": mid,
        "source_hash": "abc",
        "filename": "m.pdf",
        "file_size": 100,
        "page_count": 2,
        "s3_key": f"merged/{mid}.pdf",
        "expires_at": past,
    }
    fake_s3.objects[("test-bucket", f"uploads/{uid}.pdf")] = b"%PDF-1.4"
    fake_s3.objects[("test-bucket", f"merged/{mid}.pdf")] = b"%PDF-1.4"

    res = client.get("/api/cron/cleanup", headers={"Authorization": "Bearer cron-secret-123"})
    assert res.status_code == 200
    assert res.get_json() == {
        "uploaded_files_deleted": 1,
        "merged_files_deleted": 1,
        "bucket_orphans_deleted": 0,
    }
    assert ("test-bucket", f"uploads/{uid}.pdf") not in fake_s3.objects
    assert ("test-bucket", f"merged/{mid}.pdf") not in fake_s3.objects

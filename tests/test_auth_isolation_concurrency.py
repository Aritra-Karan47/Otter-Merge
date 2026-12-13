import io
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from pypdf import PdfReader, PdfWriter

import app as otter_app
from tests.test_app import FakeConn, FakeDBState, FakeRedis, FakeS3


def make_width_pdf(widths):
    writer = PdfWriter()
    for w in widths:
        writer.add_blank_page(width=w, height=200)
    buf = io.BytesIO()
    writer.write(buf)
    writer.close()
    return buf.getvalue()


class LockedFakeRedis:
    """Thread-safe wrapper around FakeRedis for concurrent multi-user tests."""

    def __init__(self):
        self._lock = threading.RLock()
        self._inner = FakeRedis()

    @property
    def data(self):
        return self._inner.data

    def ping(self):
        with self._lock:
            return self._inner.ping()

    def get(self, key):
        with self._lock:
            return self._inner.get(key)

    def setex(self, key, ttl, value):
        with self._lock:
            return self._inner.setex(key, ttl, value)

    def exists(self, key):
        with self._lock:
            return self._inner.exists(key)

    def delete(self, *keys):
        with self._lock:
            return self._inner.delete(*keys)

    def pipeline(self):
        lock = self._lock
        inner_pipe = self._inner.pipeline()

        class LockedPipe:
            def incr(self, key):
                inner_pipe.incr(key)

            def expire(self, key, ttl):
                inner_pipe.expire(key, ttl)

            def execute(self):
                with lock:
                    return inner_pipe.execute()

        return LockedPipe()


class LockedFakeS3:
    """Thread-safe wrapper around FakeS3 for concurrent multi-user tests."""

    def __init__(self):
        self._lock = threading.RLock()
        self._inner = FakeS3()

    @property
    def objects(self):
        return self._inner.objects

    @property
    def presigned_calls(self):
        return self._inner.presigned_calls

    def put_object(self, **kwargs):
        with self._lock:
            return self._inner.put_object(**kwargs)

    def get_object(self, **kwargs):
        with self._lock:
            return self._inner.get_object(**kwargs)

    def delete_objects(self, **kwargs):
        with self._lock:
            return self._inner.delete_objects(**kwargs)

    def list_objects_v2(self, **kwargs):
        with self._lock:
            return self._inner.list_objects_v2(**kwargs)

    def generate_presigned_url(self, op, Params, ExpiresIn):
        with self._lock:
            return self._inner.generate_presigned_url(op, Params, ExpiresIn)

    def head_bucket(self, **kwargs):
        with self._lock:
            return self._inner.head_bucket(**kwargs)


class LockedFakeConn:
    """Thread-safe FakeConn sharing one lock across concurrent DB checkouts."""

    def __init__(self, state, lock):
        self._lock = lock
        self._conn = FakeConn(state)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return self._conn.__exit__(*args)

    def execute(self, sql, params=None):
        with self._lock:
            return self._conn.execute(sql, params)


@pytest.fixture
def env(monkeypatch):
    fake_redis = LockedFakeRedis()
    fake_s3 = LockedFakeS3()
    fake_db = FakeDBState()
    db_lock = threading.RLock()

    monkeypatch.setattr(otter_app, "AWS_BUCKET", "test-bucket")
    monkeypatch.setattr(otter_app, "AWS_ENDPOINT_URL_S3", "https://s3.example.test")
    monkeypatch.setattr(otter_app, "AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setattr(otter_app, "AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setattr(otter_app, "CRON_SECRET", "cron-secret-123")
    monkeypatch.setattr(otter_app, "_schema_ready", True)
    monkeypatch.setattr(otter_app, "CLEANUP_PROBABILITY", 0.0)
    monkeypatch.setattr(otter_app, "cache", lambda: fake_redis)
    monkeypatch.setattr(otter_app, "s3", lambda: fake_s3)
    monkeypatch.setattr(otter_app, "db", lambda: LockedFakeConn(fake_db, db_lock))

    return fake_redis, fake_s3, fake_db


def test_auth_register_login_logout_invalid_duplicate_and_bruteforce_429(env, monkeypatch):
    fake_redis, _, _ = env
    monkeypatch.setattr(otter_app.time, "time", lambda: 1_700_000_010.0)
    client = otter_app.app.test_client()

    # Register succeeds (201) and sets HttpOnly session cookie
    reg = client.post(
        "/api/auth/register",
        json={"email": "  Alice@Example.com ", "password": "correct-password-1"},
    )
    assert reg.status_code == 201
    user = reg.get_json()["user"]
    assert user["email"] == "alice@example.com"
    assert client.get("/api/auth/me").status_code == 200

    # Duplicate email returns 409 regardless of casing
    dup = client.post(
        "/api/auth/register",
        json={"email": "ALICE@example.com", "password": "another-password-1"},
    )
    assert dup.status_code == 409

    # Logout deletes Redis session and blocks reuse of old cookie
    old_cookie = client.get_cookie(otter_app.SESSION_COOKIE_NAME)
    assert old_cookie is not None
    old_token = old_cookie.value
    assert fake_redis.get(f"sess:{old_token}") is not None

    out = client.post("/api/auth/logout")
    assert out.status_code == 200
    assert fake_redis.get(f"sess:{old_token}") is None
    assert client.get("/api/auth/me").status_code == 401

    stale_client = otter_app.app.test_client()
    stale_client.set_cookie(otter_app.SESSION_COOKIE_NAME, old_token)
    assert stale_client.get("/api/auth/me").status_code == 401

    # Invalid credentials (wrong password and unknown user) return 401
    bad_pw = client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "wrong-password"},
        headers={"X-Forwarded-For": "198.51.100.10"},
    )
    assert bad_pw.status_code == 401
    assert client.get("/api/auth/me").status_code == 401

    unknown = client.post(
        "/api/auth/login",
        json={"email": "nobody@example.com", "password": "wrong-password"},
        headers={"X-Forwarded-For": "198.51.100.10"},
    )
    assert unknown.status_code == 401

    # Valid login succeeds (200)
    ok_login = client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "correct-password-1"},
        headers={"X-Forwarded-For": "198.51.100.10"},
    )
    assert ok_login.status_code == 200
    assert ok_login.get_json()["user"]["id"] == user["id"]
    assert client.get("/api/auth/me").status_code == 200

    # Login brute-force rate limiting (429) per IP
    attacker = otter_app.app.test_client()
    auth_limit, _ = otter_app.RATE_LIMITS["auth"]
    for _ in range(auth_limit):
        attempt = attacker.post(
            "/api/auth/login",
            json={"email": "alice@example.com", "password": "guess-password"},
            headers={"X-Forwarded-For": "203.0.113.77"},
        )
        assert attempt.status_code == 401

    throttled = attacker.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "correct-password-1"},
        headers={"X-Forwarded-For": "203.0.113.77"},
    )
    assert throttled.status_code == 429
    assert int(throttled.headers["Retry-After"]) >= 1

    # Another IP is unaffected by the attacker's rate limit
    other_ip = otter_app.app.test_client()
    other_ok = other_ip.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "correct-password-1"},
        headers={"X-Forwarded-For": "203.0.113.88"},
    )
    assert other_ok.status_code == 200


def test_cross_user_isolation_merge_download_content_and_delete(env):
    _, fake_s3, fake_db = env
    client_a = otter_app.app.test_client()
    client_b = otter_app.app.test_client()

    reg_a = client_a.post("/api/auth/register", json={"email": "usera@example.com", "password": "password123"})
    reg_b = client_b.post("/api/auth/register", json={"email": "userb@example.com", "password": "password123"})
    assert reg_a.status_code == 201 and reg_b.status_code == 201
    uid_a = reg_a.get_json()["user"]["id"]
    uid_b = reg_b.get_json()["user"]["id"]
    assert uid_a != uid_b

    pdf_a1 = make_width_pdf([110])
    pdf_a2 = make_width_pdf([120, 130])
    pdf_b1 = make_width_pdf([210])

    id_a1 = client_a.post("/api/upload", data={"file": (io.BytesIO(pdf_a1), "a1.pdf")}).get_json()["file_id"]
    id_a2 = client_a.post("/api/upload", data={"file": (io.BytesIO(pdf_a2), "a2.pdf")}).get_json()["file_id"]
    id_b1 = client_b.post("/api/upload", data={"file": (io.BytesIO(pdf_b1), "b1.pdf")}).get_json()["file_id"]

    merge_a = client_a.post("/api/merge", json={"file_ids": [id_a1, id_a2]})
    assert merge_a.status_code == 200
    tok_a = merge_a.get_json()["download_token"]
    dl_a = merge_a.get_json()["download_url"]

    # User B cannot merge User A's file_id (alone, structured, or mixed with B's own file)
    assert client_b.post("/api/merge", json={"file_ids": [id_a1, id_a2]}).status_code == 404
    assert client_b.post("/api/merge", json={"file_ids": [id_b1, id_a1]}).status_code == 404
    assert client_b.post("/api/merge", json={"files": [{"file_id": id_a1, "pages": [1]}]}).status_code == 404

    # User B cannot download or preview User A's download_token
    assert client_b.get(f"/api/download/{tok_a}", follow_redirects=False).status_code == 404
    assert client_b.get(f"{dl_a}?inline=1", follow_redirects=False).status_code == 404

    # User B cannot read or delete User A's uploaded file, nor see it in /api/files
    assert client_b.get(f"/api/upload/{id_a1}/content").status_code == 404
    assert client_b.delete(f"/api/upload/{id_a1}").status_code == 404
    assert id_a1 in fake_db.uploaded
    assert ("test-bucket", f"uploads/{uid_a}/{id_a1}.pdf") in fake_s3.objects

    files_b = client_b.get("/api/files").get_json()
    assert [u["file_id"] for u in files_b["uploads"]] == [id_b1]
    assert files_b["merged"] == []

    # User A retains full access to their own upload and download token
    assert client_a.get(f"/api/upload/{id_a1}/content").status_code == 200
    assert client_a.get(dl_a, follow_redirects=False).status_code == 302


def test_concurrent_multi_user_uploads_and_merges_succeed_independently(env):
    fake_redis, fake_s3, _ = env

    # Seed two independent authenticated users
    reg_a = otter_app.app.test_client().post(
        "/api/auth/register", json={"email": "conc-a@example.com", "password": "password123"}
    )
    reg_b = otter_app.app.test_client().post(
        "/api/auth/register", json={"email": "conc-b@example.com", "password": "password123"}
    )
    assert reg_a.status_code == 201 and reg_b.status_code == 201
    uid_a = reg_a.get_json()["user"]["id"]
    uid_b = reg_b.get_json()["user"]["id"]
    tok_sess_a = reg_a.headers.get("Set-Cookie").split("=", 1)[1].split(";", 1)[0]
    tok_sess_b = reg_b.headers.get("Set-Cookie").split("=", 1)[1].split(";", 1)[0]

    shared_pdf = make_width_pdf([180])
    specs = [
        ("A", tok_sess_a, "a1.pdf", make_width_pdf([101, 102])),
        ("A", tok_sess_a, "a2.pdf", make_width_pdf([103])),
        ("A", tok_sess_a, "shared.pdf", shared_pdf),
        ("B", tok_sess_b, "b1.pdf", make_width_pdf([301])),
        ("B", tok_sess_b, "b2.pdf", make_width_pdf([302, 303, 304])),
        ("B", tok_sess_b, "shared.pdf", shared_pdf),
    ]
    upload_barrier = threading.Barrier(len(specs))

    def do_upload(spec):
        who, sess_tok, fname, payload = spec
        c = otter_app.app.test_client()
        c.set_cookie(otter_app.SESSION_COOKIE_NAME, sess_tok)
        upload_barrier.wait(timeout=5)
        res = c.post(
            "/api/upload",
            data={"file": (io.BytesIO(payload), fname, "application/pdf")},
            content_type="multipart/form-data",
        )
        return who, fname, res.status_code, res.get_json()

    with ThreadPoolExecutor(max_workers=len(specs)) as pool:
        upload_results = list(pool.map(do_upload, specs))

    ids_by_user = {"A": {}, "B": {}}
    for who, fname, status, body in upload_results:
        assert status == 201
        ids_by_user[who][fname] = body["file_id"]

    # Identical PDF bytes uploaded by A and B do not share S3 keys across users
    key_a_shared = ("test-bucket", f"uploads/{uid_a}/{ids_by_user['A']['shared.pdf']}.pdf")
    key_b_shared = ("test-bucket", f"uploads/{uid_b}/{ids_by_user['B']['shared.pdf']}.pdf")
    assert key_a_shared in fake_s3.objects and key_b_shared in fake_s3.objects

    # Deleting A's shared copy leaves B's S3 object intact
    del_client_a = otter_app.app.test_client()
    del_client_a.set_cookie(otter_app.SESSION_COOKIE_NAME, tok_sess_a)
    assert del_client_a.delete(f"/api/upload/{ids_by_user['A']['shared.pdf']}").status_code == 200
    assert key_a_shared not in fake_s3.objects
    assert key_b_shared in fake_s3.objects

    # Concurrent merges from User A and User B succeed independently with isolated outputs
    merge_specs = [
        ("A", tok_sess_a, [ids_by_user["A"]["a1.pdf"], ids_by_user["A"]["a2.pdf"]], "a-out.pdf"),
        ("B", tok_sess_b, [ids_by_user["B"]["b1.pdf"], ids_by_user["B"]["b2.pdf"]], "b-out.pdf"),
    ]
    merge_barrier = threading.Barrier(len(merge_specs))

    def do_merge(mspec):
        who, sess_tok, fids, out_name = mspec
        c = otter_app.app.test_client()
        c.set_cookie(otter_app.SESSION_COOKIE_NAME, sess_tok)
        merge_barrier.wait(timeout=5)
        res = c.post("/api/merge", json={"file_ids": fids, "filename": out_name})
        return who, res.status_code, res.get_json()

    with ThreadPoolExecutor(max_workers=2) as pool:
        merge_results = dict((who, (status, body)) for who, status, body in pool.map(do_merge, merge_specs))

    assert merge_results["A"][0] == 200 and merge_results["B"][0] == 200
    body_a = merge_results["A"][1]
    body_b = merge_results["B"][1]
    assert body_a["download_token"] != body_b["download_token"]
    assert body_a["pages"] == 3
    assert body_b["pages"] == 4

    mid_a = fake_redis.get(f"dl:{body_a['download_token']}")
    mid_b = fake_redis.get(f"dl:{body_b['download_token']}")
    pdf_out_a = PdfReader(io.BytesIO(fake_s3.objects[("test-bucket", f"merged/{uid_a}/{mid_a}.pdf")]))
    pdf_out_b = PdfReader(io.BytesIO(fake_s3.objects[("test-bucket", f"merged/{uid_b}/{mid_b}.pdf")]))
    assert [float(p.mediabox.width) for p in pdf_out_a.pages] == [101, 102, 103]
    assert [float(p.mediabox.width) for p in pdf_out_b.pages] == [301, 302, 303, 304]

    # Cross-download check after concurrent merges
    check_a = otter_app.app.test_client()
    check_a.set_cookie(otter_app.SESSION_COOKIE_NAME, tok_sess_a)
    check_b = otter_app.app.test_client()
    check_b.set_cookie(otter_app.SESSION_COOKIE_NAME, tok_sess_b)

    assert check_a.get(body_a["download_url"], follow_redirects=False).status_code == 302
    assert check_b.get(body_b["download_url"], follow_redirects=False).status_code == 302
    assert check_a.get(body_b["download_url"], follow_redirects=False).status_code == 404
    assert check_b.get(body_a["download_url"], follow_redirects=False).status_code == 404

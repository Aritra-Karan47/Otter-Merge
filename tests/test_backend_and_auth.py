import io
import uuid

import psycopg
import pytest

import app as otter_app
from tests.test_app import FakeConn, FakeDBState, FakeRedis, FakeS3, authenticate_test_client, make_pdf_bytes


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
    return client, fake_redis, fake_s3, fake_db


def test_issue13_ensure_schema_does_not_stick_true_on_failure(env, monkeypatch):
    fake_db = env[3]
    monkeypatch.setattr(otter_app, "_schema_ready", False)
    calls = {"n": 0}

    class FlakyConn(FakeConn):
        def execute(self, sql, params=None):
            calls["n"] += 1
            if calls["n"] == 1:
                raise psycopg.OperationalError("connection refused")
            return FakeConn(fake_db).execute("SELECT 1")

    monkeypatch.setattr(otter_app, "db", lambda: FlakyConn(fake_db))
    with pytest.raises(otter_app.ApiError) as exc:
        otter_app.ensure_schema()
    assert exc.value.status == 503
    assert otter_app._schema_ready is False

    # Next call succeeds and marks schema ready
    otter_app.ensure_schema()
    assert otter_app._schema_ready is True


def test_issue14_client_ip_hardened_against_xff_spoofing(monkeypatch):
    monkeypatch.setattr(otter_app, "TRUSTED_PROXY_HOPS", 1)
    with otter_app.app.test_request_context("/", headers={"X-Forwarded-For": "1.2.3.4, 203.0.113.9"}):
        assert otter_app.client_ip() == "203.0.113.9"

    with otter_app.app.test_request_context(
        "/",
        headers={"X-Vercel-Forwarded-For": "198.51.100.4", "X-Forwarded-For": "1.2.3.4, 203.0.113.9"},
    ):
        assert otter_app.client_ip() == "198.51.100.4"

    with otter_app.app.test_request_context(
        "/",
        headers={"X-Real-IP": "198.51.100.8", "X-Forwarded-For": "1.2.3.4"},
    ):
        assert otter_app.client_ip() == "198.51.100.8"


def test_issue15_security_headers_and_inline_preview_framing(env):
    client, fake_redis, _, fake_db = env
    home = client.get("/")
    assert home.status_code == 200
    assert home.headers["X-Content-Type-Options"] == "nosniff"
    assert home.headers["X-Frame-Options"] == "DENY"
    assert home.headers["Referrer-Policy"] == "no-referrer"
    assert "cdnjs.cloudflare.com" in home.headers["Content-Security-Policy"]
    assert "frame-ancestors 'none'" in home.headers["Content-Security-Policy"]

    uid = authenticate_test_client(client, fake_redis, fake_db)
    pdf_a = make_pdf_bytes(1, "sec-a")
    pdf_b = make_pdf_bytes(1, "sec-b")
    id1 = client.post("/api/upload", data={"file": (io.BytesIO(pdf_a), "a.pdf")}).get_json()["file_id"]
    id2 = client.post("/api/upload", data={"file": (io.BytesIO(pdf_b), "b.pdf")}).get_json()["file_id"]
    dl_url = client.post("/api/merge", json={"file_ids": [id1, id2]}).get_json()["download_url"]
    assert uid in fake_db.merged[fake_redis.get(f"dl:{dl_url.rsplit('/', 1)[-1]}")]["s3_key"]

    attach_res = client.get(dl_url, follow_redirects=False)
    assert attach_res.headers["X-Frame-Options"] == "DENY"

    inline_res = client.get(f"{dl_url}?inline=1", follow_redirects=False)
    assert inline_res.headers["X-Frame-Options"] == "SAMEORIGIN"
    assert "frame-ancestors 'self'" in inline_res.headers["Content-Security-Policy"]


def test_issue16_and_17_dedupe_and_delete_upload(env, monkeypatch):
    client, fake_redis, fake_s3, fake_db = env
    uid = authenticate_test_client(client, fake_redis, fake_db)

    puts = []
    orig_put = fake_s3.put_object

    def spy_put(**kwargs):
        puts.append(kwargs["Key"])
        return orig_put(**kwargs)

    monkeypatch.setattr(fake_s3, "put_object", spy_put)
    pdf = make_pdf_bytes(2, "same-content")

    r1 = client.post("/api/upload", data={"file": (io.BytesIO(pdf), "copy1.pdf")})
    r2 = client.post("/api/upload", data={"file": (io.BytesIO(pdf), "copy2.pdf")})
    assert r1.status_code == 201 and r2.status_code == 201
    id1, id2 = r1.get_json()["file_id"], r2.get_json()["file_id"]
    assert len(puts) == 1  # deduplicated S3 upload
    shared_key = f"uploads/{uid}/{id1}.pdf"
    assert ("test-bucket", shared_key) in fake_s3.objects

    # Deleting first upload keeps S3 object intact because copy2 still references it
    assert client.delete("/api/upload/not-a-uuid").status_code == 400
    d1 = client.delete(f"/api/upload/{id1}")
    assert d1.status_code == 200
    assert d1.get_json() == {"deleted": True, "file_id": id1}
    assert ("test-bucket", shared_key) in fake_s3.objects

    # Deleting final reference sweeps S3 object immediately
    d2 = client.delete(f"/api/upload/{id2}")
    assert d2.status_code == 200
    assert ("test-bucket", shared_key) not in fake_s3.objects
    assert client.delete(f"/api/upload/{id2}").status_code == 404


def test_issue18_custom_output_filename_in_merge(env):
    client, fake_redis, fake_s3, fake_db = env
    authenticate_test_client(client, fake_redis, fake_db)
    id1 = client.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1, "f1")), "a.pdf")}).get_json()[
        "file_id"
    ]
    id2 = client.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1, "f2")), "b.pdf")}).get_json()[
        "file_id"
    ]

    assert client.post("/api/merge", json={"file_ids": [id1, id2], "filename": 123}).status_code == 400

    res = client.post("/api/merge", json={"file_ids": [id1, id2], "filename": "../quarterly-report"})
    assert res.status_code == 200
    tok = res.get_json()["download_token"]
    mid = fake_redis.get(f"dl:{tok}")
    assert fake_db.merged[mid]["filename"] == "quarterly-report.pdf"

    dl = client.get(f"/api/download/{tok}", follow_redirects=False)
    assert dl.status_code == 302
    assert fake_s3.presigned_calls[-1]["ResponseContentDisposition"] == 'attachment; filename="quarterly-report.pdf"'


def test_issues_61_to_65_auth_isolation_files_and_quotas(env, monkeypatch):
    client, fake_redis, fake_s3, fake_db = env

    # Unauthenticated calls return 401 (#62)
    assert client.get("/api/auth/me").status_code == 401
    assert client.get("/api/files").status_code == 401
    assert client.post("/api/upload").status_code == 401
    assert client.post("/api/merge", json={"file_ids": []}).status_code == 401
    assert client.get("/api/download/anytok").status_code == 401
    assert client.delete(f"/api/upload/{uuid.uuid4()}").status_code == 401

    # Validation & registration (#61)
    assert client.post("/api/auth/register", json={"email": "bad", "password": "password123"}).status_code == 400
    assert client.post("/api/auth/register", json={"email": "a@example.com", "password": "short"}).status_code == 400

    reg_a = client.post("/api/auth/register", json={"email": "Alice@example.com", "password": "password123"})
    assert reg_a.status_code == 201
    user_a = reg_a.get_json()["user"]
    assert user_a["email"] == "alice@example.com"
    assert (
        client.post("/api/auth/register", json={"email": "alice@example.com", "password": "password123"}).status_code
        == 409
    )

    me = client.get("/api/auth/me")
    assert me.status_code == 200 and me.get_json()["user"]["id"] == user_a["id"]

    # User A uploads and merges
    id_a1 = client.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1, "a1")), "a1.pdf")}).get_json()[
        "file_id"
    ]
    id_a2 = client.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1, "a2")), "a2.pdf")}).get_json()[
        "file_id"
    ]
    files_a = client.get("/api/files").get_json()
    assert len(files_a["uploads"]) == 2
    assert files_a["uploads"][0]["expires_in"] > 0

    merge_a = client.post("/api/merge", json={"file_ids": [id_a1, id_a2]})
    assert merge_a.status_code == 200
    dl_a = merge_a.get_json()["download_url"]
    assert f"merge:{user_a['id']}:" in "".join(fake_redis.data.keys())
    assert len(client.get("/api/files").get_json()["merged"]) == 1

    # Logout clears session (#61)
    assert client.post("/api/auth/logout").status_code == 200
    assert client.get("/api/auth/me").status_code == 401

    # Invalid login returns 401; valid login returns 200
    assert (
        client.post("/api/auth/login", json={"email": "alice@example.com", "password": "wrongpass"}).status_code == 401
    )
    client_b = otter_app.app.test_client()
    reg_b = client_b.post("/api/auth/register", json={"email": "bob@example.com", "password": "password123"})
    assert reg_b.status_code == 201

    # User B cannot access, delete, merge, or download User A's assets (#62)
    assert client_b.post("/api/merge", json={"files": [{"file_id": id_a1, "pages": [1]}]}).status_code == 404
    assert client_b.delete(f"/api/upload/{id_a1}").status_code == 404
    assert client_b.get(dl_a, follow_redirects=False).status_code == 404

    # Quota caps on /api/upload (#65)
    monkeypatch.setattr(otter_app, "MAX_USER_ACTIVE_FILES", 2)
    id_b1 = client_b.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1, "b1")), "b1.pdf")}).get_json()[
        "file_id"
    ]
    id_b2 = client_b.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1, "b2")), "b2.pdf")}).get_json()[
        "file_id"
    ]
    assert id_b1 != id_b2
    over_files = client_b.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1, "b3")), "b3.pdf")})
    assert over_files.status_code == 429

    monkeypatch.setattr(otter_app, "MAX_USER_ACTIVE_FILES", 50)
    monkeypatch.setattr(otter_app, "MAX_USER_ACTIVE_BYTES", len(make_pdf_bytes(1, "b1")) + 10)
    over_bytes = client_b.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1, "b4")), "b4.pdf")})
    assert over_bytes.status_code == 413

import hashlib
import io
import uuid
from datetime import datetime, timedelta, timezone

import pytest
import redis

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
    authenticate_test_client(client, fake_redis, fake_db)
    return client, fake_redis, fake_s3, fake_db


def test_issue1_merge_graceful_redis_outage_and_download_503(env, monkeypatch):
    client, fake_redis, fake_s3, fake_db = env
    id1 = client.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1)), "a.pdf")}).get_json()["file_id"]
    id2 = client.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1)), "b.pdf")}).get_json()["file_id"]

    class CacheOutageRedis:
        def pipeline(self):
            raise redis.RedisError("redis down")

        def get(self, key):
            if str(key).startswith("sess:"):
                return fake_redis.get(key)
            raise redis.RedisError("redis down")

        def setex(self, _key, _ttl, _val):
            raise redis.RedisError("redis down")

        def exists(self, _key):
            raise redis.RedisError("redis down")

    monkeypatch.setattr(otter_app, "cache", lambda: CacheOutageRedis())

    # Merge still succeeds via Neon Postgres + S3 when Layerbase Redis is down
    merge_res = client.post("/api/merge", json={"file_ids": [id1, id2]})
    assert merge_res.status_code == 200
    body = merge_res.get_json()
    assert body["cached"] is False
    assert body["pages"] == 2
    assert len(fake_db.merged) == 1
    assert any(k[1].startswith("merged/") for k in fake_s3.objects)

    # Download returns structured 503 JSON when Redis cannot be reached
    dl_res = client.get(body["download_url"])
    assert dl_res.status_code == 503
    assert "error" in dl_res.get_json()


def test_issue2_redis_ttl_aligned_with_remaining_merged_db_ttl(env):
    client, fake_redis, fake_s3, fake_db = env
    uid = fake_db.default_user_id
    id1 = client.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1)), "a.pdf")}).get_json()["file_id"]
    id2 = client.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1)), "b.pdf")}).get_json()["file_id"]
    source_hash = hashlib.sha256(f"{id1},{id2}".encode()).hexdigest()

    # 1. Existing merged row with ~300s remaining caps expires_in & Redis TTL to <= 300s
    merged_id = str(uuid.uuid4())
    merged_key = f"merged/{uid}/{merged_id}.pdf"
    fake_db.merged[merged_id] = {
        "id": merged_id,
        "user_id": uid,
        "source_hash": source_hash,
        "filename": "existing.pdf",
        "file_size": 120,
        "page_count": 2,
        "s3_key": merged_key,
        "expires_at": datetime.now(timezone.utc) + timedelta(seconds=300),
    }

    ttl_seen = []
    orig_setex = fake_redis.setex

    def spy_setex(key, ttl, value):
        ttl_seen.append((key, ttl))
        return orig_setex(key, ttl, value)

    fake_redis.setex = spy_setex

    res = client.post("/api/merge", json={"file_ids": [id1, id2]})
    assert res.status_code == 200
    data = res.get_json()
    assert 290 <= data["expires_in"] <= 300
    assert all(290 <= t <= 300 for _, t in ttl_seen)

    # Cached hit also preserves the capped remaining expires_in
    hit = client.post("/api/merge", json={"file_ids": [id1, id2]})
    assert hit.status_code == 200
    assert hit.get_json()["cached"] is True
    assert 285 <= hit.get_json()["expires_in"] <= 300

    # 2. Near-expired row (< MIN_REUSE_TTL_SECONDS) triggers re-merge with fresh 900s TTL
    fake_redis.delete(f"merge:{uid}:{source_hash}", f"dl:{data['download_token']}")
    fake_db.merged[merged_id]["expires_at"] = datetime.now(timezone.utc) + timedelta(seconds=20)
    fake_s3.objects[("test-bucket", merged_key)] = b"%PDF-1.4"

    remerged = client.post("/api/merge", json={"file_ids": [id1, id2]})
    assert remerged.status_code == 200
    remerged_json = remerged.get_json()
    assert remerged_json["expires_in"] == otter_app.CACHE_TTL_SECONDS
    assert merged_id not in fake_db.merged
    assert ("test-bucket", merged_key) not in fake_s3.objects


def test_issue3_cleanup_verifies_s3_delete_errors(env, monkeypatch):
    client, _, fake_s3, fake_db = env
    past = datetime.now(timezone.utc) - timedelta(minutes=10)

    uid_ok = str(uuid.uuid4())
    uid_fail = str(uuid.uuid4())
    mid_missing = str(uuid.uuid4())

    fake_db.uploaded[uid_ok] = {
        "id": uid_ok,
        "filename": "ok.pdf",
        "file_size": 100,
        "page_count": 1,
        "s3_key": f"uploads/{uid_ok}.pdf",
        "expires_at": past,
    }
    fake_db.uploaded[uid_fail] = {
        "id": uid_fail,
        "filename": "fail.pdf",
        "file_size": 100,
        "page_count": 1,
        "s3_key": f"uploads/{uid_fail}.pdf",
        "expires_at": past,
    }
    fake_db.merged[mid_missing] = {
        "id": mid_missing,
        "source_hash": "hash-missing",
        "filename": "gone.pdf",
        "file_size": 100,
        "page_count": 2,
        "s3_key": f"merged/{mid_missing}.pdf",
        "expires_at": past,
    }
    fake_s3.objects[("test-bucket", f"uploads/{uid_ok}.pdf")] = b"%PDF-1.4"
    fake_s3.objects[("test-bucket", f"uploads/{uid_fail}.pdf")] = b"%PDF-1.4"

    def partial_delete_objects(Bucket, Delete):
        deleted = []
        errors = []
        for obj in Delete["Objects"]:
            key = obj["Key"]
            if key == f"uploads/{uid_fail}.pdf":
                errors.append({"Key": key, "Code": "AccessDenied", "Message": "Denied"})
            elif key == f"merged/{mid_missing}.pdf":
                # NoSuchKey should be treated as already deleted
                errors.append({"Key": key, "Code": "NoSuchKey", "Message": "Missing"})
            else:
                fake_s3.objects.pop((Bucket, key), None)
                deleted.append({"Key": key})
        return {"Deleted": deleted, "Errors": errors}

    monkeypatch.setattr(fake_s3, "delete_objects", partial_delete_objects)

    res = client.get("/api/cron/cleanup", headers={"Authorization": "Bearer cron-secret-123"})
    assert res.status_code == 200
    assert res.get_json() == {
        "uploaded_files_deleted": 1,
        "merged_files_deleted": 1,
        "bucket_orphans_deleted": 0,
    }
    assert uid_ok not in fake_db.uploaded
    assert uid_fail in fake_db.uploaded  # kept in DB for retry because S3 deletion failed
    assert mid_missing not in fake_db.merged


def test_issue4_page_count_caps(env, monkeypatch):
    client, _, _, fake_db = env

    # Per-file page cap
    monkeypatch.setattr(otter_app, "MAX_PAGES_PER_FILE", 2)
    too_many = make_pdf_bytes(3)
    res_up = client.post("/api/upload", data={"file": (io.BytesIO(too_many), "many.pdf")})
    assert res_up.status_code == 413
    assert "pages" in res_up.get_json()["error"].lower()

    # Total merge page cap
    monkeypatch.setattr(otter_app, "MAX_PAGES_PER_FILE", 500)
    monkeypatch.setattr(otter_app, "MAX_MERGE_TOTAL_PAGES", 5)
    id1 = str(uuid.uuid4())
    id2 = str(uuid.uuid4())
    future = datetime.now(timezone.utc) + timedelta(minutes=30)
    fake_db.uploaded[id1] = {
        "id": id1,
        "filename": "a.pdf",
        "file_size": 100,
        "page_count": 3,
        "s3_key": f"uploads/{id1}.pdf",
        "expires_at": future,
    }
    fake_db.uploaded[id2] = {
        "id": id2,
        "filename": "b.pdf",
        "file_size": 100,
        "page_count": 3,
        "s3_key": f"uploads/{id2}.pdf",
        "expires_at": future,
    }
    res_merge = client.post("/api/merge", json={"file_ids": [id1, id2]})
    assert res_merge.status_code == 413
    assert "page" in res_merge.get_json()["error"].lower()


def test_issue5_healthz_deep_readiness(env, monkeypatch):
    client, fake_redis, fake_s3, _ = env

    # Fast default /healthz remains unchanged
    fast = client.get("/healthz")
    assert fast.status_code == 200
    assert fast.get_json() == {"ok": True}

    # Deep readiness when all services succeed
    deep_ok = client.get("/healthz?deep=1")
    assert deep_ok.status_code == 200
    assert deep_ok.get_json() == {
        "ok": True,
        "checks": {"postgres": "ok", "redis": "ok", "s3": "ok"},
    }

    # Deep readiness returns 503 with per-service status if any check fails
    def fail_head_bucket(Bucket):
        raise RuntimeError("s3 unreachable")

    monkeypatch.setattr(fake_s3, "head_bucket", fail_head_bucket)
    monkeypatch.setattr(fake_redis, "ping", lambda: False)

    deep_fail = client.get("/healthz?deep=true")
    assert deep_fail.status_code == 503
    assert deep_fail.get_json() == {
        "ok": False,
        "checks": {"postgres": "ok", "redis": "error", "s3": "error"},
    }

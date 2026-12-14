import io
import json
import os
from datetime import datetime, timedelta, timezone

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
    authenticate_test_client(client, fake_redis, fake_db)
    return client, fake_redis, fake_s3, fake_db


def test_issue73_24h_ttl_constants_upload_and_cron_config(env):
    client, _, _, _ = env
    assert otter_app.UPLOAD_TTL_SECONDS == 86400
    assert otter_app.MERGED_TTL_SECONDS == 86400
    assert otter_app.BUCKET_RETENTION_SECONDS == 86400

    res = client.post("/api/upload", data={"file": (io.BytesIO(make_pdf_bytes(1)), "a.pdf")})
    assert res.status_code == 201
    assert res.get_json()["expires_in"] == 86400

    html = client.get("/app").get_data(as_text=True)
    assert "(86400)" in html

    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    with open(os.path.join(root, "vercel.json"), "r", encoding="utf-8") as f:
        vercel_cfg = json.load(f)
    assert any(c.get("path") == "/api/cron/cleanup" for c in vercel_cfg.get("crons", []))


def test_issue73_sweeps_24h_bucket_orphans_with_pagination(env, monkeypatch):
    client, _, fake_s3, _ = env
    now = datetime.now(timezone.utc)
    older_25h = now - timedelta(hours=25)
    newer_23h = now - timedelta(hours=23)

    # Seed untracked (orphaned) S3 objects across uploads/ and merged/ prefixes
    fake_s3.objects[("test-bucket", "uploads/old-1.pdf")] = b"%PDF-1.4"
    fake_s3.last_modified[("test-bucket", "uploads/old-1.pdf")] = older_25h
    fake_s3.objects[("test-bucket", "uploads/old-2.pdf")] = b"%PDF-1.4"
    fake_s3.last_modified[("test-bucket", "uploads/old-2.pdf")] = older_25h
    fake_s3.objects[("test-bucket", "uploads/fresh.pdf")] = b"%PDF-1.4"
    fake_s3.last_modified[("test-bucket", "uploads/fresh.pdf")] = newer_23h

    fake_s3.objects[("test-bucket", "merged/old-m.pdf")] = b"%PDF-1.4"
    fake_s3.last_modified[("test-bucket", "merged/old-m.pdf")] = older_25h
    fake_s3.objects[("test-bucket", "merged/fresh-m.pdf")] = b"%PDF-1.4"
    fake_s3.last_modified[("test-bucket", "merged/fresh-m.pdf")] = newer_23h

    # Force 1-item pagination in list_objects_v2 to verify ContinuationToken handling
    def paged_list(Bucket, Prefix="", ContinuationToken=None):
        keys = sorted(k for (b, k) in fake_s3.objects if b == Bucket and k.startswith(Prefix))
        idx = int(ContinuationToken or 0)
        chunk = keys[idx : idx + 1]
        res = {
            "Contents": [{"Key": k, "LastModified": fake_s3.last_modified[(Bucket, k)]} for k in chunk],
            "IsTruncated": idx + 1 < len(keys),
        }
        if res["IsTruncated"]:
            res["NextContinuationToken"] = str(idx + 1)
        return res

    monkeypatch.setattr(fake_s3, "list_objects_v2", paged_list)

    res = client.get("/api/cron/cleanup", headers={"Authorization": "Bearer cron-secret-123"})
    assert res.status_code == 200
    assert res.get_json() == {
        "uploaded_files_deleted": 0,
        "merged_files_deleted": 0,
        "bucket_orphans_deleted": 3,
    }

    assert ("test-bucket", "uploads/old-1.pdf") not in fake_s3.objects
    assert ("test-bucket", "uploads/old-2.pdf") not in fake_s3.objects
    assert ("test-bucket", "merged/old-m.pdf") not in fake_s3.objects
    assert ("test-bucket", "uploads/fresh.pdf") in fake_s3.objects
    assert ("test-bucket", "merged/fresh-m.pdf") in fake_s3.objects

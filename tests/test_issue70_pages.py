import io

import pytest
from pypdf import PdfReader, PdfWriter

import app as otter_app
from tests.test_app import FakeConn, FakeDBState, FakeRedis, FakeS3, authenticate_test_client


def make_distinct_pdf(widths):
    writer = PdfWriter()
    for w in widths:
        writer.add_blank_page(width=w, height=200)
    buf = io.BytesIO()
    writer.write(buf)
    writer.close()
    return buf.getvalue()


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


def test_issue70_selective_pages_and_reordering(env):
    client, fake_redis, fake_s3, fake_db = env
    uid = fake_db.default_user_id
    pdf_a = make_distinct_pdf([100, 200, 300])
    pdf_b = make_distinct_pdf([400, 500])

    id_a = client.post("/api/upload", data={"file": (io.BytesIO(pdf_a), "a.pdf")}).get_json()["file_id"]
    id_b = client.post("/api/upload", data={"file": (io.BytesIO(pdf_b), "b.pdf")}).get_json()["file_id"]

    # Multi-PDF subset and custom page order: [A: 3, 1] + [B: 2] -> [300, 100, 500]
    res1 = client.post(
        "/api/merge",
        json={"files": [{"file_id": id_a, "pages": [3, 1]}, {"file_id": id_b, "pages": [2]}]},
    )
    assert res1.status_code == 200
    j1 = res1.get_json()
    assert j1["cached"] is False
    assert j1["pages"] == 3
    mid1 = fake_redis.get(f"dl:{j1['download_token']}")
    merged1 = PdfReader(io.BytesIO(fake_s3.objects[("test-bucket", f"merged/{uid}/{mid1}.pdf")]))
    assert [float(p.mediabox.width) for p in merged1.pages] == [300, 100, 500]

    # Single-PDF page extraction/reordering with duplicates: [A: 2, 1, 2] -> [200, 100, 200]
    res2 = client.post(
        "/api/merge",
        json={"files": [{"file_id": id_a, "pages": [2, 1, 2]}]},
    )
    assert res2.status_code == 200
    j2 = res2.get_json()
    assert j2["cached"] is False
    assert j2["pages"] == 3
    mid2 = fake_redis.get(f"dl:{j2['download_token']}")
    merged2 = PdfReader(io.BytesIO(fake_s3.objects[("test-bucket", f"merged/{uid}/{mid2}.pdf")]))
    assert [float(p.mediabox.width) for p in merged2.pages] == [200, 100, 200]


def test_issue70_source_hash_differs_across_page_orders(env):
    client, _, _, _ = env
    pdf_a = make_distinct_pdf([100, 200])
    id_a = client.post("/api/upload", data={"file": (io.BytesIO(pdf_a), "a.pdf")}).get_json()["file_id"]

    r1 = client.post("/api/merge", json={"files": [{"file_id": id_a, "pages": [1, 2]}]}).get_json()
    r2 = client.post("/api/merge", json={"files": [{"file_id": id_a, "pages": [2, 1]}]}).get_json()
    r3 = client.post("/api/merge", json={"files": [{"file_id": id_a, "pages": [2, 1]}]}).get_json()

    assert r1["cached"] is False
    assert r2["cached"] is False
    assert r2["download_token"] != r1["download_token"]
    assert r3["cached"] is True
    assert r3["download_token"] == r2["download_token"]


def test_issue70_validation_errors(env, monkeypatch):
    client, _, _, _ = env
    pdf_a = make_distinct_pdf([100, 200, 300])
    id_a = client.post("/api/upload", data={"file": (io.BytesIO(pdf_a), "a.pdf")}).get_json()["file_id"]

    assert client.post("/api/merge", json={"files": []}).status_code == 400
    assert client.post("/api/merge", json={"files": ["bad"]}).status_code == 400
    assert client.post("/api/merge", json={"files": [{"file_id": "bad"}]}).status_code == 400
    assert client.post("/api/merge", json={"files": [{"file_id": id_a, "pages": []}]}).status_code == 400
    assert client.post("/api/merge", json={"files": [{"file_id": id_a, "pages": [0]}]}).status_code == 400
    assert client.post("/api/merge", json={"files": [{"file_id": id_a, "pages": [True]}]}).status_code == 400
    assert client.post("/api/merge", json={"files": [{"file_id": id_a, "pages": [4]}]}).status_code == 400

    monkeypatch.setattr(otter_app, "MAX_MERGE_TOTAL_PAGES", 2)
    assert client.post("/api/merge", json={"files": [{"file_id": id_a, "pages": [1, 2, 3]}]}).status_code == 413

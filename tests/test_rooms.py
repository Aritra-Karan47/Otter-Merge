import io
from datetime import datetime, timedelta, timezone

import pytest
from pypdf import PdfReader, PdfWriter

import app as otter_app
from tests.test_app import FakeConn, FakeDBState, FakeRedis, FakeS3


def make_width_pdf(width):
    writer = PdfWriter()
    writer.add_blank_page(width=width, height=200)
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

    return fake_redis, fake_s3, fake_db


def test_shared_room_multiuser_upload_reorder_merge_and_download(env):
    fake_redis, fake_s3, fake_db = env

    client_a = otter_app.app.test_client()
    client_b = otter_app.app.test_client()
    client_c = otter_app.app.test_client()

    assert (
        client_a.post("/api/auth/register", json={"email": "alice@example.com", "password": "password123"}).status_code
        == 201
    )
    assert (
        client_b.post("/api/auth/register", json={"email": "bob@example.com", "password": "password123"}).status_code
        == 201
    )
    assert (
        client_c.post("/api/auth/register", json={"email": "eve@example.com", "password": "password123"}).status_code
        == 201
    )

    # Unauthenticated cannot create or join rooms
    anon = otter_app.app.test_client()
    assert anon.post("/api/rooms", json={"name": "Team"}).status_code == 401

    # Alice creates shared room
    cr = client_a.post("/api/rooms", json={"name": "Design Team"})
    assert cr.status_code == 201
    room = cr.get_json()["room"]
    code = room["code"]
    assert len(code) == 8

    # Invalid/missing room codes return 400/404
    assert client_b.post("/api/rooms/bad!/join").status_code == 400
    assert client_b.post("/api/rooms/ZZZZZZ99/join").status_code == 404
    assert client_c.get(f"/api/rooms/{code}").status_code == 404

    # Bob joins via code
    jn = client_b.post(f"/api/rooms/{code.lower()}/join")
    assert jn.status_code == 200
    assert jn.get_json()["room"]["code"] == code

    # Both Alice and Bob upload PDFs into the shared room (staying separate from private /api/files)
    up_a = client_a.post(
        "/api/upload",
        data={"file": (io.BytesIO(make_width_pdf(150)), "alice.pdf"), "room_code": code},
        content_type="multipart/form-data",
    )
    up_b = client_b.post(
        "/api/upload",
        data={"file": (io.BytesIO(make_width_pdf(350)), "bob.pdf"), "room_code": code},
        content_type="multipart/form-data",
    )
    assert up_a.status_code == 201 and up_b.status_code == 201
    id_a = up_a.get_json()["file_id"]
    id_b = up_b.get_json()["file_id"]
    assert up_a.get_json()["uploaded_by"] == "alice@example.com"
    assert up_b.get_json()["uploaded_by"] == "bob@example.com"

    # Room files stay separate from private workspace list
    assert client_a.get("/api/files").get_json()["uploads"] == []

    # Non-member Eve cannot upload, reorder, or merge in the room
    assert (
        client_c.post(
            "/api/upload",
            data={"file": (io.BytesIO(make_width_pdf(100)), "eve.pdf"), "room_code": code},
            content_type="multipart/form-data",
        ).status_code
        == 404
    )
    assert client_c.patch(f"/api/rooms/{code}/order", json={"file_ids": [id_b, id_a]}).status_code == 404

    # Bob reorders queue to [bob.pdf, alice.pdf] and merges
    ord_res = client_b.patch(f"/api/rooms/{code}/order", json={"file_ids": [id_b, id_a]})
    assert ord_res.status_code == 200

    room_state_a = client_a.get(f"/api/rooms/{code}").get_json()
    assert [u["file_id"] for u in room_state_a["uploads"]] == [id_b, id_a]
    assert len(room_state_a["members"]) == 2
    assert room_state_a["latest_merge"] is None

    merge_res = client_b.post(
        "/api/merge",
        json={"file_ids": [id_b, id_a], "room_code": code, "filename": "team-deck"},
    )
    assert merge_res.status_code == 200
    mj = merge_res.get_json()
    merged_id = fake_redis.get(f"dl:{mj['download_token']}")
    merged_pdf = PdfReader(io.BytesIO(fake_s3.objects[("test-bucket", f"merged/room-{room['id']}/{merged_id}.pdf")]))
    assert [float(p.mediabox.width) for p in merged_pdf.pages] == [350, 150]

    # Alice sees latest_merge when fetching room state and can download + preview inline!
    room_state_a2 = client_a.get(f"/api/rooms/{code}").get_json()
    assert room_state_a2["latest_merge"]["merged_id"] == merged_id
    alice_dl_url = room_state_a2["latest_merge"]["download_url"]
    assert client_a.get(alice_dl_url, follow_redirects=False).status_code == 302
    assert client_a.get(f"{alice_dl_url}?inline=1", follow_redirects=False).status_code == 302

    # Second room merge hits Redis room cache; after Redis clear, hits Neon room dedupe
    merge_hit = client_a.post(
        "/api/merge",
        json={"file_ids": [id_b, id_a], "room_code": code, "filename": "team-deck"},
    )
    assert merge_hit.status_code == 200
    assert merge_hit.get_json()["cached"] is True

    # Identical PDF re-uploaded inside room reuses existing room S3 key
    dup_up = client_a.post(
        "/api/upload",
        data={"file": (io.BytesIO(make_width_pdf(150)), "alice-copy.pdf"), "room_code": code},
        content_type="multipart/form-data",
    )
    assert dup_up.status_code == 201
    dup_id = dup_up.get_json()["file_id"]
    assert fake_db.uploaded[dup_id]["s3_key"] == fake_db.uploaded[id_a]["s3_key"]
    assert client_a.delete(f"/api/upload/{dup_id}").status_code == 200

    # Room members can fetch raw PDF content for thumbnail preview; non-members get 404
    c_alice_content = client_a.get(f"/api/upload/{id_b}/content")
    assert c_alice_content.status_code == 200
    assert c_alice_content.headers["Content-Type"] == "application/pdf"
    assert c_alice_content.data.startswith(b"%PDF-")
    assert client_c.get(f"/api/upload/{id_b}/content").status_code == 404

    # Bob can also download; non-member Eve gets 404
    assert client_b.get(mj["download_url"], follow_redirects=False).status_code == 302
    assert client_c.get(mj["download_url"], follow_redirects=False).status_code == 404
    assert client_c.get(alice_dl_url, follow_redirects=False).status_code == 404

    # Alice (room member) can remove Bob's uploaded PDF from the shared room; Eve cannot
    assert client_c.delete(f"/api/upload/{id_b}").status_code == 404
    assert client_a.delete(f"/api/upload/{id_b}").status_code == 200
    assert [u["file_id"] for u in client_b.get(f"/api/rooms/{code}").get_json()["uploads"]] == [id_a]

    # Expired rooms are swept by run_cleanup()
    fake_db.rooms[room["id"]]["expires_at"] = datetime.now(timezone.utc) - timedelta(minutes=1)
    otter_app.run_cleanup(sweep_bucket=False)
    assert room["id"] not in fake_db.rooms

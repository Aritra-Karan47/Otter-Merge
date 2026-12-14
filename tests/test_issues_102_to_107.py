"""Unit tests for issues #102-#107: rotation, compression, encryption, purge/delete, and annotations."""

import io
import uuid

from pypdf import PdfReader

import app as otter_app
from tests.test_app import env, make_pdf_bytes  # noqa: F401


def _upload_pdf(client, filename="doc.pdf", pages=2):
    res = client.post(
        "/api/upload",
        data={"file": (io.BytesIO(make_pdf_bytes(pages)), filename)},
        content_type="multipart/form-data",
    )
    assert res.status_code == 201
    return res.get_json()["file_id"]


def test_issue102_per_page_rotation_and_validation(env):  # noqa: F811
    client, _r, s3, _db = env
    fid = _upload_pdf(client, "rot.pdf", pages=2)

    bad = client.post(
        "/api/merge",
        json={"files": [{"file_id": fid, "pages": [1, 2], "rotations": {"1": 45}}]},
    )
    assert bad.status_code == 400

    res = client.post(
        "/api/merge",
        json={"files": [{"file_id": fid, "pages": [1, 2], "rotations": {"1": 90, "2": 180}}]},
    )
    assert res.status_code == 200
    tok = res.get_json()["download_token"]
    dl = client.get(f"/api/download/{tok}")
    assert dl.status_code == 302
    merged_key = next(k for k in s3.objects if k[1].startswith("merged/"))
    reader = PdfReader(io.BytesIO(s3.objects[merged_key]))
    assert len(reader.pages) == 2
    assert reader.pages[0].rotation == 90
    assert reader.pages[1].rotation == 180


def test_issue103_lossless_compression_and_validation(env):  # noqa: F811
    client, _r, s3, _db = env
    fid1 = _upload_pdf(client, "a.pdf", pages=1)
    fid2 = _upload_pdf(client, "b.pdf", pages=1)

    bad = client.post("/api/merge", json={"file_ids": [fid1, fid2], "compress": "yes"})
    assert bad.status_code == 400

    res = client.post("/api/merge", json={"file_ids": [fid1, fid2], "compress": True})
    assert res.status_code == 200
    merged_key = next(k for k in s3.objects if k[1].startswith("merged/"))
    reader = PdfReader(io.BytesIO(s3.objects[merged_key]))
    assert len(reader.pages) == 2


def test_issue104_password_encryption_and_validation(env):  # noqa: F811
    client, _r, s3, _db = env
    fid1 = _upload_pdf(client, "a.pdf", pages=1)
    fid2 = _upload_pdf(client, "b.pdf", pages=1)

    bad = client.post("/api/merge", json={"file_ids": [fid1, fid2], "password": 123})
    assert bad.status_code == 400

    res = client.post("/api/merge", json={"file_ids": [fid1, fid2], "password": "secret-otter"})
    assert res.status_code == 200
    merged_key = next(k for k in s3.objects if k[1].startswith("merged/"))
    reader = PdfReader(io.BytesIO(s3.objects[merged_key]))
    assert reader.is_encrypted
    assert reader.decrypt("wrong") == 0
    assert reader.decrypt("secret-otter") > 0
    assert len(reader.pages) == 2


def test_issue105_purge_files_and_delete_account(env):  # noqa: F811
    client, _r, s3, db = env
    _upload_pdf(client, "keep.pdf", pages=1)
    assert any(k[1].startswith("uploads/") for k in s3.objects)

    purge = client.delete("/api/files")
    assert purge.status_code == 200
    assert purge.get_json()["deleted_uploads"] == 1
    assert not any(k[1].startswith("uploads/") for k in s3.objects)
    assert not db.uploaded

    fid2 = _upload_pdf(client, "acct.pdf", pages=1)
    assert uuid.UUID(fid2)
    del_acc = client.delete("/api/auth/account")
    assert del_acc.status_code == 200
    assert not any(k[1].startswith("uploads/") for k in s3.objects)

    me = client.get("/api/auth/me")
    assert me.status_code == 401


def test_issue107_in_pdf_annotations_and_validation(env):  # noqa: F811
    client, _r, s3, _db = env
    fid = _upload_pdf(client, "ann.pdf", pages=1)

    bad = client.post(
        "/api/merge",
        json={
            "files": [
                {
                    "file_id": fid,
                    "pages": [1],
                    "annotations": {"1": [{"type": "unknown", "x": 0.1, "y": 0.1}]},
                }
            ]
        },
    )
    assert bad.status_code == 400

    res = client.post(
        "/api/merge",
        json={
            "files": [
                {
                    "file_id": fid,
                    "pages": [1],
                    "annotations": {
                        "1": [
                            {"type": "text", "x": 0.1, "y": 0.2, "text": "Approved"},
                            {"type": "highlight", "x": 0.1, "y": 0.4, "w": 0.3, "h": 0.05},
                            {"type": "draw", "points": [[0.1, 0.6], [0.3, 0.7]]},
                        ]
                    },
                }
            ]
        },
    )
    assert res.status_code == 200
    merged_key = next(k for k in s3.objects if k[1].startswith("merged/"))
    reader = PdfReader(io.BytesIO(s3.objects[merged_key]))
    annots = reader.pages[0].get("/Annots")
    assert annots is not None and len(annots) == 3
    assert otter_app.app is not None

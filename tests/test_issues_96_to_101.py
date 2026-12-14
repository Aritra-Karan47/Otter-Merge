"""Unit tests for issues #96-#101: Lambda handlers, CSRF origin, Secrets Manager, DDL skip, presign, and auth reset."""

import json

import app as otter_app
import lambda_handler
from tests.test_app import env  # noqa: F401


def test_issue97_cleanup_handler(monkeypatch):
    called = []
    monkeypatch.setattr(otter_app, "load_aws_secrets", lambda: called.append("secrets"))
    monkeypatch.setattr(otter_app, "run_cleanup", lambda: {"deleted_uploads": 0, "deleted_merged": 0})
    res = lambda_handler.cleanup_handler({}, None)
    assert called == ["secrets"]
    assert res == {"deleted_uploads": 0, "deleted_merged": 0}


def test_issue98_csrf_origin_block_and_secrets_loader(env, monkeypatch):  # noqa: F811
    client, _r, _s3, _db = env
    bad = client.post("/api/auth/logout", headers={"Origin": "https://evil.example"})
    assert bad.status_code == 403

    good = client.post("/api/auth/logout", headers={"Origin": "http://localhost"})
    assert good.status_code == 200

    class FakeSM:
        def get_secret_value(self, SecretId):
            return {"SecretString": json.dumps({"CRON_SECRET": "sm-secret-123"})}

    monkeypatch.setattr(otter_app, "AWS_SECRETS_ARN", "arn:aws:secretsmanager:us-east-1:123:secret:otter")
    monkeypatch.delenv("CRON_SECRET", raising=False)
    monkeypatch.setattr(otter_app.boto3, "client", lambda svc: FakeSM())
    otter_app.load_aws_secrets()
    assert otter_app.CRON_SECRET == "sm-secret-123"


def test_issue99_skip_runtime_ddl(monkeypatch):
    monkeypatch.setattr(otter_app, "_schema_ready", False)
    monkeypatch.setattr(otter_app, "SKIP_RUNTIME_DDL", True)
    otter_app.ensure_schema()
    assert otter_app._schema_ready is True


def test_issue100_presign_upload_url(env, monkeypatch):  # noqa: F811
    client, _r, s3, _db = env
    s3.generate_presigned_url = lambda op, Params, ExpiresIn: f"https://s3.example/{Params['Key']}?exp={ExpiresIn}"

    bad = client.post("/api/upload/presign", json={"filename": "big.pdf", "size": 0})
    assert bad.status_code == 400

    res = client.post("/api/upload/presign", json={"filename": "big.pdf", "size": 1024})
    assert res.status_code == 200
    data = res.get_json()
    assert data["upload_url"].startswith("https://s3.example/uploads/")
    assert data["filename"] == "big.pdf"


def test_issue101_forgot_reset_password_and_verify_email(env):  # noqa: F811
    client, r, _s3, db = env
    uid = next(iter(db.users))
    email = db.users[uid]["email"]

    forgot = client.post("/api/auth/forgot-password", json={"email": email})
    assert forgot.status_code == 200

    reset_key = next(k for k in r.data if k.startswith("pwdreset:"))
    token = reset_key.split(":", 1)[1]
    bad_reset = client.post("/api/auth/reset-password", json={"token": "bad", "password": "newpassword123"})
    assert bad_reset.status_code == 400

    r.setex("verify:vtok123", 300, uid)
    ver = client.post("/api/auth/verify-email", json={"token": "vtok123"})
    assert ver.status_code == 200
    assert ver.get_json()["verified"] is True
    assert token

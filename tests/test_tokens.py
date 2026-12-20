import base64
import hashlib
import hmac
import json
import os
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

os.environ["SECRET_KEY"] = "test-secret-with-at-least-thirty-two-characters"
for name in ("DATABASE_URL", "MEGABASE_URL"):
    os.environ[name] = "postgresql+psycopg://test:test@127.0.0.1/test"
for name in (
    "OPENROUTER_API_KEY",
    "AWS_ACCESS_KEY_ID",
    "AWS_ENDPOINT_URL_S3",
    "AWS_SECRET_ACCESS_KEY",
):
    os.environ[name] = "test"
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "server"))

import jwt
from fastapi import HTTPException
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from lib.models import Base, RevokedRefreshToken, User
from routes.auth import (
    RefreshRequest,
    _record_revocation,
    create_access_token,
    create_refresh_token,
    decode_token_payload,
    refresh,
    revoke_refresh_token,
)


class TokenTests(unittest.TestCase):
    def setUp(self):
        temporary_root = Path(__file__).resolve().parents[1] / ".tmp"
        temporary_root.mkdir(exist_ok=True)
        self.directory = tempfile.TemporaryDirectory(dir=temporary_root)
        self.engine = create_engine(f"sqlite:///{self.directory.name}/tokens.db")
        Base.metadata.tables["users"].create(self.engine)
        Base.metadata.tables["revoked_refresh_tokens"].create(self.engine)

    def tearDown(self):
        self.engine.dispose()
        self.directory.cleanup()

    def test_existing_hs256_format(self):
        def encode(value):
            return base64.urlsafe_b64encode(
                json.dumps(value, separators=(",", ":")).encode()
            ).rstrip(b"=")

        header = encode({"alg": "HS256", "typ": "JWT"})
        payload = encode(
            {
                "sub": "user-1",
                "type": "access",
                "exp": int(datetime.now(UTC).timestamp()) + 60,
            }
        )
        body = header + b"." + payload
        signature = base64.urlsafe_b64encode(
            hmac.new(os.environ["SECRET_KEY"].encode(), body, hashlib.sha256).digest()
        ).rstrip(b"=")
        token = (body + b"." + signature).decode()
        self.assertEqual(decode_token_payload(token, "access")["sub"], "user-1")

    def test_invalid_signature_and_expiration(self):
        for key, expires in (
            (os.environ["SECRET_KEY"], -60),
            ("another-long-secret-key-for-test-only", 60),
        ):
            token = jwt.encode(
                {
                    "sub": "user-1",
                    "type": "access",
                    "exp": datetime.now(UTC) + timedelta(seconds=expires),
                },
                key,
                algorithm="HS256",
            )
            with self.assertRaises(HTTPException) as error:
                decode_token_payload(token, "access")
            self.assertEqual(error.exception.status_code, 401)

    def test_new_token_and_wrong_type(self):
        token = create_access_token("user-1")
        self.assertEqual(decode_token_payload(token, "access")["sub"], "user-1")
        with self.assertRaises(HTTPException):
            decode_token_payload(token, "refresh")

    def test_revoked_refresh_token(self):
        token = create_refresh_token("user-1")
        with Session(self.engine) as database:
            self.assertTrue(revoke_refresh_token(token, database))
        with Session(self.engine) as database, self.assertRaises(HTTPException):
            decode_token_payload(token, "refresh", database)

    def test_signature_padding_cannot_bypass_revocation(self):
        tokens = [
            create_refresh_token("user-1"),
            jwt.encode(
                {"sub": "user-1", "type": "refresh"},
                os.environ["SECRET_KEY"],
                algorithm="HS256",
            ),
        ]
        for token in tokens:
            padded = token + "="
            self.assertEqual(
                jwt.decode(padded, os.environ["SECRET_KEY"], algorithms=["HS256"])[
                    "sub"
                ],
                "user-1",
            )
            with Session(self.engine) as database:
                self.assertTrue(revoke_refresh_token(token, database))
            with Session(self.engine) as database, self.assertRaises(HTTPException):
                decode_token_payload(padded, "refresh", database)

    def test_delayed_redemption_cannot_reuse_an_expired_revocation(self):
        token = create_refresh_token("user-1")
        payload = jwt.decode(token, os.environ["SECRET_KEY"], algorithms=["HS256"])
        with Session(self.engine) as database:
            self.assertTrue(_record_revocation(token, payload, database))
        future = datetime.now(UTC) + timedelta(days=8)
        with Session(self.engine) as database, patch("routes.auth.datetime") as clock:
            clock.fromtimestamp.side_effect = datetime.fromtimestamp
            clock.now.return_value = future
            self.assertFalse(_record_revocation(token, payload, database))
        with Session(self.engine) as database, self.assertRaises(HTTPException):
            decode_token_payload(token, "refresh", database)

    def test_legacy_refresh_and_expired_revocation_cleanup(self):
        token = jwt.encode(
            {"sub": "user-1", "type": "refresh"},
            os.environ["SECRET_KEY"],
            algorithm="HS256",
        )
        with Session(self.engine) as database:
            database.add(
                RevokedRefreshToken(
                    token_hash="0" * 64,
                    expires_at=datetime.now(UTC) - timedelta(days=1),
                )
            )
            database.commit()
            self.assertTrue(revoke_refresh_token(token, database))
            self.assertIsNone(database.get(RevokedRefreshToken, "0" * 64))
        with Session(self.engine) as database, self.assertRaises(HTTPException):
            decode_token_payload(token, "refresh", database)

    def test_concurrent_refresh_can_only_consume_a_token_once(self):
        with Session(self.engine) as database:
            user = User(email="test@example.test", password="unused")
            database.add(user)
            database.commit()
            token = create_refresh_token(str(user.id))
        barrier = threading.Barrier(2)

        def redeem() -> int:
            with Session(self.engine) as database:
                barrier.wait()
                try:
                    refresh(RefreshRequest(refresh_token=token), database)
                    return 200
                except HTTPException as error:
                    return error.status_code

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(lambda _: redeem(), range(2)))
        self.assertEqual(sorted(results), [200, 401])


if __name__ == "__main__":
    unittest.main()

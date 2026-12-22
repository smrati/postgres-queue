from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from starlette.datastructures import Headers

from postgres_queue.config import Credential, Settings
from postgres_queue.errors import AuthError
from postgres_queue.protocol.sigv4 import verify_sigv4

ACCESS_KEY = "AKIDEXAMPLE"
SECRET_KEY = "secret-example"


def _settings() -> Settings:
    return Settings(
        credentials=[Credential(access_key_id=ACCESS_KEY, secret_access_key=SECRET_KEY)],
        region="local",
        account_id="000000000000",
        public_url="http://localhost:8000",
    )


def _signed(
    *,
    body: bytes = b"{}",
    access_key: str = ACCESS_KEY,
    secret_key: str = SECRET_KEY,
    region: str = "local",
) -> Headers:
    request = AWSRequest(
        method="POST",
        url="http://localhost:8000/",
        data=body,
        headers={
            "Host": "localhost:8000",
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": "AmazonSQS.ListQueues",
        },
    )
    auth = SigV4Auth(Credentials(access_key, secret_key), "sqs", region)
    auth.add_auth(request)
    return Headers(headers=dict(request.headers.items()))


def test_accepts_botocore_signed_request() -> None:
    body = json.dumps({"QueueName": "alpha"}).encode()
    headers = _signed(body=body)
    assert (
        verify_sigv4(
            method="POST",
            path="/",
            query="",
            headers=headers,
            body=body,
            settings=_settings(),
        )
        == ACCESS_KEY
    )


def test_rejects_tampered_body() -> None:
    headers = _signed(body=b"{}")
    with pytest.raises(AuthError) as exc_info:
        verify_sigv4(
            method="POST",
            path="/",
            query="",
            headers=headers,
            body=b'{"QueueName":"changed"}',
            settings=_settings(),
        )
    assert exc_info.value.code == "SignatureDoesNotMatch"


def test_rejects_unknown_access_key() -> None:
    headers = _signed(access_key="unknown")
    with pytest.raises(AuthError) as exc_info:
        verify_sigv4(
            method="POST", path="/", query="", headers=headers, body=b"{}", settings=_settings()
        )
    assert exc_info.value.code == "InvalidSecurity"


def test_rejects_wrong_secret() -> None:
    headers = _signed(secret_key="wrong")
    with pytest.raises(AuthError) as exc_info:
        verify_sigv4(
            method="POST", path="/", query="", headers=headers, body=b"{}", settings=_settings()
        )
    assert exc_info.value.code == "SignatureDoesNotMatch"


def test_rejects_wrong_region() -> None:
    headers = _signed(region="other")
    with pytest.raises(AuthError) as exc_info:
        verify_sigv4(
            method="POST", path="/", query="", headers=headers, body=b"{}", settings=_settings()
        )
    assert exc_info.value.code == "InvalidSecurity"


def test_rejects_missing_authorization() -> None:
    with pytest.raises(AuthError) as exc_info:
        verify_sigv4(
            method="POST",
            path="/",
            query="",
            headers=Headers(),
            body=b"{}",
            settings=_settings(),
        )
    assert exc_info.value.code == "MissingAuthenticationToken"


def test_rejects_stale_timestamp() -> None:
    settings = _settings()
    body = b"{}"
    old = (datetime.now(UTC) - timedelta(hours=1)).strftime("%Y%m%dT%H%M%SZ")
    request = AWSRequest(
        method="POST",
        url="http://localhost:8000/",
        data=body,
        headers={
            "Host": "localhost:8000",
            "X-Amz-Date": old,
            "X-Amz-Target": "AmazonSQS.ListQueues",
        },
    )
    SigV4Auth(Credentials(ACCESS_KEY, SECRET_KEY), "sqs", "local").add_auth(request)
    request.headers["X-Amz-Date"] = old
    with pytest.raises(AuthError) as exc_info:
        verify_sigv4(
            method="POST",
            path="/",
            query="",
            headers=Headers(headers=dict(request.headers.items())),
            body=body,
            settings=settings,
        )
    assert exc_info.value.code == "RequestExpired"

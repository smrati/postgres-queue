from __future__ import annotations

import hashlib
import hmac
import re
from datetime import UTC, datetime
from urllib.parse import parse_qsl, quote

from starlette.datastructures import Headers

from postgres_queue.config import Settings
from postgres_queue.errors import AuthError

SIGNATURE_ALGORITHM = "AWS4-HMAC-SHA256"
WHITESPACE_RE = re.compile(r"[ \t]+")


def verify_sigv4(
    *,
    method: str,
    path: str,
    query: str,
    headers: Headers,
    body: bytes,
    settings: Settings,
) -> str:
    authorization = headers.get("authorization")
    if not authorization:
        raise AuthError(
            "MissingAuthenticationToken", "Missing Authentication Token", status_code=403
        )
    fields = _parse_authorization(authorization)
    credential = fields["Credential"].split("/")
    if len(credential) != 5:
        raise _invalid_security()
    access_key_id, credential_date, region, service, terminator = credential

    credential_config = next(
        (item for item in settings.credentials if item.access_key_id == access_key_id),
        None,
    )
    if credential_config is None:
        raise _invalid_security()
    if region != settings.region or service != "sqs" or terminator != "aws4_request":
        raise AuthError("InvalidSecurity", "The credential scope is not valid for this service.")

    amz_date = headers.get("x-amz-date")
    if amz_date is None:
        raise _invalid_security()
    try:
        request_time = datetime.strptime(amz_date, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
    except ValueError as exc:
        raise _invalid_security() from exc
    if credential_date != amz_date[:8]:
        raise _invalid_security()
    skew = abs((datetime.now(UTC) - request_time).total_seconds())
    if skew > settings.auth_clock_skew_seconds:
        raise AuthError(
            "RequestExpired",
            "Request has expired or is not yet valid.",
        )

    signed_headers = fields["SignedHeaders"].split(";")
    if (
        not signed_headers
        or signed_headers != sorted(set(signed_headers))
        or "host" not in signed_headers
        or "x-amz-date" not in signed_headers
    ):
        raise _invalid_security()

    canonical_headers = ""
    for header_name in signed_headers:
        values = headers.getlist(header_name)
        if not values:
            raise _invalid_security()
        normalised = ",".join(WHITESPACE_RE.sub(" ", value.strip()) for value in values)
        canonical_headers += f"{header_name}:{normalised}\n"

    payload_hash = hashlib.sha256(body).hexdigest()
    declared_payload_hash = headers.get("x-amz-content-sha256")
    if declared_payload_hash is not None and declared_payload_hash.lower() != payload_hash:
        raise AuthError("XAmzContentSHA256Mismatch", "The request payload hash does not match.")

    canonical_request = "\n".join(
        [
            method.upper(),
            path or "/",
            _canonical_query_string(query),
            canonical_headers,
            ";".join(signed_headers),
            payload_hash,
        ]
    )
    scope = f"{credential_date}/{region}/{service}/aws4_request"
    string_to_sign = "\n".join(
        [
            SIGNATURE_ALGORITHM,
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    signing_key = _signing_key(
        credential_config.secret_access_key, credential_date, region, service
    )
    expected = hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, fields["Signature"]):
        raise AuthError(
            "SignatureDoesNotMatch", "The request signature we calculated does not match."
        )
    return access_key_id


def _parse_authorization(authorization: str) -> dict[str, str]:
    prefix = SIGNATURE_ALGORITHM + " "
    if not authorization.startswith(prefix):
        raise _invalid_security()
    fields: dict[str, str] = {}
    for part in authorization.removeprefix(prefix).split(","):
        if "=" not in part:
            raise _invalid_security()
        key, value = part.strip().split("=", 1)
        if key in fields or not value:
            raise _invalid_security()
        fields[key] = value
    if set(fields) != {"Credential", "SignedHeaders", "Signature"}:
        raise _invalid_security()
    return fields


def _signing_key(secret: str, date: str, region: str, service: str) -> bytes:
    key = ("AWS4" + secret).encode("utf-8")
    for part in (date, region, service, "aws4_request"):
        key = hmac.new(key, part.encode("utf-8"), hashlib.sha256).digest()
    return key


def _canonical_query_string(query: str) -> str:
    if not query:
        return ""
    pairs = parse_qsl(query, keep_blank_values=True)
    encoded = sorted(
        (
            quote(key, safe="-_.~"),
            quote(value, safe="-_.~"),
        )
        for key, value in pairs
    )
    return "&".join(f"{key}={value}" for key, value in encoded)


def _invalid_security() -> AuthError:
    return AuthError("InvalidSecurity", "The security token included in the request is invalid.")

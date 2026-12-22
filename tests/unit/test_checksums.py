from __future__ import annotations

import base64
import hashlib
import struct

from postgres_queue.checksums import md5_of_attributes, md5_of_body


def test_md5_of_body_uses_utf8_bytes() -> None:
    assert md5_of_body("hello") == "5d41402abc4b2a76b9719d911017c592"
    assert md5_of_body("héllo") == hashlib.md5("héllo".encode(), usedforsecurity=False).hexdigest()


def test_md5_of_attributes_follows_sqs_encoding() -> None:
    attributes = {
        "zeta": {"DataType": "Number", "StringValue": "42"},
        "alpha": {"DataType": "String.custom", "StringValue": "hello"},
    }
    expected = bytearray()

    def add(name: str, data_type: str, transport: int, payload: bytes) -> None:
        name_bytes = name.encode()
        type_bytes = data_type.encode()
        expected.extend(struct.pack(">I", len(name_bytes)) + name_bytes)
        expected.extend(struct.pack(">I", len(type_bytes)) + type_bytes)
        expected.append(transport)
        expected.extend(struct.pack(">I", len(payload)) + payload)

    add("alpha", "String.custom", 1, b"hello")
    add("zeta", "Number", 1, b"42")
    assert (
        md5_of_attributes(attributes)
        == hashlib.md5(bytes(expected), usedforsecurity=False).hexdigest()
    )


def test_md5_of_attributes_handles_binary_and_empty_map() -> None:
    raw = b"\x00\xffbinary"
    attributes = {"blob": {"DataType": "Binary", "BinaryValue": base64.b64encode(raw).decode()}}
    expected = bytearray()
    for name, data_type, transport, payload in [
        ("blob", "Binary", 2, raw),
    ]:
        name_bytes = name.encode()
        expected.extend(struct.pack(">I", len(name_bytes)) + name_bytes)
        type_bytes = data_type.encode()
        expected.extend(struct.pack(">I", len(type_bytes)) + type_bytes)
        expected.append(transport)
        expected.extend(struct.pack(">I", len(payload)) + payload)
    assert (
        md5_of_attributes(attributes)
        == hashlib.md5(bytes(expected), usedforsecurity=False).hexdigest()
    )
    assert md5_of_attributes({}) is None

from __future__ import annotations

import base64
import hashlib
import struct
from typing import Any


def md5_of_body(body: str) -> str:
    return hashlib.md5(body.encode("utf-8"), usedforsecurity=False).hexdigest()


def md5_of_attributes(attributes: dict[str, Any]) -> str | None:
    """Calculate the SQS MD5 digest for a map of message attributes.

    The stored representation of each attribute is a mapping containing
    ``DataType`` and either ``StringValue`` or a base64-encoded ``BinaryValue``.
    """
    if not attributes:
        return None

    buffer = bytearray()
    for name in sorted(attributes):
        value = attributes[name]
        data_type = str(value["DataType"])
        if "StringValue" in value:
            logical_type = data_type.split(".", 1)[0]
            if logical_type == "Binary":
                raise ValueError("Binary attributes require BinaryValue")
            payload = str(value["StringValue"]).encode("utf-8")
            transport_type = 1
        elif "BinaryValue" in value:
            logical_type = data_type.split(".", 1)[0]
            if logical_type != "Binary":
                raise ValueError("String and Number attributes require StringValue")
            payload = base64.b64decode(value["BinaryValue"])
            transport_type = 2
        else:
            raise ValueError(f"Attribute {name!r} has no value")

        _append_length_prefixed(buffer, name.encode("utf-8"))
        _append_length_prefixed(buffer, data_type.encode("utf-8"))
        buffer.append(transport_type)
        _append_length_prefixed(buffer, payload)

    return hashlib.md5(bytes(buffer), usedforsecurity=False).hexdigest()


def _append_length_prefixed(buffer: bytearray, value: bytes) -> None:
    buffer.extend(struct.pack(">I", len(value)))
    buffer.extend(value)

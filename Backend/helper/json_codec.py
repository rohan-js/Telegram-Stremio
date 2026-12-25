"""Fast JSON serialization helpers backed by msgspec.

Provides drop-in ``dumps``, ``dumps_bytes``, and ``loads`` helpers with
default encoding support for ``datetime``/``date`` and BSON ``ObjectId``.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Callable, Optional, Union

import msgspec
from bson import ObjectId

JsonInput = Union[str, bytes, bytearray, memoryview]


def default_enc_hook(obj: Any) -> Any:
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, date):
        return obj.isoformat()
    if isinstance(obj, ObjectId):
        return str(obj)
    if isinstance(obj, (set, frozenset)):
        return list(obj)
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


_DEFAULT_ENCODER = msgspec.json.Encoder(enc_hook=default_enc_hook)
_DEFAULT_DECODER = msgspec.json.Decoder()


def dumps_bytes(
    obj: Any,
    *,
    default: Optional[Callable[[Any], Any]] = None,
) -> bytes:
    """Serialize ``obj`` to UTF-8 JSON bytes."""
    if default is None:
        return _DEFAULT_ENCODER.encode(obj)
    return msgspec.json.encode(obj, enc_hook=default)


def dumps(
    obj: Any,
    *,
    default: Optional[Callable[[Any], Any]] = None,
) -> str:
    """Serialize ``obj`` to a JSON ``str``."""
    return dumps_bytes(obj, default=default).decode("utf-8")


def loads(data: JsonInput) -> Any:
    """Deserialize JSON ``str`` or bytes-like input into Python objects."""
    return _DEFAULT_DECODER.decode(data)

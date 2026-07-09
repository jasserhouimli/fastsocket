"""
FastSocket Serializer

High-performance JSON serialization using `orjson` by default when available,
with a robust fallback to standard `json`.
"""

import datetime
import json
from typing import Any, Union

try:
    import orjson
    HAS_ORJSON = True
except ImportError:  # pragma: no cover
    HAS_ORJSON = False

try:
    from pydantic import BaseModel
    HAS_PYDANTIC = True
except ImportError:  # pragma: no cover
    HAS_PYDANTIC = False


def _default_encoder(obj: Any) -> Any:
    """Fallback encoder for types not handled natively."""
    if HAS_PYDANTIC and isinstance(obj, BaseModel):
        return obj.model_dump() if hasattr(obj, "model_dump") else obj.dict()
    if isinstance(obj, (datetime.datetime, datetime.date, datetime.time)):
        return obj.isoformat()
    if isinstance(obj, set):
        return list(obj)
    if hasattr(obj, "__dict__"):
        return obj.__dict__
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def dumps_bytes(obj: Any) -> bytes:
    """
    Serialize Python object to UTF-8 bytes.
    Fastest option for WebSocket transport.
    """
    if HAS_ORJSON:
        try:
            return orjson.dumps(
                obj,
                default=_default_encoder,
                option=orjson.OPT_NON_STR_KEYS | orjson.OPT_SERIALIZE_NUMPY | orjson.OPT_SERIALIZE_DATACLASS
            )
        except TypeError:
            # If orjson fails on some complex object, fallback via json.dumps
            return json.dumps(obj, default=_default_encoder).encode("utf-8")
    return json.dumps(obj, default=_default_encoder).encode("utf-8")


def dumps(obj: Any) -> str:
    """
    Serialize Python object to JSON string.
    """
    return dumps_bytes(obj).decode("utf-8")


def loads(data: Union[str, bytes]) -> Any:
    """
    Deserialize JSON string or bytes to Python object.
    """
    if HAS_ORJSON:
        return orjson.loads(data)
    if isinstance(data, bytes):
        data = data.decode("utf-8")
    return json.loads(data)

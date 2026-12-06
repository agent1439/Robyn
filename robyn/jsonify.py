"""Fast JSON helpers with a free-threading-safe fallback.

On conventional CPython builds, Robyn can use the optional orjson accelerator.
On free-threaded CPython, it deliberately avoids importing third-party C
extensions unless they have been verified not to re-enable the GIL.
"""

import json as _stdlib_json
import sysconfig
from dataclasses import asdict, is_dataclass
from datetime import date, datetime, time
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Union
from uuid import UUID

_orjson = None
if sysconfig.get_config_var("Py_GIL_DISABLED") != 1:
    try:
        import orjson as _orjson
    except ImportError:
        pass


def _json_default(value: Any) -> Any:
    """Serialize common values not handled natively by the selected encoder."""
    if isinstance(value, Enum):
        return value.value
    if is_dataclass(value) and not isinstance(value, type):
        return asdict(value)
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if isinstance(value, (Path, UUID)):
        return str(value)
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def dumps(data: Any) -> str:
    """Serialize JSON compactly, using orjson only on GIL-enabled interpreters."""
    if _orjson is not None:
        return _orjson.dumps(data, default=_json_default).decode("utf-8")

    return _stdlib_json.dumps(
        data,
        ensure_ascii=False,
        separators=(",", ":"),
        default=_json_default,
        allow_nan=False,
    )


def loads(data: Union[str, bytes, bytearray]) -> Any:
    """Decode JSON with the optional fast parser when it is safe to import."""
    if _orjson is not None:
        return _orjson.loads(data)
    return _stdlib_json.loads(data)


def jsonify(data: Union[Dict[str, Any], List[Any]]) -> str:
    """Serialize a dictionary or list as compact UTF-8 JSON text."""
    return dumps(data)

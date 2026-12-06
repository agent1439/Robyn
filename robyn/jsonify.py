"""Dependency-free JSON serialization helpers for Robyn responses."""

import json
from dataclasses import asdict, is_dataclass
from datetime import date, datetime, time
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Union
from uuid import UUID


def _json_default(value: Any) -> Any:
    """Serialize common values previously handled by the optional fast encoder."""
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


def jsonify(data: Union[Dict[str, Any], List[Any]]) -> str:
    """Serialize a dictionary or list as compact UTF-8 JSON text."""
    return json.dumps(
        data,
        ensure_ascii=False,
        separators=(",", ":"),
        default=_json_default,
        allow_nan=False,
    )

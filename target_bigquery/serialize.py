"""Compact JSON serialization of records, with the standard library's json."""
import json
from typing import Any


def _refuse(obj: Any) -> Any:
    """Refuse every type the json module doesn't write itself: no silent str()."""
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def dumps(obj: Any, newline: bool = False) -> bytes:
    """Serialize obj as compact UTF-8 JSON, adding a trailing newline when asked.

    NaN and Infinity raise ValueError, and any type outside plain JSON raises TypeError.
    """
    text = json.dumps(
        obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False, default=_refuse
    )
    if newline:
        text += "\n"
    return text.encode("utf-8")

"""Compact JSON serialization of records, with the standard library's json."""
import json
from typing import Any

# orjson's integer range: it refused any int outside it, and BigQuery's JSON numbers fit in it.
_INT_MIN, _INT_MAX = -(2**63), 2**64 - 1


def _refuse(obj: Any) -> Any:
    """Refuse every type the json module doesn't write itself: no silent str()."""
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def _check(value: Any, path: set[int]) -> None:
    """Refuse what orjson refused and json would write: out-of-range ints and non-string keys.

    ``path`` holds the containers being walked, so a cycle raises while a shared value doesn't.
    """
    if isinstance(value, bool):
        return
    if isinstance(value, int):
        if not _INT_MIN <= value <= _INT_MAX:
            raise ValueError("Integer exceeds 64-bit range")
        return
    if not isinstance(value, (dict, list, tuple)):
        return
    if id(value) in path:
        raise ValueError("Circular reference detected")
    path.add(id(value))
    try:
        if isinstance(value, dict):
            for key, item in value.items():
                if not isinstance(key, str):
                    raise TypeError(f"Dict key of type {type(key).__name__} is not a string")
                _check(item, path)
        else:
            for item in value:
                _check(item, path)
    finally:
        path.discard(id(value))


def dumps(obj: Any, newline: bool = False) -> bytes:
    """Serialize obj as compact UTF-8 JSON, adding a trailing newline when asked.

    NaN, Infinity, an int outside the 64-bit range and a circular reference raise ValueError; any
    type outside plain JSON, or a dict key that isn't a string, raises TypeError.
    """
    _check(obj, set())
    text = json.dumps(
        obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False, default=_refuse
    )
    if newline:
        text += "\n"
    return text.encode("utf-8")

"""How a typed parameter value is written in JSON.

JSON has no dates, decimals or bytes, and rounds a whole number past 2^53. The
server takes such a value as an object with its kind in ``$bptd``, and hands it to
the task the same way. :func:`typed_value` writes that form, for the parameters of
a run and for declared defaults. :func:`_bk_typed` reads it back inside the task.
"""

from __future__ import annotations

import base64
import datetime
import decimal
import inspect
from collections.abc import Mapping
from typing import Any

_MAX_SAFE_INTEGER = 2**53 - 1


def typed_value(value: Any, name: str) -> Any:
    """``value`` as the server reads it. ``name`` is for the error message."""
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        if abs(value) <= _MAX_SAFE_INTEGER:
            return value
        return {"$bptd": "int64", "value": str(value)}
    if isinstance(value, decimal.Decimal):
        if not value.is_finite():
            raise ValueError(f"{name}: {value} is not a decimal number")
        return {"$bptd": "decimal", "value": f"{value:f}"}
    if isinstance(value, (bytes, bytearray)):
        return {"$bptd": "bytes", "value": base64.b64encode(value).decode("ascii")}
    if isinstance(value, datetime.datetime):
        if value.utcoffset() is None:
            raise ValueError(
                f"{name}: {value!r} has no time zone, so it names no one moment; "
                "add one, such as tzinfo=datetime.timezone.utc"
            )
        moment = value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        return {"$bptd": "timestamp", "value": moment.isoformat() + "Z"}
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        micros = value // datetime.timedelta(microseconds=1)
        # Seconds and nanos carry the same sign.
        sign = -1 if micros < 0 else 1
        seconds, rest = divmod(abs(micros), 1_000_000)
        return {"$bptd": "duration", "seconds": str(sign * seconds), "nanos": sign * rest * 1000}
    if isinstance(value, Mapping):
        return {key: typed_value(item, f"{name}.{key}") for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [typed_value(item, f"{name}[{i}]") for i, item in enumerate(value)]
    return value


def _bk_typed(value, declared):  # type: ignore[no-untyped-def]
    """The Python value of a parameter, by its declared type.

    Its source is copied into the scripts that need it (see
    :func:`typed_arguments_source`), so it uses nothing from this module.
    """
    import base64
    import datetime
    import decimal

    kind = declared["kind"]
    if value is None:
        return None
    if kind == "array":
        return [_bk_typed(item, declared["items"]) for item in value]
    if kind == "map":
        return {key: _bk_typed(item, declared["values"]) for key, item in value.items()}
    if kind == "record":
        fields = {field["name"]: field["type"] for field in declared["fields"]}
        return {
            key: _bk_typed(item, fields[key]) if key in fields else item
            for key, item in value.items()
        }
    if kind == "date":
        return datetime.date.fromisoformat(value)
    if not isinstance(value, dict) or value.get("$bptd") != kind:
        return value
    if kind == "int64":
        return int(value["value"])
    if kind == "decimal":
        return decimal.Decimal(value["value"])
    if kind == "bytes":
        return base64.b64decode(value["value"])
    if kind == "timestamp":
        # A datetime holds microseconds, and the server sends up to nanoseconds.
        seconds, _, fraction = value["value"].rstrip("Z").partition(".")
        moment = datetime.datetime.strptime(seconds, "%Y-%m-%dT%H:%M:%S")
        return moment.replace(
            microsecond=int(fraction[:6].ljust(6, "0")), tzinfo=datetime.timezone.utc
        )
    if kind == "duration":
        return datetime.timedelta(
            seconds=int(value["seconds"]), microseconds=int(value["nanos"] / 1000)
        )
    return value


_CONVERTED_KINDS = {"int64", "decimal", "bytes", "date", "timestamp", "duration"}


def _needs_conversion(declared: Mapping[str, Any]) -> bool:
    kind = declared.get("kind")
    if kind == "array":
        return _needs_conversion(declared["items"])
    if kind == "map":
        return _needs_conversion(declared["values"])
    if kind == "record":
        return any(_needs_conversion(field["type"]) for field in declared["fields"])
    return kind in _CONVERTED_KINDS


def converted_types(parameters: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """The types of the parameters whose Python value is not what JSON has."""
    return {
        name: declaration["type"]
        for name, declaration in parameters.items()
        if _needs_conversion(declaration["type"])
    }


def typed_arguments_source(parameters: Mapping[str, Mapping[str, Any]]) -> str:
    """The lines of a task's script that turn the supplied parameters into
    Python values, or "" when each is already one."""
    types = converted_types(parameters)
    if not types:
        return ""
    return (
        inspect.getsource(_bk_typed)
        + f"_bk_types = {types!r}\n"
        + "_bk_supplied = {\n"
        + "    _k: _bk_typed(_v, _bk_types[_k]) if _k in _bk_types else _v\n"
        + "    for _k, _v in _bk_supplied.items()\n"
        + "}\n"
    )

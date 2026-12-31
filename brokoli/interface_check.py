"""Whether an interface that was written by hand fits the function it is for.

ADR-032 section 8 rule 3: such an interface replaces what the type hints say, but
only when the hints do not contradict it. What a hint does not say, and what may
be a narrower form of it, is no contradiction.
"""

from __future__ import annotations

import warnings
from collections.abc import Mapping
from typing import Any, Callable, Optional

from brokoli.exceptions import PipelineError
from brokoli.interface_inference import dataset_port, portable_type, resolved_hints

# What the hint says, and what a declared type may be next to the same kind. An
# int is a float to a type checker, and a datetime is a date.
_ALSO = {
    "string": {"enum"},
    "enum": {"string"},
    "int64": {"float64"},
    "float64": {"int64"},
    "date": {"timestamp"},
    "record": {"map"},
    "map": {"record"},
}
_SAYS_NOTHING = {None, "unknown", "json", "union"}


def check_hints(
    task: str,
    func: Callable,
    interface: Mapping[str, Any],
    arguments: Mapping[str, str],
    result: Optional[str],
) -> None:
    """Raises when *interface* says something else than the hints of *func*.
    *arguments* has the port of each argument that a step feeds, and *result* is
    the port of what the function returns, if that is one port."""
    with warnings.catch_warnings():
        # Inference has warned about a hint that has no portable type already.
        warnings.simplefilter("ignore")
        hints = resolved_hints(func)
        sides = [("input", port, hints.get(name)) for name, port in arguments.items()]
        if result is not None:
            sides.append(("output", result, hints.get("return")))
        for side, port, hint in sides:
            declared = interface[f"{side}s"].get(port)
            if declared is None:
                known = ", ".join(map(repr, interface[f"{side}s"])) or "none"
                raise PipelineError(
                    f"@task {task!r}: interface has no {side} {port!r}. It has {known}."
                )
            found = _port_difference(declared.get("value") or {}, hint, side == "output")
            if found:
                raise PipelineError(
                    f"@task {task!r}: interface and the type hints of the function disagree "
                    f"about the {side} {port!r}: {found}. Change one of them, or remove the hint."
                )


def _port_difference(declared: Mapping[str, Any], hint: Any, returned: bool) -> Optional[str]:
    kind = declared.get("kind")
    rows = dataset_port(hint, "")
    if rows is not None:
        if kind != "dataset":
            return f"interface says {kind}, and the hint says rows"
        return _difference(declared.get("row") or {}, rows["row"], "a row", returned)
    said = portable_type(hint, "") if kind == "scalar" else None
    return _difference(declared.get("type") or {}, said, "the value", returned) if said else None


def _difference(
    declared: Mapping[str, Any], said: Mapping[str, Any], at: str, returned: bool
) -> Optional[str]:
    """Where *declared* cannot be true when *said* is, or None."""
    kind, hint = declared.get("kind"), said.get("kind")
    if kind in _SAYS_NOTHING or hint in _SAYS_NOTHING:
        return None
    if kind != hint:
        if kind in _ALSO.get(str(hint), ()):
            return None
        return f"{at} is {kind} in interface, and {hint} in the hint"
    if kind == "array":
        return _difference(declared.get("items") or {}, said["items"], f"an item of {at}", returned)
    if kind == "map":
        return _difference(
            declared.get("values") or {}, said["values"], f"a value of {at}", returned
        )
    if kind == "record":
        return _record_difference(declared, said, at, returned)
    return None


def _record_difference(
    declared: Mapping[str, Any], said: Mapping[str, Any], at: str, returned: bool
) -> Optional[str]:
    fields = {field["name"]: field for field in declared.get("fields") or ()}
    hints = {field["name"]: field for field in said["fields"]}
    for name, field in hints.items():
        if name in fields:
            found = _difference(fields[name].get("type") or {}, field["type"], repr(name), returned)
            if found:
                return found
        elif field["required"] and declared.get("additional_fields") is False:
            return f"{at} has {name!r} in the hint, and interface allows no such field"
    if returned:  # a function may ignore a field that it gets, but not one that it owes
        for name, field in fields.items():
            if field.get("required") and name not in hints:
                return f"{at} has to have {name!r}, which the hint does not have"
    return None

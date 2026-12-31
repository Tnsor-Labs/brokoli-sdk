"""A ``@task`` as a ``task`` node: its interface and its bundle.

A ``code`` node is a script with one input and one output, both of them rows. A
``task`` node (ADR-033) is a function in a bundle, with an interface that names
what goes in and what comes out. Several inputs, several outputs, and outputs
other than rows need one.

The module ``brokoli_entry`` of the bundle has the source of the task, or imports
it with ``package="bundle"``, and ``brokoli_task``, which the server calls with
the inputs and the parameters by name.
"""

from __future__ import annotations

import hashlib
import inspect
import re
import types
import typing
from typing import Any, Callable, Collection, Mapping, Optional, Sequence, Union

from brokoli.exceptions import PipelineError
from brokoli.interface_inference import (
    INTERFACE_CONTRACT,
    SCALAR_KINDS,
    dataset_port,
    portable_type,
    resolved_hints,
    takes_table,
)
from brokoli.ir import canonical_json
from brokoli.taskbundle import (
    TaskBundle,
    build_digest,
    digest_bytes,
    project_files,
    seal,
    source_digest,
)
from brokoli.typed_values import _bk_typed, converted_types

FORMAT = "brokoli.task-bundle/v2"

# The ports of a step that names none (ADR-032 section 6).
INPUT = "input"
RESULT = "result"

Outputs = Union[Sequence[str], Mapping[str, Any]]

# ``X | None`` is of another type than ``Optional[X]`` before Python 3.14.
_UNIONS = (Union, getattr(types, "UnionType", Union))
_PORT_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_UNKNOWN_ROWS = {"kind": "dataset", "row": {"kind": "unknown"}}

_ENTRY = "brokoli_entry"
_SYMBOL = "brokoli_task"


def _rows_port(annotation: Any, context: str) -> dict[str, Any]:
    return {"value": dataset_port(annotation, context) or dict(_UNKNOWN_ROWS)}


def output_ports(outputs: Outputs, task: str) -> dict[str, dict[str, Any]]:
    """The ports of ``@task(outputs=...)``: names, or a type for each name."""
    if isinstance(outputs, (str, bytes)) or not isinstance(outputs, (Mapping, Sequence)):
        raise PipelineError(
            f"@task {task!r}: outputs must be a list of names, or a dict with a type "
            f"for each name, got {outputs!r}"
        )
    if not outputs or len(set(outputs)) != len(outputs):
        raise PipelineError(f"@task {task!r}: outputs needs one or more different names")
    typed = outputs if isinstance(outputs, Mapping) else dict.fromkeys(outputs, list)
    ports = {}
    for name, annotation in typed.items():
        if not isinstance(name, str) or not _PORT_NAME.fullmatch(name):
            raise PipelineError(
                f"@task {task!r}: {name!r} cannot be the name of an output. A name has "
                "letters, digits and _, and does not start with a digit"
            )
        ports[name] = _output_port(annotation, f"{task}, output {name!r}")
    return ports


def _output_port(annotation: Any, context: str) -> dict[str, Any]:
    if isinstance(annotation, Mapping):
        return {"value": dict(annotation)}
    args = typing.get_args(annotation)
    if typing.get_origin(annotation) in _UNIONS and len(args) == 2 and type(None) in args:
        (given,) = (arg for arg in args if arg is not type(None))
        return {**_output_port(given, context), "cardinality": "optional"}
    if annotation is bytes:
        return {"value": {"kind": "artifact"}}
    if annotation is list or typing.get_origin(annotation) is list:
        return _rows_port(annotation, context)
    scalar = portable_type(annotation, context)
    if scalar is None:
        raise PipelineError(
            f"@task {context}: {annotation!r} is not a type of an output. Use list or "
            "list[Row] for rows, bytes for a file, or a type of one value, such as int"
        )
    return {"value": {"kind": "scalar", "type": scalar}}


def input_ports(
    func: Callable, inputs: Mapping[str, str], values: Mapping[str, Any]
) -> dict[str, dict[str, Any]]:
    """The ports of *inputs*, which has the port of each argument of *func*.
    *values* has what goes into an argument that gets no rows but one value or
    a file, as the task that returns it declares it."""
    hints = resolved_hints(func)
    arguments = inspect.signature(func).parameters
    ports: dict[str, dict[str, Any]] = {}
    for argument, port in inputs.items():
        if argument in values:
            ports[port] = {"value": dict(values[argument])}
        else:
            ports[port] = _rows_port(
                hints.get(argument, inspect.Signature.empty), f"{func.__qualname__}({argument})"
            )
        if arguments[argument].default is not inspect.Parameter.empty:
            ports[port]["cardinality"] = "optional"
    return ports


def task_interface(
    func: Callable,
    inputs: Mapping[str, str],
    outputs: Optional[Mapping[str, Any]],
    values: Mapping[str, Any],
) -> dict[str, Any]:
    if outputs is None:
        returned = resolved_hints(func).get("return")
        if returned is bytes or returned in SCALAR_KINDS:
            outputs = {RESULT: _output_port(returned, func.__qualname__)}
        else:  # rows, or what becomes rows: a frame, a TaskResult
            outputs = {RESULT: _rows_port(returned, f"{func.__qualname__} return")}
    return {
        "contract": INTERFACE_CONTRACT,
        "inputs": input_ports(func, inputs, values),
        "outputs": dict(outputs),
    }


def interface_digest(interface: Mapping[str, Any]) -> str:
    """The semantic digest of an interface (task-interface-canonicalization.md
    section 5): the order of a record's fields is not part of it."""

    def in_order(value: Any) -> Any:
        if isinstance(value, Mapping):
            out = {key: in_order(item) for key, item in value.items()}
            if out.get("kind") == "record" and isinstance(out.get("fields"), list):
                out["fields"].sort(key=lambda field: field["name"].encode("utf-8"))
            return out
        if isinstance(value, (list, tuple)):
            return [in_order(item) for item in value]
        return value

    return digest_bytes(canonical_json(in_order(interface)).encode("utf-8"))


def _bk_rows(value, table):  # type: ignore[no-untyped-def]
    """What a task returns for rows, as the server takes it."""
    import importlib.util
    import sys

    if hasattr(value, "to_rows"):  # a TaskResult
        for line in getattr(value, "warnings", []):
            print(f"WARNING: {line}", file=sys.stderr)
        for line in getattr(value, "errors", []):
            print(f"ERROR: {line}", file=sys.stderr)
        return value.to_rows()
    if hasattr(value, "__arrow_c_stream__"):
        # A pandas frame that came of rows goes back as rows, as it does from
        # a code node. A server from before tables has none of its module.
        if table or not type(value).__module__.startswith("pandas"):
            if importlib.util.find_spec("brokoli_tables") is not None:
                return value
    if hasattr(value, "to_dicts"):  # polars
        return value.to_dicts()
    if hasattr(value, "to_pylist"):  # pyarrow
        return value.to_pylist()
    if hasattr(value, "to_dict") and hasattr(value, "columns"):  # pandas
        return value.to_dict("records")
    if isinstance(value, dict) and "rows" in value:
        return _bk_rows(value["rows"], table)
    return value


def _bk_value(rows):  # type: ignore[no-untyped-def]
    """The value that the server sends as the only row, or None without one."""
    rows = rows.to_pylist() if hasattr(rows, "to_pylist") else rows
    return rows[0] if rows else None


def _bk_run(func, given, task):  # type: ignore[no-untyped-def]
    """Call the task with what the server gives it, by the name of each port
    and parameter. Another step's parameters are among them, and left out."""
    arguments = {name: given[port] for name, port in task["inputs"].items() if port in given}
    for name, kind in task["values"].items():
        if name in arguments:
            row = _bk_value(arguments[name])
            # A file is described by several columns, and a value has its own.
            arguments[name] = next(iter(row.values())) if row and kind == "scalar" else row
    for name in task["parameters"]:
        if name in given:
            declared = task["types"].get(name)
            arguments[name] = _bk_typed(given[name], declared) if declared else given[name]
    positional = [arguments.pop(name) for name in task["positional"] if name in arguments]
    inputs = list(task["inputs"].values())
    returned = func(*positional, **arguments)
    rows, table = task["rows"], task["table"]
    if not task["named"]:
        if returned is None and rows and len(inputs) < 2:  # the input is the output
            returned = given.get(inputs[0], []) if inputs else []
        return _bk_rows(returned, table) if rows else returned
    if not isinstance(returned, dict):
        return returned  # the server refuses it, and says which outputs it expects
    return {
        name: _bk_rows(value, table) if name in rows else value
        for name, value in returned.items()
        if value is not None or name not in task["optional"]
    }


def entry_source(
    func: Callable,
    source: str,
    inputs: Mapping[str, str],
    interface: Mapping[str, Any],
    parameters: Mapping[str, Mapping[str, Any]],
) -> str:
    """The module that the server calls: *source*, which defines or imports
    *func*, and what is above, which uses nothing else from this module."""
    arguments = inspect.signature(func).parameters.values()
    outputs = interface["outputs"]
    kinds = {n: interface["inputs"][port]["value"].get("kind") for n, port in inputs.items()}
    values = {name: kind for name, kind in kinds.items() if kind in ("scalar", "artifact")}
    task = {
        "inputs": dict(inputs),
        "values": values,
        "parameters": sorted(parameters),
        "types": converted_types(parameters),
        "positional": [p.name for p in arguments if p.kind == p.POSITIONAL_ONLY],
        "named": set(outputs) != {RESULT},
        "rows": [name for name, port in outputs.items() if port["value"].get("kind") == "dataset"],
        "optional": [
            name for name, port in outputs.items() if port.get("cardinality") == "optional"
        ],
        "table": takes_tables(func, inputs.keys() - values),
    }
    helpers = [inspect.getsource(helper) for helper in (_bk_typed, _bk_rows, _bk_value, _bk_run)]
    call = f"def {_SYMBOL}(**given):\n    return _bk_run({func.__name__}, given, {task!r})\n"
    return "\n\n".join([source.rstrip("\n") + "\n", *helpers, call])


def takes_tables(func: Callable, arguments: Collection[str]) -> bool:
    """Whether *func* gets its inputs as tables: all of them or none."""
    tables = [name for name in arguments if takes_table(func, name)]
    if tables and len(tables) != len(arguments):
        rows = ", ".join(name for name in arguments if name not in tables)
        raise PipelineError(
            f"Task {func.__qualname__!r} takes {', '.join(tables)} as a pyarrow.Table and {rows} "
            "as rows. The inputs of one task are all tables or all rows."
        )
    return bool(tables)


def bundle_of(
    func: Callable,
    task_name: str,
    package: str,
    interface: Mapping[str, Any],
    inputs: Mapping[str, str],
    parameters: Mapping[str, Mapping[str, Any]],
) -> TaskBundle:
    """The bundle of a task: the source of *func* and what it needs, and the
    module that the server calls. *inputs* has the port of each argument."""
    from brokoli.pipeline import _package_task_source

    files: dict[str, str] = {}
    if package == "bundle":
        files, module = project_files(func)
        source = f"from {module} import {func.__name__}"
    else:
        source, _ = _package_task_source(func, package)
    entry = entry_source(func, source, inputs, interface, parameters)
    files = {**files, f"{_ENTRY}.py": entry}
    digest = source_digest(files)
    manifest = {
        "format": FORMAT,
        "name": task_name,
        "interface_digest": interface_digest(interface),
        "source_digest": digest,
        "build": {"builder": build_digest(FORMAT)},
        "payloads": [
            {
                "id": "python",
                "runtime": "python",
                "os": "any",
                "arch": "any",
                "entrypoint": {"module": _ENTRY, "symbol": _SYMBOL},
                # Its retries are the ones that the step asks for, as in a
                # code node. The other two classes forbid or condition them.
                "effects": "pure",
                "payload_digest": digest,
            }
        ],
        "files": [_file_entry(path, files[path].encode("utf-8")) for path in sorted(files)],
    }
    return seal(files, f"{_ENTRY}.py", task_name, manifest)


def _file_entry(path: str, body: bytes) -> dict[str, Any]:
    return {"path": path, "size": len(body), "sha256": hashlib.sha256(body).hexdigest()}

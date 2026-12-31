"""Pipeline definition and DAG builder."""

from __future__ import annotations

import ast
import builtins
import contextvars
import copy
import sys
from contextlib import contextmanager
import inspect
import json
import re
import textwrap
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Iterable,
    Iterator,
    Literal,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
)

from brokoli import tasknode
from brokoli.dependencies import Dependency, compile_dependencies
from brokoli.exceptions import PipelineError
from brokoli.interface_check import check_hints
from brokoli.interface_inference import UNKNOWN_INTERFACE, has_rows_argument
from brokoli.mapping import Map, prepare_map
from brokoli.resources import ResourceRef
from brokoli.result import TaskResult
from brokoli.sentinel import UNSET
from brokoli.server_source import ServerSource, task_result_source
from brokoli.typed_values import typed_arguments_source

if TYPE_CHECKING:
    from brokoli.interface_inference import InferredInterface

# --- Layout constants ---
LAYOUT_X_GAP: int = 280
LAYOUT_Y_GAP: int = 100
LAYOUT_X_ORIGIN: int = 50
LAYOUT_Y_CENTER: int = 200
LAYOUT_Y_MIN: int = 50

# --- IR version ---
# Bumped whenever the shape of the serialized pipeline JSON changes in a
# way consumers (the Go backend, the UI) need to know about -- e.g. the
# addition of the ``capabilities`` field on nodes.
IR_VERSION: str = "2.0"
CONDITIONAL_ROUTING_IR_VERSION: str = "2.1"
# First IR version whose nodes/pipeline may carry an ADR-032 'interface'/
# 'parameters' object (rollout step 3). Only emitted when a @task's
# inferred or explicit interface, or an inferred pipeline parameter,
# actually exists -- an untyped pipeline still compiles to 2.0/2.1.
TASK_INTERFACE_IR_VERSION: str = "2.2"
# First IR version that may carry a ``group`` node -- a named subgraph with
# a ``map`` block, run once per item of its upstream collection and combined
# by ``collect`` (ADR-050 phase 2). Only emitted when the pipeline actually
# holds a group; a pipeline without one still compiles to 2.0/2.1/2.2.
MAPPED_GROUPS_IR_VERSION: str = "2.3"

# --- Capability model ---
#
# Every node carries a ``capabilities`` list describing the role it plays
# in the DAG, independent of its literal ``type`` string. Code that needs
# to answer a question like "is this a source" should check capability
# membership (``"source" in node["capabilities"]``) rather than hardcoding
# a list of type strings -- that keeps decorator-based nodes (which are
# always registered with the literal type ``"code"``) and any future
# built-in node types correctly included without further edits.
#
# This is the single source of truth for the type -> capabilities mapping;
# nothing else in the SDK should hardcode this list.
NODE_TYPE_CAPABILITIES: dict[str, list[str]] = {
    "source_file": ["source", "dataset-output"],
    "source_api": ["source", "dataset-output"],
    "source_db": ["source", "dataset-output"],
    # dbt/migrate produce a dataset for downstream nodes to consume, same
    # as the Go backend's validator already treats them.
    "dbt": ["source", "dataset-output"],
    "migrate": ["source", "dataset-output"],
    "sink_db": ["sink"],
    "sink_file": ["sink"],
    "sink_api": ["sink"],
    # -- Typed dataset/collection refs (brokoli-sdk#2) --
    #
    # "union" is a dedicated node type (a dataset-manifest-combination
    # node -- see union()/CollectionRef.collect() below) rather than a
    # chain of individual merge edges. "dataset_map"/"dataset_filter" are
    # partition-transform nodes on DatasetRef, deliberately a different
    # node *type* from the "code" type the @map/@filter decorators
    # register, so the two don't look interchangeable in serialized JSON.
    "union": ["compute", "dataset-output"],
    "dataset_map": ["compute", "dataset-output"],
    "dataset_filter": ["compute", "dataset-output"],
    "project": ["compute", "dataset-output"],
    "aggregate": ["compute", "dataset-output"],
    "filter": ["compute", "dataset-output"],
    "bash": ["compute"],
    "contract_gate": ["compute"],
    # A wait passes its input through once its condition holds.
    "wait": ["compute", "dataset-output"],
    # A mapped group computes a dataset (its per-item outputs combined by
    # collect), so it carries the same role as any other compute+output node
    # (ADR-050 phase 2). "none" still yields a dataset-output port (empty),
    # so the capability holds regardless of collect mode.
    "group": ["compute", "dataset-output"],
    "apply_pipelines": ["compute", "dataset-output"],
    "call": ["source", "dataset-output"],
}
# Every node type of the server itself. Any other is a plugin's.
NODE_TYPES = frozenset(NODE_TYPE_CAPABILITIES) | {
    "code",
    "condition",
    "join",
    "notify",
    "quality_check",
    "sql_generate",
    "task",
    "transform",
}
DEFAULT_CAPABILITIES: tuple[str, ...] = ("compute",)


def task_wrapper(func_source: str, func_name: str, typed_arguments: str, rows: bool) -> str:
    """The script that calls a task's function, with its rows if it takes any,
    and gives back what it returns."""
    return TASK_WRAPPER_TEMPLATE.format(
        func_source=func_source,
        func_name=func_name,
        typed_arguments=typed_arguments,
        first_name=1 if rows else 0,
        rows="rows, " if rows else "",
    )


def text_params(params: "dict[str, Any] | None") -> dict[str, str]:
    """``params`` as the text that ``${param.name}`` reads."""
    return {
        k: v.ir_value()
        if isinstance(v, ResourceRef)
        else v
        if isinstance(v, str)
        else json.dumps(v, default=str)
        for k, v in (params or {}).items()
    }


def _capabilities_for(node_type: str) -> list[str]:
    """Return the default capabilities for *node_type* (a defensive copy).

    Decorator-based nodes (``@source``, ``@sink``, ...) are always
    registered with the literal type ``"code"``, so they pass an explicit
    ``capabilities`` override to :meth:`Pipeline._add_node` instead of
    relying on this lookup.
    """
    return list(NODE_TYPE_CAPABILITIES.get(node_type, DEFAULT_CAPABILITIES))


# --- Code-gen templates ---

TASK_WRAPPER_TEMPLATE: str = textwrap.dedent("""\
    {func_source}

    # Auto-generated: call task function and capture output.
    #
    # ADR-032 section 7 declared parameters arrive in the `parameters`
    # binding the server provides (distinct from `params`, which is the
    # legacy untyped string map). Only names this function actually
    # accepts are passed, and only when the run supplied them, so
    # anything unsupplied still falls back to the function's own default.
    #
    # globals().get rather than a bare reference: a pipeline deployed
    # against a server that predates the binding must not NameError. The
    # SDK refuses that deploy up front (the task-parameters-v1 gate in
    # brokoli.compatibility), so this is the belt to that braces -- it
    # covers a server downgraded after deployment.
    #
    # A large input is not a list: the server hands it over as a view that
    # reads the rows from disk. The task may return that view, so it counts
    # as rows wherever a list does. Its first row is read by iterating:
    # indexing it would load the whole input into memory.
    import inspect as _bk_inspect
    _bk_rows_types = (list, type(rows))
    # A server that keeps an Arrow table names the file for it. A pandas frame
    # that came of rows goes back as rows, and one that came of a table does not.
    _bk_is_table = lambda _t: (
        bool(globals().get("_output_table"))
        and hasattr(_t, "__arrow_c_stream__")
        and (hasattr(rows, "__arrow_c_stream__") or not type(_t).__module__.startswith("pandas"))
    )
    _bk_supplied = globals().get("parameters") or {{}}
    {typed_arguments}_bk_names = list(_bk_inspect.signature({func_name}).parameters)[{first_name}:]
    _task_result = {func_name}(
        {rows}**{{_k: _bk_supplied[_k] for _k in _bk_names if _k in _bk_supplied}}
    )
    if hasattr(_task_result, 'to_rows'):
        # TaskResult object
        _rows = _task_result.to_rows()
        output_data = {{"columns": list(next(iter(_rows), {{}})), "rows": _rows}}
        # Log warnings/errors via stderr
        import sys
        for w in getattr(_task_result, 'warnings', []):
            print(f"#WARNING: {{w}}", file=sys.stderr)
        for e in getattr(_task_result, 'errors', []):
            print(f"#ERROR: {{e}}", file=sys.stderr)
    elif _task_result is None:
        # Documented passthrough: the task changed rows in place or has
        # nothing new to emit, so the node's input becomes its output.
        output_data = {{"columns": columns, "rows": rows}}
    elif _bk_is_table(_task_result):
        output_data = _task_result
    elif hasattr(_task_result, 'to_dicts') and hasattr(_task_result, 'columns'):
        # A polars DataFrame, on a server without tables.
        output_data = {{"columns": list(_task_result.columns), "rows": _task_result.to_dicts()}}
    elif hasattr(_task_result, 'to_dict') and hasattr(_task_result, 'columns'):
        # A pandas-style DataFrame.
        output_data = {{"columns": list(_task_result.columns), "rows": _task_result.to_dict("records")}}
    elif hasattr(_task_result, 'to_pylist') and hasattr(_task_result, 'column_names'):
        # A pyarrow.Table, on a server without tables.
        output_data = {{"columns": _task_result.column_names, "rows": _task_result.to_pylist()}}
    elif isinstance(_task_result, dict) and _bk_is_table(_task_result.get("rows")):
        output_data = _task_result
    elif isinstance(_task_result, dict) and "rows" in _task_result:
        # The task built the code node's own {{"columns", "rows"}} output itself.
        _bk_out_rows = _task_result.get("rows")
        if not isinstance(_bk_out_rows, _bk_rows_types):
            raise TypeError(
                "task returned a dict whose 'rows' is %s, not a list of row dicts"
                % type(_bk_out_rows).__name__
            )
        output_data = {{
            "columns": _task_result.get("columns")
            or list(next(iter(_bk_out_rows), {{}})),
            "rows": _bk_out_rows,
        }}
    elif isinstance(_task_result, _bk_rows_types):
        # The server's view holds row dicts by construction.
        if not isinstance(_task_result, list) or all(
            isinstance(_bk_r, dict) for _bk_r in _task_result
        ):
            output_data = {{
                "columns": list(next(iter(_task_result), {{}})) or columns,
                "rows": _task_result,
            }}
        else:
            raise TypeError(
                "task returned a list whose items are not all row dicts; return a list "
                "of dicts, a TaskResult, a DataFrame, a pyarrow.Table, a {{'columns': ..., 'rows': ...}} "
                "dict, or None to pass the input through"
            )
    else:
        raise TypeError(
            "task returned %s, which is not rows; return a list of dicts, a TaskResult, "
            "a DataFrame, a pyarrow.Table, a {{'columns': ..., 'rows': ...}} dict, or None "
            "to pass the input through" % type(_task_result).__name__
        )
""")


CONDITION_WRAPPER_TEMPLATE: str = textwrap.dedent("""\
    {func_source}

    # Auto-generated: evaluate condition function
    _cond_result = {func_name}(rows)
    if _cond_result:
        output_data = {{"columns": columns, "rows": rows}}
    else:
        output_data = {{"columns": columns, "rows": []}}
""")


SOURCE_WRAPPER_TEMPLATE: str = textwrap.dedent("""\
    {func_source}

    # Auto-generated: call source function and capture output
    _source_result = {func_name}()
    if isinstance(_source_result, list) and _source_result and isinstance(_source_result[0], dict):
        output_data = {{"columns": list(_source_result[0].keys()), "rows": _source_result}}
    elif hasattr(_source_result, 'to_dict'):
        output_data = {{"columns": list(_source_result.columns), "rows": _source_result.to_dict("records")}}
    elif hasattr(_source_result, 'to_rows'):
        _rows = _source_result.to_rows()
        output_data = {{"columns": list(next(iter(_rows), {{}})), "rows": _rows}}
    else:
        output_data = {{"columns": [], "rows": _source_result if isinstance(_source_result, list) else []}}
""")


SINK_WRAPPER_TEMPLATE: str = textwrap.dedent("""\
    {func_source}

    # Auto-generated: call sink function with input rows
    {func_name}(rows)
    # Pass-through: sinks forward data unchanged
    output_data = {{"columns": columns, "rows": rows}}
""")


FILTER_WRAPPER_TEMPLATE: str = textwrap.dedent("""\
    {func_source}

    # Auto-generated: apply filter predicate to each row
    output_data = {{"columns": columns, "rows": [r for r in rows if {func_name}(r)]}}
""")


MAP_WRAPPER_TEMPLATE: str = textwrap.dedent("""\
    {func_source}

    # Auto-generated: apply map function to each row
    _mapped = [{func_name}(r) for r in rows]
    if _mapped and isinstance(_mapped[0], dict):
        output_data = {{"columns": list(_mapped[0].keys()), "rows": _mapped}}
    else:
        output_data = {{"columns": columns, "rows": _mapped}}
""")


VALIDATE_WRAPPER_TEMPLATE: str = textwrap.dedent("""\
    {func_source}

    # Auto-generated: call validate function and check result
    import sys
    _valid_result = {func_name}(rows)
    if isinstance(_valid_result, tuple):
        _passed, _message = _valid_result
    else:
        _passed, _message = bool(_valid_result), ""
    if not _passed:
        print(f"#VALIDATION_FAILED: {{_message}}", file=sys.stderr)
        {on_failure_action}
    else:
        if _message:
            print(f"#VALIDATION_OK: {{_message}}", file=sys.stderr)
    output_data = {{"columns": columns, "rows": rows}}
""")


SENSOR_WRAPPER_TEMPLATE: str = textwrap.dedent("""\
    {func_source}

    # Auto-generated: poll sensor until ready
    import time
    _poll_interval = {poll_interval}
    _timeout = {timeout}
    _start = time.time()
    while True:
        if {func_name}():
            break
        if _timeout is not None and time.time() - _start > _timeout:
            raise TimeoutError("Sensor '{func_name}' timed out after {{_timeout}}s")
        time.sleep(_poll_interval)
    output_data = {{"columns": columns, "rows": rows}}
""")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_id(name: str) -> str:
    """Return the deterministic canonical ID base for a display name."""
    clean = name.lower().replace(" ", "_")
    clean = "".join(c for c in clean if c.isalnum() or c == "_")
    return clean[:20] or "node"


_NODE_KEY_PATTERN = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")


def _decorator_refs(func: Callable) -> list[str]:
    """Root names referenced by *func*'s decorator lines (``@functools.
    lru_cache(...)`` -> ``functools``), which live outside the function's
    code object and so never appear in co_names.
    """
    try:
        source = textwrap.dedent(inspect.getsource(func))
        tree = ast.parse(source)
    except (OSError, TypeError, SyntaxError):
        return []
    if not tree.body or not isinstance(tree.body[0], (ast.FunctionDef, ast.AsyncFunctionDef)):
        return []
    names: list[str] = []
    for dec in tree.body[0].decorator_list:
        node = dec
        while isinstance(node, ast.Call):
            node = node.func
        while isinstance(node, ast.Attribute):
            node = node.value
        if isinstance(node, ast.Name) and not hasattr(builtins, node.id):
            names.append(node.id)
    return names


def _default_refs(func: Callable) -> list[str]:
    """Names that *func*'s default values refer to (``day=date(2026, 1, 1)`` ->
    ``date``). They are evaluated where the ``def`` stands, not in the
    function's code object, so they never appear in co_names either.
    """
    try:
        tree = ast.parse(textwrap.dedent(inspect.getsource(func)))
    except (OSError, TypeError, SyntaxError):
        return []
    if not tree.body or not isinstance(tree.body[0], (ast.FunctionDef, ast.AsyncFunctionDef)):
        return []
    args = tree.body[0].args
    names: list[str] = []
    for default in [*args.defaults, *args.kw_defaults]:
        if default is None:  # a keyword-only argument without a default
            continue
        nodes = list(ast.walk(default))
        # The names a lambda or a comprehension binds are its own.
        bound = {n.id for n in nodes if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
        bound |= {n.arg for n in nodes if isinstance(n, ast.arg)}
        names.extend(
            n.id
            for n in nodes
            if isinstance(n, ast.Name) and n.id not in bound and not hasattr(builtins, n.id)
        )
    return names


def _has_annotations(source: str) -> bool:
    """Whether a function in *source* has a type in its signature."""
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return False
    return any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and (
            node.returns is not None
            or any(
                isinstance(arg, ast.arg) and arg.annotation is not None
                for arg in ast.walk(node.args)
            )
        )
        for node in ast.walk(tree)
    )


def _extract_func_source(
    func: Callable, allow_freevars: bool = False, keep_decorators: bool = False
) -> str:
    """Return the dedented source of *func*, stripping any decorator lines.

    Rejects shapes the extraction below cannot represent, instead of
    emitting a script that silently omits them: the scan captures from the
    first ``def `` line, so an ``async def`` never matches and a lambda has
    no ``def`` line at all -- both used to produce a deployed script with
    no function in it, which only failed remotely. Closure variables are
    likewise rejected unless the caller has already materialized them into
    the deployed scope (``allow_freevars=True`` -- only @task auto
    packaging does this, via ``_capture_closure``).
    """
    if inspect.iscoroutinefunction(func):
        raise PipelineError(
            f"{func.__qualname__!r} is an async function. Deployed task "
            "scripts run under a plain synchronous entrypoint, so async "
            "functions are not supported -- define it with `def` and do any "
            "awaiting inside (e.g. `asyncio.run(...)`)."
        )
    if func.__name__ == "<lambda>":
        raise PipelineError(
            "Lambdas cannot be deployed: their source cannot be extracted "
            "as a standalone function. Define a named function with `def` "
            "instead."
        )
    if func.__code__.co_freevars and not allow_freevars:
        names = ", ".join(sorted(func.__code__.co_freevars))
        raise PipelineError(
            f"{func.__qualname__!r} closes over {names} from an enclosing "
            "scope, which a deployed script can't carry. Move the value to "
            "module level or pass it through the data instead. (@task with "
            'package="auto" captures JSON-serializable closure values '
            "automatically; the other decorators do not.)"
        )

    source = inspect.getsource(func)

    if keep_decorators:
        # Auto-included helpers keep their decorator lines (getsource
        # starts at the first decorator) -- stripping them silently
        # changed helper behavior (@lru_cache stopped caching). The main
        # task function must NOT take this path: its decorator is the SDK
        # decorator itself, which doesn't exist remotely.
        return textwrap.dedent(source)

    lines = source.split("\n")

    # Skip everything before the first `def` line (decorators, blank lines).
    func_lines: list[str] = []
    found_def = False
    for line in lines:
        if not found_def and line.strip().startswith("def "):
            found_def = True
        if found_def:
            func_lines.append(line)

    return textwrap.dedent("\n".join(func_lines))


# ---------------------------------------------------------------------------
# Task module packaging (brokoli-sdk#3)
# ---------------------------------------------------------------------------
#
# ``_extract_func_source`` (above) captures only the isolated function body,
# which silently drops any module-level constant, helper function, or import
# a task's body references -- the task deploys fine locally (since
# ``inspect.getsource`` only needs the function itself) but fails *remotely*
# with a ``NameError``, because the remote execution namespace never saw
# those module-level names.
#
# The functions below fix that for ``@task`` specifically (see
# ``_TaskWrapper``) in two modes, selected via ``@task(package=...)``:
#
# - ``"auto"`` (default): inspect the task function's bytecode for names it
#   references but doesn't define itself, resolve each one against the
#   function's ``__globals__``, and either (a) auto-include it -- inlining
#   JSON-serializable constants and same-module helper functions
#   (recursively), and re-emitting the module's top-level import statement
#   for imported names -- or (b) fail *locally*, at pipeline-build time,
#   naming exactly what couldn't be included. A task with no such
#   references behaves byte-for-byte as before -- this mode is a strict
#   superset of the old isolated-function behavior.
# - ``"module"``: an explicit escape hatch that skips auto-detection
#   entirely and deploys the task's *entire* containing module source
#   verbatim. Heavier than "auto" (the whole file ships, including any
#   unrelated top-level code -- e.g. pipeline-construction code that lives
#   in the same file) but always works, for cases auto-detection can't
#   handle (e.g. a legitimately whole helper module of dependencies).

_PACKAGE_MODES: tuple[str, ...] = ("auto", "module", "bundle")


def _is_json_serializable(value: Any) -> bool:
    """Best-effort check that *value* round-trips through ``json.dumps``.

    ``allow_nan=False`` matters: by default ``json.dumps`` accepts
    ``float('inf')``/``float('nan')``, but those values are later emitted
    into the deployed script with ``repr()`` -- producing bare ``inf`` /
    ``nan``, which are not valid Python literals and only fail remotely.
    Rejecting them here routes the constant into the existing
    names-the-symbol packaging error instead.
    """
    try:
        json.dumps(value, allow_nan=False)
    except (TypeError, ValueError, RecursionError):
        return False
    return True


def _referenced_names(code: Any) -> set[str]:
    """All names *code* looks up by name (``LOAD_GLOBAL``/``LOAD_ATTR``/etc,
    i.e. ``co_names``), including names referenced only inside nested code
    objects (nested ``def``s, lambdas, comprehensions).

    Comprehensions get their own nested code object on Python < 3.12 and
    are inlined into the parent's code object from 3.12 on (PEP 709) --
    recursing into ``co_consts`` for nested code objects handles both.
    """
    names: set[str] = set(code.co_names)
    for const in code.co_consts:
        if isinstance(const, type(code)):
            names |= _referenced_names(const)
    return names


def _external_refs(func: Callable) -> list[str]:
    """Names *func* (transitively, including nested scopes) references that
    aren't its own parameters/locals/cellvars and aren't builtins -- i.e.
    names that can only resolve via ``func.__globals__`` at call time.
    """
    code = func.__code__
    local = set(code.co_varnames) | set(code.co_cellvars)
    out = []
    for name in sorted(_referenced_names(code)):
        if name in local or hasattr(builtins, name):
            continue
        out.append(name)
    return out


def _module_top_level_imports(module: Any) -> tuple[dict[str, str], set[str]]:
    """Map each name bound by a top-level ``import``/``from ... import`` in
    *module* to the exact source text of the statement that binds it, so
    only the imports a task actually needs can be selectively re-emitted.

    Returns ``(bindings, relative)`` -- names in *relative* are bound by a
    relative import (``from .helpers import x``), whose statement text
    cannot run in a deployed standalone script (no parent package there).
    They are tracked separately so packaging can fail naming them instead
    of re-emitting a guaranteed remote ``ImportError``.
    """
    if module is None:
        return {}, set()
    try:
        source = inspect.getsource(module)
        tree = ast.parse(source)
    except (OSError, TypeError, SyntaxError):
        return {}, set()
    lines = source.splitlines()
    bindings: dict[str, str] = {}
    relative: set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            start = node.lineno
            end = getattr(node, "end_lineno", node.lineno)
            stmt = "\n".join(lines[start - 1 : end])
            is_relative = isinstance(node, ast.ImportFrom) and node.level > 0
            for alias in node.names:
                bound = alias.asname or alias.name.split(".")[0]
                if is_relative:
                    relative.add(bound)
                else:
                    bindings[bound] = stmt
    return bindings, relative


def _top_level_names(source: str) -> list[str]:
    """All names bound at the top level of *source* (defs, classes, assignments,
    imports) -- used to describe what ``package="module"`` mode included.
    """
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return []
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    names.add(target.id)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names.add(node.target.id)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                names.add(alias.asname or alias.name.split(".")[0])
    return sorted(names)


def _as_same_module_function(value: Any, module: Any) -> Optional[Callable]:
    """Resolve *value* to an includable same-module function, or None.

    Decorators like ``functools.lru_cache`` replace the function with a
    wrapper object that fails ``inspect.isfunction`` -- but they set
    ``__wrapped__``, so unwrapping recovers the original ``def``, whose
    source (including its decorator lines) is what packaging re-emits.
    """
    if not callable(value):
        return None
    try:
        target = value if inspect.isfunction(value) else inspect.unwrap(value)
    except ValueError:  # wrapper chain contains a cycle
        return None
    if inspect.isfunction(target) and inspect.getmodule(target) is module:
        return target
    return None


def _capture_closure(
    func: Callable,
    module: Any,
    included_constants: dict[str, Any],
    included_functions: dict[str, Callable],
) -> list[str]:
    """Materialize *func*'s closure cells into the deployed scope.

    A task defined inside a factory (``def make(threshold): @task ...``)
    references enclosing-scope locals via free variables, which a
    re-emitted top-level ``def`` resolves as globals instead -- so any
    JSON-serializable cell value can be captured as a module-level
    constant in the script, frozen at serialization time (the same
    contract module constants already have). Module-level functions
    captured under their own name are included as helpers. Everything
    else is returned as an error name for the caller's names-the-symbol
    failure.
    """
    code = func.__code__
    if not code.co_freevars:
        return []
    cells = func.__closure__ or ()
    errors: list[str] = []
    for name, cell in zip(code.co_freevars, cells):
        try:
            value = cell.cell_contents
        except ValueError:  # cell not yet filled (still being defined)
            errors.append(name)
            continue
        helper = _as_same_module_function(value, module)
        if helper is not None and helper.__name__ == name:
            included_functions[name] = helper
            continue
        if _is_json_serializable(value):
            included_constants[name] = value
            continue
        errors.append(name)
    return errors


def _package_task_auto(func: Callable) -> tuple[str, list[str], list[str]]:
    """Auto-detect and inline module-level names *func* (transitively)
    references. Returns ``(source_text, included_names)``.

    Raises :class:`PipelineError` naming exactly which referenced names
    couldn't be safely auto-included (an imported module/class/instance
    used directly as a value, a bound method, etc.) -- this is a *local*,
    deploy-time failure, replacing what used to be a silent deploy that
    only failed remotely with a ``NameError``.
    """
    module = inspect.getmodule(func)
    module_globals = func.__globals__
    import_bindings, relative_imports = _module_top_level_imports(module)

    included_imports: dict[str, str] = {}
    included_constants: dict[str, Any] = {}
    included_functions: dict[str, Callable] = {}
    task_results: set[str] = set()  # the names it has in this module
    errors: list[str] = []

    errors.extend(_capture_closure(func, module, included_constants, included_functions))

    relative_errors: list[str] = []

    def visit(fn: Callable, with_decorators: bool = False) -> None:
        defaults = _default_refs(fn)
        names = [*_external_refs(fn), *defaults]
        if with_decorators:
            names.extend(_decorator_refs(fn))
        for name in names:
            if name in included_imports or name in included_constants or name in included_functions:
                continue
            if name in relative_imports:
                relative_errors.append(name)
                continue
            if module_globals.get(name) is TaskResult:
                task_results.add(name)
                continue
            if name in import_bindings:
                included_imports[name] = import_bindings[name]
                continue
            if name not in module_globals:
                # Not resolvable at module scope from here (e.g. a plain
                # attribute-access name that happens to share co_names, or
                # a name that's simply undefined -- not this pass's job to
                # invent a value for it). A default value is different: its
                # names are exact, so this one is local to an enclosing scope.
                if name in defaults:
                    errors.append(name)
                continue
            value = module_globals[name]
            if value is func:
                continue  # self-reference; already included as the main function
            helper = _as_same_module_function(value, module)
            if helper is not None:
                included_functions[name] = helper
                # Helpers keep their decorators, so their decorator names
                # need resolving too.
                visit(helper, with_decorators=True)
                continue
            if _is_json_serializable(value):
                included_constants[name] = value
                continue
            errors.append(name)

    # Closure-captured helper functions get the same transitive treatment
    # as helpers found by name reference.
    for captured in list(included_functions.values()):
        visit(captured, with_decorators=True)
    visit(func)

    if relative_errors:
        names = ", ".join(sorted(set(relative_errors)))
        raise PipelineError(
            f"@task {func.__qualname__!r} references {names}, bound by a "
            "relative import -- a deployed script runs standalone, with no "
            "parent package for the import to resolve against, so "
            "re-emitting it would only fail remotely. Use an absolute "
            "import instead."
        )
    if errors:
        names = ", ".join(sorted(set(errors)))
        raise PipelineError(
            f"@task {func.__qualname__!r} references or closes over "
            f"{names}, which can't be safely auto-included in its deployed "
            "package (not JSON-serializable data, a same-module helper "
            "function, or an imported name). Either remove the reference, "
            "move the value somewhere serializable, or use "
            '@task(package="module") to deploy the whole containing '
            "module instead."
        )

    parts: list[str] = []
    if task_results:
        # The server does not have this package.
        parts.append(task_result_source(task_results))
    for stmt in sorted(set(included_imports.values())):
        parts.append(stmt)
    if included_imports:
        parts.append("")
    for name in sorted(included_constants):
        parts.append(f"{name} = {included_constants[name]!r}")
    if included_constants:
        parts.append("")
    for name in included_functions:  # insertion order == dependency-visit order
        parts.append(_extract_func_source(included_functions[name], keep_decorators=True))
        parts.append("")
    # Free variables were materialized above (or errored); the re-emitted
    # top-level def resolves those names as globals against the captured
    # constants/helpers.
    parts.append(_extract_func_source(func, allow_freevars=True))

    included_names = sorted(
        set(included_imports) | set(included_constants) | set(included_functions) | task_results
    )
    requires = _external_import_roots(set(included_imports.values()))
    source = "\n".join(parts)
    if _has_annotations(source):
        # The types in a signature, such as a TypedDict for the rows, describe
        # the task to the server and are not part of the script. Without this
        # line, Python before 3.14 looks them up when it reaches the ``def``.
        source = "from __future__ import annotations\n" + source
    return source, included_names, requires


def _package_task_module(func: Callable) -> tuple[str, list[str], list[str]]:
    """Return the source of *func*'s containing module, without the statements
    that define a pipeline (:class:`~brokoli.server_source.ServerSource`).

    The explicit ``package="module"`` escape hatch -- broader/heavier than
    auto-detection (the whole file ships, not just what's referenced) but
    always works, for cases "auto" can't handle.
    """
    if func.__code__.co_freevars:
        names = ", ".join(sorted(func.__code__.co_freevars))
        raise PipelineError(
            f'@task(package="module") can\'t deploy {func.__qualname__!r}: '
            f"it closes over {names} from an enclosing scope, and module "
            "mode ships the file verbatim -- the deployed wrapper would "
            "call a function that only exists inside its factory. Use "
            'package="auto" (which captures JSON-serializable closure '
            "values) or move the task to module level."
        )
    module = inspect.getmodule(func)
    if module is None:
        raise PipelineError(
            f'@task(package="module"): can\'t locate the containing '
            f"module for {func.__qualname__!r} (it may have been defined "
            "dynamically, e.g. via exec()) -- module packaging needs a "
            "real source file."
        )
    try:
        source = inspect.getsource(module)
    except (OSError, TypeError) as exc:
        raise PipelineError(
            f'@task(package="module"): couldn\'t read source for module {module.__name__!r}: {exc}'
        ) from exc
    try:
        tree = ast.parse(source)
    except SyntaxError:
        tree = None
    if tree is not None:
        split = ServerSource(source)
        missing = split.missing(func.__name__)
        if missing:
            raise PipelineError(
                f'@task(package="module") can\'t deploy {func.__qualname__!r}: it uses '
                f"{', '.join(sorted(missing))}, which is part of the definition of the "
                "pipeline and does not exist when the task runs."
            )
        source = split.source
        for node in tree.body:
            if isinstance(node, ast.ImportFrom) and node.level > 0:
                raise PipelineError(
                    f'@task(package="module") can\'t deploy '
                    f"{func.__qualname__!r}: module {module.__name__!r} "
                    "uses a relative import, which cannot resolve in a "
                    "deployed standalone script (no parent package "
                    "there). Use absolute imports in modules you deploy."
                )
    bindings, _relative = _module_top_level_imports(module)
    requires = _external_import_roots(set(bindings.values()))
    return textwrap.dedent(source), _top_level_names(source), requires


def _external_import_roots(statements: Iterable[str]) -> list[str]:
    """Root module names of *statements* that aren't in the standard
    library -- dependency-declaration groundwork (brokoli-sdk#22 M3): the
    deployed script needs these importable on the host Python, and the
    package block should say so instead of leaving it to a remote
    ImportError. On interpreters without ``sys.stdlib_module_names``
    (< 3.10) the distinction can't be made cheaply, so nothing is listed.
    """
    stdlib = getattr(sys, "stdlib_module_names", None)
    if stdlib is None:
        return []
    roots: set[str] = set()
    for stmt in statements:
        try:
            tree = ast.parse(textwrap.dedent(stmt))
        except SyntaxError:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    roots.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
                roots.add(node.module.split(".")[0])
    return sorted(r for r in roots if r not in stdlib and r != "brokoli")


def _package_task_source(func: Callable, mode: str) -> tuple[str, Optional[dict[str, Any]]]:
    """Extract *func*'s deployable source per *mode* (``"auto"``/``"module"``).

    Returns ``(source_text, package_meta)``. *package_meta* is ``None`` when
    nothing beyond the isolated function itself was needed (mode "auto"
    with no external references) -- callers should omit the IR "package"
    block entirely in that case, so a task using none of this machinery
    serializes exactly as it did before this feature existed.
    """
    if mode not in _PACKAGE_MODES:
        raise PipelineError(f"@task(package={mode!r}): expected one of {_PACKAGE_MODES!r}")

    if mode == "module":
        source_text, included, requires = _package_task_module(func)
        package_meta = {
            "mode": "module",
            "included": included,
            "callable": f"{func.__module__}:{func.__qualname__}",
        }
        if requires:
            package_meta["requires_modules"] = requires
        return source_text, package_meta

    source_text, included, requires = _package_task_auto(func)
    if not included:
        return source_text, None
    package_meta = {
        "mode": "auto",
        "included": included,
        "callable": f"{func.__module__}:{func.__qualname__}",
    }
    if requires:
        package_meta["requires_modules"] = requires
    return source_text, package_meta


# ---------------------------------------------------------------------------
# Node references
# ---------------------------------------------------------------------------


class _Edge(NamedTuple):
    from_id: str
    to_id: str
    condition: Optional[bool] = None
    from_port: str = ""  # "" for the one result of a node
    to_port: str = ""  # "" for its one input

    def to_json(self) -> dict[str, Any]:
        edge: dict[str, Any] = {"from": self.from_id, "to": self.to_id}
        if self.condition is not None:
            edge["condition"] = self.condition
        if self.from_port:
            edge["from_port"] = self.from_port
        if self.to_port:
            edge["to_port"] = self.to_port
        return edge


class NodeRef:
    """An authoring-time reference to a node in the pipeline DAG.

    A ``NodeRef`` (and its typed subclasses :class:`ScalarRef`,
    :class:`ArtifactRef`, :class:`DatasetRef`, :class:`CollectionRef`) points
    at **another node's output** — something the pipeline *produces* — and is
    how you wire the graph: ``a >> b``, ``transform(input=a)``, ``a.map(...)``.
    The subclass reflects the shape of that output (a scalar, an artifact, a
    dataset, a dynamic collection).

    These are **data references**, and are deliberately a different kind of
    thing from the **resource references** in :mod:`brokoli.resources`
    (:class:`~brokoli.resources.Connection`,
    :class:`~brokoli.resources.Secret`, :class:`~brokoli.resources.Variable`,
    :class:`~brokoli.resources.Param`), which name something the *server*
    resolves at run time — a connection the operator configured, a secret, a
    run parameter. A data ref names a value *inside* the DAG; a resource ref
    names a value the DAG *depends on*. The two never interchange: you cannot
    pass a ``DatasetRef`` where a ``conn_id`` is expected, or a ``Connection``
    as a node input.

    Supports ``>>`` for chaining.
    """

    # The output that this is a reference to, or "" for the one result of a node.
    port = ""

    def __init__(self, node_id: str, pipeline: "Pipeline") -> None:
        self.node_id = node_id
        self.pipeline = pipeline

    def __repr__(self) -> str:
        return f"NodeRef({self.node_id!r})"

    def __rshift__(self, other: Any) -> "NodeRef | _MultiRef":
        """``a >> b``, ``a >> [b, c]``, ``a >> func``."""
        if isinstance(other, list):
            with self.pipeline._transaction(other):
                refs = [self._resolve(item) for item in other]
                for ref in refs:
                    self.pipeline._add_edge(self, ref.node_id)
            return _MultiRef(refs, self.pipeline)

        ref = self._resolve(other)
        self.pipeline._add_edge(self, ref.node_id)
        return ref

    def __or__(self, other: Any) -> "_MultiRef":
        """``a | b`` -- group for parallel fan-out (no edge added)."""
        with self.pipeline._transaction([other]):
            ref = self._resolve(other)
        return _MultiRef([self, ref], self.pipeline)

    def _resolve(self, item: Any) -> "NodeRef":
        """Convert a node-like object to a :class:`NodeRef`."""
        owner = getattr(item, "pipeline", getattr(item, "_pipeline", self.pipeline))
        if owner is not self.pipeline:
            raise PipelineError("Nodes from different pipelines cannot be connected.")
        if isinstance(item, NodeRef):
            self.pipeline._validate_refs([item])
            return item
        if isinstance(item, _MultiRef):
            self.pipeline._validate_refs(item.refs)
            return item.refs[0]
        if isinstance(item, _ConditionBranch):
            self.pipeline._validate_refs([item._ref])
            return item._ref
        # Auto-call wrappers that haven't been invoked yet
        _auto_call_types = (
            _TaskWrapper,
            _SourceWrapper,
            _SinkWrapper,
            _FilterWrapper,
            _MapWrapper,
            _ValidateWrapper,
            _SensorWrapper,
        )
        if isinstance(item, _auto_call_types):
            return item()
        raise TypeError(f"Cannot connect to {type(item).__name__}")


class OutputRef(NodeRef):
    """One output of a task that names its outputs."""

    def __init__(self, node_id: str, pipeline: "Pipeline", port: str) -> None:
        super().__init__(node_id, pipeline)
        self.port = port

    def __repr__(self) -> str:
        return f"OutputRef({self.node_id!r}, {self.port!r})"


class OutputsRef(NodeRef):
    """The outputs of a ``@task(outputs=...)``, by name or in the order of
    their declaration::

        parts = split(orders)
        parts["refunds"] >> sink_db(...)

        paid, refunds = split(orders)
    """

    def __init__(self, node_id: str, pipeline: "Pipeline", ports: Sequence[str]) -> None:
        super().__init__(node_id, pipeline)
        self.ports = tuple(ports)

    def __repr__(self) -> str:
        return f"OutputsRef({self.node_id!r}, {self.ports!r})"

    def __getitem__(self, port: str) -> OutputRef:
        if port not in self.ports:
            raise PipelineError(
                f"Node {self.node_id!r} has no output {port!r}, it has {', '.join(self.ports)}."
            )
        return OutputRef(self.node_id, self.pipeline, port)

    def __iter__(self) -> Iterator[OutputRef]:
        return (self[port] for port in self.ports)


class ConditionRef(NodeRef):
    """Reference to a condition node with explicit true/false routing."""

    def when(self, other: Any) -> "NodeRef | _MultiRef":
        """Connect *other* to the true branch."""
        return self._route(other, True)

    def otherwise(self, other: Any) -> "NodeRef | _MultiRef":
        """Connect *other* to the false branch."""
        return self._route(other, False)

    def _route(self, other: Any, selected: bool) -> "NodeRef | _MultiRef":
        incoming = self.pipeline._condition_inputs(self.node_id)
        if incoming != 1:
            raise PipelineError(
                f"Condition node {self.node_id!r} must have exactly one input "
                f"before adding branches; got {incoming}."
            )
        expression = self.pipeline._nodes[self.node_id]["config"].get("expression", "")
        if not isinstance(expression, str) or not expression.strip():
            raise PipelineError(f"Condition node {self.node_id!r} requires a non-empty expression.")

        ancestors = [
            from_id for from_id, to_id, *_ in self.pipeline._edges if to_id == self.node_id
        ]
        visited: set[str] = set()
        while ancestors:
            node_id = ancestors.pop()
            if node_id in visited:
                continue
            visited.add(node_id)
            if self.pipeline._nodes.get(node_id, {}).get("type") == "condition":
                raise PipelineError(
                    "Nested conditional routing is not supported; condition "
                    f"node {self.node_id!r} is downstream of {node_id!r}."
                )
            ancestors.extend(
                from_id for from_id, to_id, *_ in self.pipeline._edges if to_id == node_id
            )

        items = other if isinstance(other, list) else [other]
        if not items:
            raise PipelineError("Condition branches require at least one destination.")
        for item in items:
            owner = getattr(item, "pipeline", getattr(item, "_pipeline", self.pipeline))
            if owner is not self.pipeline:
                raise PipelineError("Condition branches cannot cross pipeline boundaries.")
        with self.pipeline._transaction(items):
            refs = [self._resolve(item) for item in items]
            for ref in refs:
                if self.pipeline._nodes.get(ref.node_id, {}).get("type") == "condition":
                    raise PipelineError(
                        "Nested conditional routing is not supported; route to a "
                        "non-condition node instead."
                    )
                # Guard against the >> chain footgun (brokoli-sdk#81):
                # when(a >> b) hands us b, because >> returns its right-hand
                # operand -- so the branch edge would land on the chain's
                # tail and leave its head with no input at all. Nothing
                # downstream would ever error; the sink just receives the
                # gate's rows untransformed. A branch target that already
                # has inputs is never what the author meant (a fed-from-
                # elsewhere target makes skip propagation ambiguous too),
                # so refuse anything with existing incoming edges other
                # than this gate's own.
                fed_from = sorted(
                    {
                        from_id
                        for from_id, to_id, *_ in self.pipeline._edges
                        if to_id == ref.node_id and from_id != self.node_id
                    }
                )
                if fed_from:
                    raise PipelineError(
                        f"Condition branch target {ref.node_id!r} already has "
                        f"input(s) from {', '.join(repr(f) for f in fed_from)}. "
                        "If you passed a '>>' chain to when()/otherwise(), note "
                        "that '>>' returns its right-hand node, so the branch "
                        "would route to the chain's tail and leave its head "
                        "unconnected. Route to the branch's entry node and "
                        "chain from it instead: shaped = transform(...); "
                        "gate.when(shaped); shaped >> sink(...)."
                    )
                for existing_from, existing_to, existing_condition, *_ in self.pipeline._edges:
                    if existing_from == self.node_id and existing_to == ref.node_id:
                        if existing_condition != selected:
                            raise PipelineError(
                                f"Edge {self.node_id!r} -> {ref.node_id!r} cannot "
                                "belong to multiple branches."
                            )
            for ref in refs:
                self.pipeline._add_edge(self, ref.node_id, condition=selected)

        if isinstance(other, list):
            return _MultiRef(refs, self.pipeline)
        return refs[0]


# ---------------------------------------------------------------------------
# Typed node references (brokoli-sdk#2)
# ---------------------------------------------------------------------------
#
# NodeRef subclasses that let node-building functions declare what *kind*
# of thing a node produces -- so pipeline code (and IDEs/type checkers)
# can tell "this produces one scalar value" apart from "this produces a
# multi-gigabyte dataset" apart from "this produces a dynamic collection
# of N items whose size isn't known until the pipeline runs" (RFC §19.1).
#
# All four add no fields beyond plain NodeRef, so every existing NodeRef
# consumer (``>>``, ``_resolve``, ``_MultiRef``, chaining, ...) keeps
# working completely unchanged -- this is a purely additive typing layer.
#
# Not every node-building function returns one of these; see
# brokoli/nodes.py and the PR description for the full mapping and the
# reasoning behind it (some node kinds are genuinely ambiguous -- e.g. a
# ``code`` node can produce anything -- and are deliberately left as
# plain NodeRef rather than force-fit into one of these four).
#
# SCOPE: this is SDK API surface and IR compilation only. There is no
# backend support yet for dynamic per-item task instances or partition
# execution -- see brokoli-sdk#2 and the RFC §11-13 physical-planner
# tracking in Tnsor-Labs/brokoli.


class ScalarRef(NodeRef):
    """A :class:`NodeRef` whose node produces a single scalar value.

    E.g. ``source_api(..., response="scalar", value_path="data.count")``.
    """


class ArtifactRef(NodeRef):
    """A :class:`NodeRef` whose node produces an opaque artifact (a file
    or binary blob) rather than a tabular dataset or a single value.

    E.g. ``source_api(..., response="artifact")``.
    """


class DatasetRef(NodeRef):
    """A :class:`NodeRef` whose node produces a tabular dataset (rows).

    Adds ``.map()``/``.filter()``, which compile to *partition-transform*
    IR nodes (node types ``dataset_map``/``dataset_filter``) -- distinct
    from the ``@map``/``@filter`` decorators in ``brokoli.decorators``,
    which register ordinary ``code`` nodes.

    When to use which (RFC §19.7 flags unexplained parallel API styles as
    a real usability problem, so to be explicit):

    - ``@map``/``@filter`` (decorators): write a plain Python function
      that runs once and sees the *whole* node output (a list of row
      dicts) at once. This is the only one of the two styles that
      actually executes today -- the decorator generates a runnable
      script and registers a ``code`` node.
    - ``DatasetRef.map()``/``.filter()`` (these methods): describe a
      transform intended to run *per-partition*, independently and in
      parallel, once the backend physical planner exists (RFC §12.1).
      These compile to ``dataset_map``/``dataset_filter`` IR nodes only
      -- *there is no backend support to execute them yet*; the function
      you pass is recorded as a name reference, not serialized as
      runnable code or invoked locally.
    """

    def map(self, fn: Callable, name: str = "", node_key: Optional[str] = None) -> "DatasetRef":
        """Compile a partition-level map transform over this dataset.

        See the class docstring for how this differs from ``@map``.
        """
        return _add_partition_transform_node(self, "dataset_map", fn, name, node_key=node_key)

    def filter(self, fn: Callable, name: str = "", node_key: Optional[str] = None) -> "DatasetRef":
        """Compile a partition-level filter transform over this dataset.

        See the class docstring for how this differs from ``@filter``.
        """
        return _add_partition_transform_node(self, "dataset_filter", fn, name, node_key=node_key)


class CollectionRef(NodeRef):
    """A :class:`NodeRef` whose node produces a dynamic collection of
    items (e.g. one entry per file/page/record from an upstream source)
    whose exact count isn't known until the pipeline runs.

    Not returned by any built-in source today -- dynamic collections are
    backend (physical-planner) work that doesn't exist yet. Currently
    produced only by ``_TaskWrapper.expand()`` (the dynamic fan-out of a
    ``@task`` over an upstream ``CollectionRef``).
    """

    def collect(
        self,
        mode: str = "union",
        name: str = "",
        node_key: Optional[str] = None,
    ) -> "DatasetRef":
        """Combine this collection's per-item outputs into one dataset.

        Compiles to the same ``union`` IR node shape as the module-level
        ``union()`` function (``brokoli.nodes.union``) -- just with a
        single upstream edge (this collection) instead of one edge per
        explicit ref.
        """
        collect_name = name or f"{_node_display_name(self)} (Collected)"
        return _build_union_node(self.pipeline, collect_name, [self], mode=mode, node_key=node_key)


def _node_display_name(ref: NodeRef) -> str:
    """Best-effort human-readable name for *ref*'s node (falls back to its id)."""
    node = ref.pipeline._nodes.get(ref.node_id)
    return node["name"] if node else ref.node_id


def _func_ref(fn: Callable) -> dict[str, Any]:
    """Serialize *fn* as a name/description reference, not executable code.

    Used for callables passed to primitives whose actual invocation is
    backend (physical-planner) work that doesn't exist yet -- ``.expand()``'s
    ``key=`` and ``DatasetRef.map()``/``.filter()``'s ``fn`` -- unlike the
    ``@task``/``@map``/``@filter`` decorators, which generate a runnable
    script from the function's source right now.
    """
    ref: dict[str, Any] = {"name": getattr(fn, "__name__", repr(fn))}
    doc = getattr(fn, "__doc__", None)
    if doc:
        ref["doc"] = doc.strip().splitlines()[0]
    return ref


def _build_union_node(
    pipeline: "Pipeline",
    name: str,
    refs: list[NodeRef],
    mode: str = "union",
    node_key: Optional[str] = None,
) -> "DatasetRef":
    """Register a dataset-manifest-combination (``union``) node.

    Combines the manifests of *refs* into a single dataset node -- one
    ``union`` IR node with an edge from each ref -- instead of a chain of
    individual merge edges. Shared by the module-level ``union()``
    node-building function (``brokoli.nodes``) and
    :meth:`CollectionRef.collect`, so both compile to the exact same IR
    node shape (``union(name, a, b, c)`` and
    ``collection.collect(mode="union")`` produce the same node type,
    capabilities, and config -- just a different edge count).
    """
    if mode != "union":
        raise ValueError(f"union()/collect() only support mode='union' currently, got {mode!r}")
    if not refs:
        raise ValueError("union()/collect() requires at least one upstream ref")

    pipeline._validate_refs(refs)
    node_id = pipeline._allocate_node_id(name, node_key)
    pipeline._add_node(node_id, "union", name, {"mode": mode})
    for ref in refs:
        pipeline._add_edge(ref, node_id)
    return DatasetRef(node_id, pipeline)


def _add_partition_transform_node(
    upstream: "DatasetRef",
    node_type: str,
    fn: Callable,
    name: str,
    node_key: Optional[str] = None,
) -> "DatasetRef":
    """Register a ``dataset_map``/``dataset_filter`` partition-transform node."""
    upstream.pipeline._validate_refs([upstream])
    display_name = name or f"{node_type}({getattr(fn, '__name__', 'fn')})"
    config = {"function": _func_ref(fn)}
    node_id = upstream.pipeline._allocate_node_id(display_name, node_key)
    upstream.pipeline._add_node(node_id, node_type, display_name, config)
    upstream.pipeline._add_edge(upstream, node_id)
    return DatasetRef(node_id, upstream.pipeline)


class _MultiRef:
    """Multiple node refs -- result of ``[a, b]`` or ``a >> [b, c]``."""

    def __init__(self, refs: list[NodeRef], pipeline: "Pipeline") -> None:
        pipeline._validate_refs(refs)
        self.refs = refs
        self.pipeline = pipeline

    def __rshift__(self, other: Any) -> "NodeRef | _MultiRef":
        """``[a, b] >> c`` -- fan-in: all connect to target."""
        if isinstance(other, list):
            if len(other) != len(self.refs):
                raise PipelineError(
                    f"Cannot pair {len(self.refs)} upstream node(s) with "
                    f"{len(other)} target(s): the lists must match one-to-one. "
                    "The extra entries would previously be dropped silently."
                )
            pairs = list(zip(self.refs, other))
            with self.pipeline._transaction(other):
                targets = [ref._resolve(item) for ref, item in pairs]
                for (ref, _), target in zip(pairs, targets):
                    self.pipeline._add_edge(ref, target.node_id)
            return _MultiRef(targets, self.pipeline)

        with self.pipeline._transaction([other]):
            target = self.refs[0]._resolve(other)
            for ref in self.refs:
                self.pipeline._add_edge(ref, target.node_id)
        return target


# ---------------------------------------------------------------------------
# Condition helpers
# ---------------------------------------------------------------------------


class _ConditionBranch:
    """Represents the true or false branch of a condition node."""

    def __init__(self, ref: NodeRef, pipeline: "Pipeline") -> None:
        self._ref = ref
        self.pipeline = pipeline

    def __rshift__(self, other: Any) -> NodeRef | _MultiRef:
        return self._ref >> other


class _ConditionContext:
    """Context manager for condition branching.

    Usage::

        with condition(source) as (ok, fail):
            ok >> sink_a
            fail >> sink_b
    """

    def __init__(
        self,
        true_ref: NodeRef,
        false_ref: NodeRef,
        pipeline: "Pipeline",
    ) -> None:
        self._true = _ConditionBranch(true_ref, pipeline)
        self._false = _ConditionBranch(false_ref, pipeline)
        self.pipeline = pipeline

    def __enter__(self) -> tuple[_ConditionBranch, _ConditionBranch]:
        return self._true, self._false

    def __exit__(self, *args: object) -> None:
        pass


# ---------------------------------------------------------------------------
# Decorator wrappers
# ---------------------------------------------------------------------------


def _validate_wrapper_inputs(pipeline: "Pipeline", inputs: tuple[NodeRef, ...]) -> None:
    """Validate wrapper inputs before allocating an ID."""
    pipeline._validate_refs(list(inputs))


class _TaskWrapper:
    """Wraps a ``@task`` decorated function.  Calling it registers the node."""

    def __init__(
        self,
        func: Callable,
        name: str,
        pipeline: "Pipeline",
        config: dict[str, Any],
        package: str = "auto",
        node_key: Optional[str] = None,
        interface: Optional[dict[str, Any]] = None,
        outputs: Optional[tasknode.Outputs] = None,
        node: str = "code",
    ) -> None:
        if node not in ("code", "task"):
            raise PipelineError(f"@task {name!r}: node must be 'code' or 'task', got {node!r}")
        if outputs is not None and interface is not None:
            raise PipelineError(
                f"@task {name!r}: outputs is part of interface, so give one of them"
            )
        if interface is not None and not isinstance(interface, Mapping):
            raise PipelineError(f"@task {name!r}: interface must be a dict, got {interface!r}")
        self._func = func
        self._name = name
        self._pipeline = pipeline
        self._config = config
        self._package = package
        self._outputs = None if outputs is None else tasknode.output_ports(outputs, name)
        self._is_task_node = node == "task" or outputs is not None
        self._node_key = node_key
        # ADR-032 rollout step 3: an explicit interface= skips inference
        # entirely for the row schema. Parameter inference from keyword
        # defaults/annotations still runs independently either way -- see
        # _resolve_interface_and_parameters.
        self._interface_override = interface
        self._inferred: "dict[tuple[str, ...] | None, InferredInterface]" = {}
        self.__wrapped__ = func
        self.__name__ = func.__name__
        # Cache of the node created by the zero-arg "auto-call" path (used
        # by ``_resolve``/chaining), so reusing this wrapper instance across
        # multiple fan-out edges doesn't register a duplicate node. Explicit
        # calls with inputs (e.g. calling the same @task twice with
        # different upstream data) always create a fresh node and never
        # populate or consult this cache.
        self._auto_ref: Optional[NodeRef] = None

    def _inferred_interface(self, inputs: Optional[Iterable[str]] = None) -> "InferredInterface":
        """What the function's signature says, read once: a type that cannot be
        mapped is warned about once, not for each use. *inputs* are the
        arguments that get rows, when that is not only the first one."""
        from brokoli.interface_inference import infer_task_interface

        key = None if inputs is None else tuple(inputs)
        if key not in self._inferred:
            self._inferred[key] = infer_task_interface(self._func, key)
        return copy.deepcopy(self._inferred[key])

    def _resolve_interface_and_parameters(self, rows: bool = True) -> Optional[dict[str, Any]]:
        """Resolve this task's node interface (explicit override or
        inferred) and merge any inferred keyword parameters into the
        owning pipeline. Runs once per registered node -- called from
        __call__ right before _add_node, so two nodes from the same
        wrapper (re-called with different inputs) each get their own
        inference pass, matching how config/script are already rebuilt
        per call."""
        inferred = self._inferred_interface(None if rows else ())
        for param_name, declaration in inferred.parameters.items():
            self._pipeline._merge_parameter(param_name, declaration)
        if self._interface_override is None:
            return inferred.node_interface
        # What it does not say is what the function says, or that it is unknown.
        interface = {**(inferred.node_interface or UNKNOWN_INTERFACE), **self._interface_override}
        # A code node has one input and one output, whatever their names are.
        first = next(iter(inspect.signature(self._func).parameters)) if rows else None
        inputs, outputs = list(interface["inputs"]), list(interface["outputs"])
        check_hints(
            self._name,
            self._func,
            interface,
            {first: inputs[0]} if first and len(inputs) == 1 else {},
            outputs[0] if len(outputs) == 1 else None,
        )
        return interface

    def _build_config(self, rows: bool = True) -> dict[str, Any]:
        """The code node's config for this task, whose function gets *rows* or not.

        A ``package="bundle"`` task (ADR-031) carries a ``task_bundle``
        reference and attaches the archive to the pipeline for upload; every
        other mode carries an inline wrapper ``script``. Shared by
        :meth:`__call__` and :meth:`expand` so a bundled task keeps its bundle
        whichever way it is mapped (#127).
        """
        from brokoli.interface_inference import takes_table

        table = takes_table(self._func)
        if self._package == "bundle":
            import brokoli.taskbundle as taskbundle

            if table:
                raise PipelineError(
                    f'@task {self._name!r} takes a pyarrow.Table, which package="bundle" cannot '
                    "give it: only the standard library can be imported in a task bundle. Use "
                    'another package mode, such as package="module", or take rows.'
                )
            bundle = taskbundle.package_task_project(self._func, self._name, rows=rows)
            self._pipeline._attach_bundle(bundle)
            return {
                "language": "python",
                "task_bundle": {
                    "digest": bundle.digest,
                    "format": taskbundle.FORMAT,
                },
                **self._config,
            }
        func_source, package_meta = _package_task_source(self._func, self._package)
        parameters = self._inferred_interface(None if rows else ()).parameters
        call_script = task_wrapper(
            func_source, self._func.__name__, typed_arguments_source(parameters), rows
        )
        config: dict[str, Any] = {
            "language": "python",
            "script": call_script,
            **self._config,
        }
        if table:
            config["input_as"] = "table"
        if package_meta is not None:
            config["package"] = package_meta
        return config

    def _bind(
        self, inputs: tuple[NodeRef, ...], named: Mapping[str, NodeRef]
    ) -> dict[str, NodeRef]:
        """The node that goes to each argument of the function."""
        kinds = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
        arguments = inspect.signature(self._func).parameters
        positional = [n for n, p in arguments.items() if p.kind != inspect.Parameter.KEYWORD_ONLY]
        if len(inputs) > len(positional):
            raise PipelineError(
                f"Task {self._name!r} takes {len(positional)} inputs, and {len(inputs)} were given."
            )
        bound = dict(zip(positional, inputs))
        for argument, ref in named.items():
            if argument not in arguments or arguments[argument].kind not in kinds:
                raise PipelineError(
                    f"Task {self._name!r} has no argument {argument!r}. It has "
                    f"{', '.join(arguments) or 'none'}."
                )
            if argument in bound:
                raise PipelineError(f"Task {self._name!r} was given {argument!r} twice.")
            if not isinstance(ref, NodeRef):
                raise PipelineError(
                    f"Task {self._name!r}: {argument!r} must be a step of the pipeline, got "
                    f"{type(ref).__name__}. A value goes in as the default of the argument, or as "
                    "a parameter of the run."
                )
            bound[argument] = ref
        return bound

    def _has_place_for(self, inputs: tuple[NodeRef, ...]) -> bool:
        """Whether each of several *inputs* has an argument that needs it, as in
        ``report(orders, refunds)``, or one of them is a value or a file. A code node calls the function with one
        input and the parameters of the run, so it could not run that."""
        if any(self._pipeline._value_of(ref) for ref in inputs):
            return True  # a task gets the value, and a code node a row that has it
        if len(inputs) < 2:
            return False
        parameters = self._inferred_interface().parameters
        needed = [
            n
            for n, p in inspect.signature(self._func).parameters.items()
            if p.default is p.empty
            and p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
            and parameters.get(n, {"type": {"kind": "array"}})["type"].get("kind") == "array"
        ]
        return len(needed) >= len(inputs)

    def _task_node(
        self,
        inputs: tuple[NodeRef, ...],
        named: Mapping[str, NodeRef],
        node_key: Optional[str],
        map: "Optional[Map]",
    ) -> NodeRef:
        """Register this task as a ``task`` node (see :mod:`brokoli.tasknode`)."""
        bound = self._bind(inputs, named)
        first = next(iter(inspect.signature(self._func).parameters), None)
        # The rows of the first argument have the name that every step's input
        # has, so that a server from before named ports runs such a task too.
        ports = (
            {first: tasknode.INPUT} if first and set(bound) <= {first} else {n: n for n in bound}
        )
        if map is not None and len(ports) != 1:
            raise PipelineError(f"Task {self._name!r} is mapped, so it has one input: the item.")
        given = self._interface_override or {}
        if ports and not set(ports.values()) <= set(given.get("inputs", ports.values())):
            ports = {n: n for n in ports}
        interface = dict(given)
        if not interface.keys() >= UNKNOWN_INTERFACE.keys():
            values = {n: v for n, ref in bound.items() if (v := self._pipeline._value_of(ref))}
            interface = {
                **tasknode.task_interface(self._func, ports, self._outputs, values),
                **given,
            }
        if given:
            result = tasknode.RESULT if list(interface["outputs"]) == [tasknode.RESULT] else None
            check_hints(self._name, self._func, interface, ports, result)
        outputs = list(interface["outputs"])
        if outputs != [tasknode.RESULT] and (map is not None or self._pipeline._group_stack):
            where = "mapped" if map is not None else "inside a group"
            raise PipelineError(
                f"Task {self._name!r} is {where} and names its outputs. A step that runs once for "
                "each item has one result: name the outputs in a task after it."
            )
        missing = [
            n
            for n, p in inspect.signature(self._func).parameters.items()
            if n not in ports
            and p.default is inspect.Parameter.empty
            and p.annotation is inspect.Parameter.empty
            and p.kind not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        ]
        if missing:
            raise PipelineError(
                f"Task {self._name!r} has nothing for {', '.join(missing)}. Give it a step when "
                "you call the task, a default, or a type, which makes it a parameter of the run."
            )

        parameters = self._inferred_interface(ports).parameters
        bundle = tasknode.bundle_of(
            self._func, self._name, self._package, interface, ports, parameters
        )
        config: dict[str, Any] = {
            "task_bundle": {"digest": bundle.digest, "format": tasknode.FORMAT},
            **self._config,
        }
        rows = [n for n, p in ports.items() if interface["inputs"][p]["value"]["kind"] == "dataset"]
        if tasknode.takes_tables(self._func, rows):
            config["input_as"] = "table"
        map_refs = prepare_map(self._pipeline, config, map)
        self._pipeline._validate_refs(list(bound.values()))
        node_id = self._pipeline._allocate_node_id(
            self._name, self._node_key if node_key is None else node_key
        )
        for name, declaration in parameters.items():
            self._pipeline._merge_parameter(name, declaration)
        self._pipeline._add_node(node_id, "task", self._name, config, interface=interface)
        self._pipeline._attach_bundle(bundle)
        for argument, source in bound.items():
            port = ports[argument]
            self._pipeline._add_edge(
                source, node_id, to_port="" if port == tasknode.INPUT else port
            )
        for source in map_refs:
            self._pipeline._add_edge(source, node_id)

        if outputs == [tasknode.RESULT]:
            return NodeRef(node_id, self._pipeline)
        return OutputsRef(node_id, self._pipeline, outputs)

    def __call__(
        self,
        *inputs: NodeRef,
        node_key: Optional[str] = None,
        map: "Optional[Map]" = None,
        **named: NodeRef,
    ) -> NodeRef:
        """Register this task as a node with edges from *inputs*.

        A task with several arguments gets an input for each, in their order or
        by name::

            report(orders, returned=refunds)

        ``map=Map(over=...)`` runs the task once per row of ``over``
        (ADR-050): each run's ``rows`` holds that one row, and the node's
        output is every row's result combined. See :class:`brokoli.Map`.
        """
        auto = not inputs and not named and node_key is None and map is None
        if auto and self._auto_ref is not None:
            return self._auto_ref
        _validate_wrapper_inputs(self._pipeline, inputs)
        if named and not self._is_task_node:
            bound = self._bind(inputs, named)
            if set(bound) == {next(iter(inspect.signature(self._func).parameters))}:
                inputs, named = tuple(bound.values()), {}
        if named or self._is_task_node or self._has_place_for(inputs):
            ref = self._task_node(inputs, named, node_key, map)
            if auto:
                self._auto_ref = ref
            return ref

        rows = has_rows_argument(self._func, given=bool(inputs) or map is not None)
        config = self._build_config(rows)
        map_refs = prepare_map(self._pipeline, config, map)
        node_id = self._pipeline._allocate_node_id(
            self._name, self._node_key if node_key is None else node_key
        )
        interface = self._resolve_interface_and_parameters(rows)
        self._pipeline._add_node(node_id, "code", self._name, config, interface=interface)

        for inp in inputs:
            if isinstance(inp, NodeRef):
                self._pipeline._add_edge(inp, node_id)
        for ref_in in map_refs:
            self._pipeline._add_edge(ref_in, node_id)

        ref = NodeRef(node_id, self._pipeline)
        if auto:
            self._auto_ref = ref
        return ref

    def __rshift__(self, other: Any) -> NodeRef | _MultiRef:
        """``extract >> task_func`` -- auto-call with no explicit input."""
        return self() >> other

    def __rrshift__(self, other: Any) -> NodeRef:
        """``source >> task_func``."""
        if isinstance(other, NodeRef):
            return self(other)
        return NotImplemented  # type: ignore[return-value]

    def expand(
        self,
        key: Optional[str | Callable] = None,
        node_key: Optional[str | "NodeRef"] = None,
        *,
        max_items: Optional[int] = None,
        max_parallel: Optional[int] = None,
        on_item_failure: Optional[str] = None,
        **kwargs: "NodeRef",
    ) -> "CollectionRef":
        """Run this task once per row of an upstream node, as one IR node
        with a ``map`` block (ADR-050): the same thing as calling the task
        with ``map=Map(over={param: node, ...})``, bundle and all.

        ``parsed = parse.expand(file=files)`` runs ``parse`` once per row
        of ``files``; each run's ``rows`` holds that one row. Several
        keyword inputs are zipped item by item.

        Args:
            key: The item column whose value identifies each item (see
                :class:`brokoli.Map`). A callable is accepted for
                compatibility and ignored, with a ``DeprecationWarning``:
                the server never ran it.
            node_key: Logical node identity when passed a string. For
                backward compatibility, a :class:`NodeRef` passed here is
                treated as the expansion input named ``node_key``.
            max_items, max_parallel, on_item_failure: As on
                :class:`brokoli.Map`.
            **kwargs: Maps a task parameter name to the upstream node whose
                rows drive expansion over it. Any :class:`NodeRef` works,
                for example a :class:`DatasetRef` from ``source_db`` /
                ``source_api``; it need not be a :class:`CollectionRef`.

        Returns:
            A :class:`CollectionRef` of the per-item outputs, which the
            node already combines; ``.collect(mode="union")`` still works.

        This compiled to an ``expansion`` block before; servers still run
        that block, one item at a time locally. The ``map`` block runs
        items in parallel (the server's default, unless ``max_parallel``
        says otherwise), and needs a server that advertises ``node-map``.
        """
        import warnings

        if self._is_task_node:
            raise PipelineError(
                f"Task {self._name!r} is a task node, which expand() cannot make. Call it with "
                "map=Map(over=...)."
            )
        logical_node_key: Optional[str]
        if isinstance(node_key, NodeRef):
            kwargs["node_key"] = node_key
            logical_node_key = None
        else:
            logical_node_key = node_key

        if not kwargs:
            raise ValueError(
                "expand() requires at least one keyword mapping a task "
                "parameter to an upstream node, e.g. .expand(file=files)"
            )
        for param, ref in kwargs.items():
            if not isinstance(ref, NodeRef):
                raise TypeError(
                    f"expand({param}=...): expected an upstream node whose rows are "
                    f"the items (e.g. a DatasetRef from source_db/source_api, or any "
                    f"NodeRef), got {type(ref).__name__}"
                )
        self._pipeline._validate_refs(list(kwargs.values()))

        key_column: Optional[str] = None
        if callable(key):
            warnings.warn(
                "expand(key=<callable>) is ignored: the server never ran it, and "
                "identified items by position. Pass the name of an item column, "
                "key='path', to identify items by its value.",
                DeprecationWarning,
                stacklevel=2,
            )
        elif key is not None:
            key_column = key
        spec = Map(
            over=dict(kwargs),
            key=key_column,
            max_items=max_items,
            max_parallel=max_parallel,
            on_item_failure=on_item_failure,
        )

        config = self._build_config(has_rows_argument(self._func, given=True))
        map_refs = prepare_map(self._pipeline, config, spec)

        node_id = self._pipeline._allocate_node_id(
            self._name,
            self._node_key if logical_node_key is None else logical_node_key,
        )
        self._pipeline._add_node(
            node_id,
            "code",
            self._name,
            config,
            capabilities=["compute", "dynamic-expansion", "collection-output"],
        )
        for map_ref in map_refs:
            self._pipeline._add_edge(map_ref, node_id)

        return CollectionRef(node_id, self._pipeline)


class _ConditionWrapper:
    """Wraps a ``@condition`` decorated function."""

    def __init__(
        self,
        func: Callable,
        name: str,
        pipeline: "Pipeline",
        node_key: Optional[str] = None,
    ) -> None:
        self._func = func
        self._name = name
        self._pipeline = pipeline
        self._node_key = node_key
        self.__wrapped__ = func

    def __call__(self, input_ref: NodeRef, node_key: Optional[str] = None) -> _ConditionContext:
        raise PipelineError(
            "@condition predicates are not supported by the runtime input "
            "contract. Use condition_node(..., expression=...) with "
            ".when() and .otherwise() instead."
        )


class _BranchRef(NodeRef):
    """A :class:`NodeRef` that tracks which branch (true/false) it represents."""

    def __init__(self, cond_id: str, branch: str, pipeline: "Pipeline") -> None:
        super().__init__(cond_id, pipeline)
        self._branch = branch

    def __repr__(self) -> str:
        return f"_BranchRef({self.node_id!r}, branch={self._branch!r})"

    def __rshift__(self, other: Any) -> NodeRef | _MultiRef:
        if isinstance(other, list):
            with self.pipeline._transaction(other):
                refs = [self._resolve(item) for item in other]
                for ref in refs:
                    self.pipeline._add_edge(self, ref.node_id)
                    self.pipeline._branches[self.node_id][self._branch].append(ref.node_id)
            return _MultiRef(refs, self.pipeline)

        ref = self._resolve(other)
        self.pipeline._add_edge(self, ref.node_id)
        self.pipeline._branches[self.node_id][self._branch].append(ref.node_id)
        return ref


class _SourceWrapper:
    """Wraps a ``@source`` decorated function. Registers as a source code node."""

    def __init__(
        self,
        func: Callable,
        name: str,
        pipeline: "Pipeline",
        config: dict[str, Any],
        node_key: Optional[str] = None,
    ) -> None:
        self._func = func
        self._name = name
        self._pipeline = pipeline
        self._config = config
        self._node_key = node_key
        self.__wrapped__ = func
        self.__name__ = func.__name__
        # Sources take no input, so every call is an "auto-call" -- cache
        # unconditionally to avoid registering a duplicate node when the
        # same wrapper instance is reused across multiple fan-out edges.
        self._auto_ref: Optional[NodeRef] = None

    def __call__(self, node_key: Optional[str] = None) -> NodeRef:
        if node_key is None and self._auto_ref is not None:
            return self._auto_ref
        func_source, package_meta = _package_task_source(self._func, "auto")
        script = SOURCE_WRAPPER_TEMPLATE.format(
            func_source=func_source, func_name=self._func.__name__
        )
        config: dict[str, Any] = {"language": "python", "script": script, **self._config}
        if package_meta is not None:
            config["package"] = package_meta
        node_id = self._pipeline._allocate_node_id(
            self._name, self._node_key if node_key is None else node_key
        )
        self._pipeline._add_node(
            node_id, "code", self._name, config, capabilities=["source", "dataset-output"]
        )
        ref = NodeRef(node_id, self._pipeline)
        if node_key is None:
            self._auto_ref = ref
        return ref

    def __rshift__(self, other: Any) -> NodeRef | _MultiRef:
        return self() >> other


class _SinkWrapper:
    """Wraps a ``@sink`` decorated function. Registers as a sink code node."""

    def __init__(
        self,
        func: Callable,
        name: str,
        pipeline: "Pipeline",
        config: dict[str, Any],
        node_key: Optional[str] = None,
    ) -> None:
        self._func = func
        self._name = name
        self._pipeline = pipeline
        self._config = config
        self._node_key = node_key
        self.__wrapped__ = func
        self.__name__ = func.__name__
        self._auto_ref: Optional[NodeRef] = None

    def __call__(self, *inputs: NodeRef, node_key: Optional[str] = None) -> NodeRef:
        if not inputs and node_key is None and self._auto_ref is not None:
            return self._auto_ref
        _validate_wrapper_inputs(self._pipeline, inputs)
        func_source, package_meta = _package_task_source(self._func, "auto")
        script = SINK_WRAPPER_TEMPLATE.format(
            func_source=func_source, func_name=self._func.__name__
        )
        config: dict[str, Any] = {"language": "python", "script": script, **self._config}
        if package_meta is not None:
            config["package"] = package_meta
        node_id = self._pipeline._allocate_node_id(
            self._name, self._node_key if node_key is None else node_key
        )
        self._pipeline._add_node(node_id, "code", self._name, config, capabilities=["sink"])
        for inp in inputs:
            if isinstance(inp, NodeRef):
                self._pipeline._add_edge(inp, node_id)
        ref = NodeRef(node_id, self._pipeline)
        if not inputs and node_key is None:
            self._auto_ref = ref
        return ref

    def __rrshift__(self, other: Any) -> NodeRef:
        if isinstance(other, NodeRef):
            return self(other)
        return NotImplemented  # type: ignore[return-value]


class _FilterWrapper:
    """Wraps a ``@filter`` decorated function. Registers as a code node that filters rows."""

    def __init__(
        self,
        func: Callable,
        name: str,
        pipeline: "Pipeline",
        node_key: Optional[str] = None,
    ) -> None:
        self._func = func
        self._name = name
        self._pipeline = pipeline
        self._node_key = node_key
        self.__wrapped__ = func
        self.__name__ = func.__name__
        self._auto_ref: Optional[NodeRef] = None

    def __call__(self, *inputs: NodeRef, node_key: Optional[str] = None) -> NodeRef:
        if not inputs and node_key is None and self._auto_ref is not None:
            return self._auto_ref
        _validate_wrapper_inputs(self._pipeline, inputs)
        func_source, package_meta = _package_task_source(self._func, "auto")
        script = FILTER_WRAPPER_TEMPLATE.format(
            func_source=func_source, func_name=self._func.__name__
        )
        config: dict[str, Any] = {"language": "python", "script": script}
        if package_meta is not None:
            config["package"] = package_meta
        node_id = self._pipeline._allocate_node_id(
            self._name, self._node_key if node_key is None else node_key
        )
        self._pipeline._add_node(node_id, "code", self._name, config)
        for inp in inputs:
            if isinstance(inp, NodeRef):
                self._pipeline._add_edge(inp, node_id)
        ref = NodeRef(node_id, self._pipeline)
        if not inputs and node_key is None:
            self._auto_ref = ref
        return ref

    def __rrshift__(self, other: Any) -> NodeRef:
        if isinstance(other, NodeRef):
            return self(other)
        return NotImplemented  # type: ignore[return-value]


class _MapWrapper:
    """Wraps a ``@map`` decorated function. Registers as a code node that transforms each row."""

    def __init__(
        self,
        func: Callable,
        name: str,
        pipeline: "Pipeline",
        node_key: Optional[str] = None,
    ) -> None:
        self._func = func
        self._name = name
        self._pipeline = pipeline
        self._node_key = node_key
        self.__wrapped__ = func
        self.__name__ = func.__name__
        self._auto_ref: Optional[NodeRef] = None

    def __call__(self, *inputs: NodeRef, node_key: Optional[str] = None) -> NodeRef:
        if not inputs and node_key is None and self._auto_ref is not None:
            return self._auto_ref
        _validate_wrapper_inputs(self._pipeline, inputs)
        func_source, package_meta = _package_task_source(self._func, "auto")
        script = MAP_WRAPPER_TEMPLATE.format(func_source=func_source, func_name=self._func.__name__)
        config: dict[str, Any] = {"language": "python", "script": script}
        if package_meta is not None:
            config["package"] = package_meta
        node_id = self._pipeline._allocate_node_id(
            self._name, self._node_key if node_key is None else node_key
        )
        self._pipeline._add_node(node_id, "code", self._name, config)
        for inp in inputs:
            if isinstance(inp, NodeRef):
                self._pipeline._add_edge(inp, node_id)
        ref = NodeRef(node_id, self._pipeline)
        if not inputs and node_key is None:
            self._auto_ref = ref
        return ref

    def __rrshift__(self, other: Any) -> NodeRef:
        if isinstance(other, NodeRef):
            return self(other)
        return NotImplemented  # type: ignore[return-value]


class _ValidateWrapper:
    """Wraps a ``@validate`` decorated function. Registers as a quality-gate code node."""

    def __init__(
        self,
        func: Callable,
        name: str,
        pipeline: "Pipeline",
        on_failure: str,
        node_key: Optional[str] = None,
    ) -> None:
        self._func = func
        self._name = name
        self._pipeline = pipeline
        self._on_failure = on_failure
        self._node_key = node_key
        self.__wrapped__ = func
        self.__name__ = func.__name__
        self._auto_ref: Optional[NodeRef] = None

    def __call__(self, *inputs: NodeRef, node_key: Optional[str] = None) -> NodeRef:
        if not inputs and node_key is None and self._auto_ref is not None:
            return self._auto_ref
        _validate_wrapper_inputs(self._pipeline, inputs)
        func_source, package_meta = _package_task_source(self._func, "auto")
        action = (
            'raise ValueError(f"Validation failed: {_message}")'
            if self._on_failure == "block"
            else ""
        )
        script = VALIDATE_WRAPPER_TEMPLATE.format(
            func_source=func_source,
            func_name=self._func.__name__,
            on_failure_action=action,
        )
        config: dict[str, Any] = {"language": "python", "script": script}
        if package_meta is not None:
            config["package"] = package_meta
        node_id = self._pipeline._allocate_node_id(
            self._name, self._node_key if node_key is None else node_key
        )
        self._pipeline._add_node(node_id, "code", self._name, config)
        for inp in inputs:
            if isinstance(inp, NodeRef):
                self._pipeline._add_edge(inp, node_id)
        ref = NodeRef(node_id, self._pipeline)
        if not inputs and node_key is None:
            self._auto_ref = ref
        return ref

    def __rrshift__(self, other: Any) -> NodeRef:
        if isinstance(other, NodeRef):
            return self(other)
        return NotImplemented  # type: ignore[return-value]


class _SensorWrapper:
    """Wraps a ``@sensor`` decorated function. Polls until the function returns True."""

    def __init__(
        self,
        func: Callable,
        name: str,
        pipeline: "Pipeline",
        poll_interval: int,
        timeout: Any,
        node_key: Optional[str] = None,
    ) -> None:
        self._func = func
        self._name = name
        self._pipeline = pipeline
        self._poll_interval = poll_interval
        self._timeout = timeout
        self._node_key = node_key
        self.__wrapped__ = func
        self.__name__ = func.__name__
        self._auto_ref: Optional[NodeRef] = None

    def __call__(self, *inputs: NodeRef, node_key: Optional[str] = None) -> NodeRef:
        if not inputs and node_key is None and self._auto_ref is not None:
            return self._auto_ref
        _validate_wrapper_inputs(self._pipeline, inputs)
        func_source, package_meta = _package_task_source(self._func, "auto")
        # An explicit UNSET/None timeout means "poll forever" -- the
        # generated script skips its timeout check, and the node's
        # orchestrator-level ``timeout`` config key (poll timeout + a 60s
        # buffer for the last poll/teardown) is omitted entirely rather
        # than always adding 60 to whatever value was passed.
        has_timeout = self._timeout is not UNSET and self._timeout is not None
        script = SENSOR_WRAPPER_TEMPLATE.format(
            func_source=func_source,
            func_name=self._func.__name__,
            poll_interval=self._poll_interval,
            timeout=repr(self._timeout) if has_timeout else "None",
        )
        config: dict[str, Any] = {"language": "python", "script": script}
        if package_meta is not None:
            config["package"] = package_meta
        if has_timeout:
            config["timeout"] = self._timeout + 60
        node_id = self._pipeline._allocate_node_id(
            self._name, self._node_key if node_key is None else node_key
        )
        self._pipeline._add_node(node_id, "code", self._name, config)
        for inp in inputs:
            if isinstance(inp, NodeRef):
                self._pipeline._add_edge(inp, node_id)
        ref = NodeRef(node_id, self._pipeline)
        if not inputs and node_key is None:
            self._auto_ref = ref
        return ref

    def __rshift__(self, other: Any) -> NodeRef | _MultiRef:
        return self() >> other

    def __rrshift__(self, other: Any) -> NodeRef:
        if isinstance(other, NodeRef):
            return self(other)
        return NotImplemented  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------

_SLUG_SANITIZE = re.compile(r"[^a-z0-9-]")
_SLUG_COLLAPSE = re.compile(r"-+")

_HOOK_TYPES = ("webhook", "slack", "email")


def _coerce_hook(name: str, value: Any) -> "dict[str, Any] | None":
    """Normalize a lifecycle hook to the server's Hook shape.

    A URL string becomes a webhook hook; a dict must carry a supported
    'type' and a 'url'. Python callables are rejected with guidance --
    they cannot execute server-side, and for years they were silently
    replaced by an empty placeholder. The server persists hooks since
    v0.10.10, so what's emitted here is now real.
    """
    if value is None:
        return None
    if callable(value):
        raise PipelineError(
            f"Pipeline({name}=...) got a Python callable, which cannot run "
            "server-side (and was previously discarded without warning). "
            "Pass a webhook URL string, or a dict like "
            "{'type': 'slack', 'url': ...}."
        )
    if isinstance(value, str):
        return {"type": "webhook", "url": value, "enabled": True}
    if isinstance(value, dict):
        hook_type = value.get("type", "webhook")
        url = value.get("url", "")
        if hook_type not in _HOOK_TYPES or not url:
            raise PipelineError(
                f"Pipeline({name}=...) dict needs a 'url' and a 'type' in {_HOOK_TYPES}."
            )
        out = {"type": hook_type, "url": url, "enabled": value.get("enabled", True)}
        if value.get("extra"):
            out["extra"] = value["extra"]
        return out
    raise PipelineError(
        f"Pipeline({name}=...) must be a URL string or a hook dict, got {type(value).__name__}."
    )


# What a new run does while another one of the pipeline has not ended.
_OVERLAPS = ("allow", "wait", "skip")

_HOOK_NAMES: tuple[str, ...] = ("on_start", "on_success", "on_failure", "on_node_failure")


# Authoring context: the pipeline currently being built inside a
# `with Pipeline(...)` block. A ContextVar -- not a class/global attribute
# -- so concurrent authoring in threads or asyncio tasks stays isolated
# (each thread and each task sees its own value), and so nested `with`
# blocks restore the *enclosing* pipeline on exit instead of clobbering
# the context to None. brokoli-sdk#15 M2.
_current_pipeline_var: "contextvars.ContextVar[Optional[Pipeline]]" = contextvars.ContextVar(
    "brokoli_current_pipeline", default=None
)


# Where in a file each node was created, for ``brokoli propose`` (which
# rewrites the call that made a node). Inactive -- one context-variable read
# per node -- unless a recorder is set: a dict naming the file to look for,
# filled with node id -> (start line, end line, start column, end column,
# scope, callee) of the call in that file that created it: scope is the
# function the call is in ("<module>" at the top level), callee the function
# it called. Columns are CPython's (UTF-8 bytes, end exclusive), known on
# 3.11+ and None before.
_node_sites: "contextvars.ContextVar[dict[str, Any] | None]" = contextvars.ContextVar(
    "brokoli_node_sites", default=None
)


def _record_node_site(node_id: str) -> None:
    recorder = _node_sites.get()
    if recorder is None:
        return
    target = recorder["file"]
    frame: Any = sys._getframe(1)
    called: Any = None
    while frame is not None and frame.f_code.co_filename != target:
        called, frame = frame, frame.f_back
    if frame is None:
        recorder["sites"][node_id] = None  # made outside the file
        return
    start = end = frame.f_lineno
    col = end_col = None
    positions = getattr(frame.f_code, "co_positions", None)
    if positions is not None:  # Python 3.11+: the call's own span
        try:
            span = list(positions())[frame.f_lasti // 2]
            if None not in span:
                start, end, col, end_col = span
        except (IndexError, TypeError, ValueError):
            pass
    callee = called.f_code.co_name if called is not None else ""
    recorder["sites"][node_id] = (start, end, col, end_col, frame.f_code.co_name, callee)


class Pipeline:
    """Pipeline definition -- use as a context manager."""

    @classmethod
    def current(cls) -> "Optional[Pipeline]":
        """The pipeline being authored in this thread/task, or ``None``.

        Reads the async-/thread-safe authoring context. Prefer this over
        any module-global: two threads or two asyncio tasks each building
        a pipeline will not see each other's.
        """
        return _current_pipeline_var.get()

    @staticmethod
    def _generate_pipeline_id(name: str) -> str:
        """Generate a stable slug from a pipeline name."""
        pid = name.lower().replace(" ", "-")
        pid = _SLUG_SANITIZE.sub("", pid)
        pid = _SLUG_COLLAPSE.sub("-", pid).strip("-")
        return pid

    _UNSUPPORTED_OPTIONS = ("max_retries", "concurrency")

    def __init__(
        self,
        name: str,
        pipeline_id: str | None = None,
        description: str = "",
        schedule: str = "",
        schedule_timezone: str = "",
        catch_up: bool | None = None,
        overlap: Literal["allow", "wait", "skip"] = "allow",
        sla: str = "",
        depends_on: "list[str | Pipeline | Dependency] | None" = None,
        tags: list[str] | None = None,
        webhook: bool = False,
        max_retries: int | None = None,
        concurrency: int | None = None,
        on_start: "str | dict[str, Any] | None" = None,
        on_success: "str | dict[str, Any] | None" = None,
        on_failure: "str | dict[str, Any] | None" = None,
        on_node_failure: "str | dict[str, Any] | None" = None,
        params: "dict[str, Any] | None" = None,
        enabled: bool = True,
    ) -> None:
        # Serialize-or-reject (brokoli-sdk#23 M2): these were accepted
        # for years and silently dropped from the compiled IR. The server
        # has no fields for them, and since v0.10.11 its strict decoder
        # would reject them anyway -- so accepting them locally was pure
        # fiction. Reject with the honest state. catch_up left this list
        # when the server grew per-interval catch-up (ADR-028 / core
        # #397): it now compiles to the pipeline's catchup field, and
        # deploy preflight gates it on the server advertising the
        # data_intervals execution feature.
        for option, value in (
            ("max_retries", max_retries),
            ("concurrency", concurrency),
        ):
            if value is not None:
                raise PipelineError(
                    f"Pipeline({option}=...) is not supported by the server "
                    "and was previously discarded without warning. Remove it; "
                    "per-node retries= is real."
                )
        if catch_up and not schedule:
            raise PipelineError(
                "Pipeline(catch_up=True) needs a schedule: catch-up replays "
                "missed schedule intervals, and without a schedule there is "
                "no interval grid to replay."
            )
        if overlap not in _OVERLAPS:
            raise PipelineError(
                f"Pipeline(overlap=...) must be one of {', '.join(_OVERLAPS)}, got {overlap!r}"
            )
        self.overlap = overlap
        self.catch_up = bool(catch_up)
        self.name = name
        self.pipeline_id = pipeline_id or self._generate_pipeline_id(name)
        self.description = description
        self.schedule = schedule
        self.schedule_timezone = schedule_timezone
        self.tags: list[str] = tags or []
        self.webhook = webhook
        self.on_start = _coerce_hook("on_start", on_start)
        self.on_success = _coerce_hook("on_success", on_success)
        self.on_failure = _coerce_hook("on_failure", on_failure)
        self.on_node_failure = _coerce_hook("on_node_failure", on_node_failure)
        self.depends_on, self.dependency_rules = compile_dependencies(name, depends_on)
        self.params = text_params(params)
        self.enabled = enabled

        # SLA: "07:30 America/New_York" -> deadline + timezone
        self.sla_deadline: str = ""
        self.sla_timezone: str = ""
        if sla:
            parts = sla.split(" ", 1)
            self.sla_deadline = parts[0]
            self.sla_timezone = parts[1] if len(parts) > 1 else "UTC"

        # DAG state
        self._nodes: dict[str, dict[str, Any]] = {}
        self._edges: list[_Edge] = []
        self._branches: dict[str, dict[str, list[str]]] = {}
        self._node_order: list[str] = []
        self._node_id_counters: dict[str, int] = {}
        # Mapped groups (ADR-050 phase 2, IR 2.3). Nodes and edges are stored
        # flat in _nodes/_edges so all the usual wiring, ref validation and
        # conditional-routing checks apply to inner nodes unchanged; group
        # membership is recorded here and the subgraph is nested back into its
        # group node only at serialize time (to_json). _group_stack is the
        # groups currently open (innermost last) during a `with group(...)`
        # block; _node_group maps a node to its immediate enclosing group;
        # _group_collect holds each group node's collect mode.
        self._group_stack: list[str] = []
        self._node_group: dict[str, str] = {}
        self._group_collect: dict[str, str] = {}
        # Task bundles attached by @task(package="bundle") (ADR-031): the
        # content-addressed project archives the code nodes reference by
        # digest. They ride sideband -- to_json() stays pure IR -- and are
        # uploaded ahead of the pipeline by deployers (Client.deploy / brokoli deploy).
        self._bundles: dict[str, "Any"] = {}
        # ADR-032 rollout step 3 (#439): pipeline-level parameter
        # declarations inferred from @task keyword defaults/annotations
        # (interface_inference.infer_task_interface), keyed by name.
        # Distinct from any node's own interface -- this is what
        # to_json() serializes as the pipeline's top-level "parameters".
        self._parameters: dict[str, dict[str, Any]] = {}

    def _merge_parameter(self, name: str, declaration: dict[str, Any]) -> None:
        """Register an inferred pipeline parameter, or confirm an
        identical re-declaration from a second task reusing the same
        keyword name. A same-name/different-type collision across two
        tasks is almost certainly two unrelated concepts sharing a
        keyword name by accident, not a legitimate shared parameter --
        raise rather than silently keep whichever declaration came
        first."""
        existing = self._parameters.get(name)
        if existing is not None and existing != declaration:
            raise PipelineError(
                f"Parameter {name!r} was inferred with two different declarations "
                f"({existing!r} vs {declaration!r}) from different @task functions. "
                "Give the parameters different names, or pass an explicit "
                "interface=... to make one of them opt out of inference."
            )
        self._parameters[name] = declaration

    def _attach_bundle(self, bundle: "Any") -> None:
        """Register a packaged task bundle with this pipeline (deduplicated
        by digest, so the same bundle referenced by several nodes uploads
        exactly once)."""
        self._bundles[bundle.digest] = bundle

    @property
    def task_bundles(self) -> tuple["Any", ...]:
        """The packaged task bundles this pipeline carries, keyed in
        document order: one per distinct digest."""
        return tuple(self._bundles.values())

    def __repr__(self) -> str:
        return f"Pipeline({self.name!r}, nodes={len(self._nodes)}, edges={len(self._edges)})"

    # -- Context manager --------------------------------------------------

    def __enter__(self) -> "Pipeline":
        # Save the token so __exit__ can restore whatever pipeline (if any)
        # was being authored before this block -- nesting-safe, unlike
        # setting a global to None on exit.
        self._context_token = _current_pipeline_var.set(self)
        return self

    def __exit__(self, *args: object) -> None:
        token = self.__dict__.pop("_context_token", None)
        if token is not None:
            _current_pipeline_var.reset(token)

    # -- DAG mutation ------------------------------------------------------

    def _validate_refs(self, refs: list[NodeRef]) -> None:
        """Require refs to be real nodes owned by this pipeline."""
        for ref in refs:
            if not isinstance(ref, NodeRef):
                raise PipelineError(f"Expected a NodeRef input, got {type(ref).__name__}.")
            if ref.pipeline is not self:
                raise PipelineError("Nodes from different pipelines cannot be connected.")
            if ref.node_id not in self._nodes:
                raise PipelineError(f"Node {ref.node_id!r} does not exist in its owning pipeline.")

    @contextmanager
    def _transaction(self, items: list[Any]):
        """Roll back graph, allocator, and lazy-wrapper state on failure."""
        nodes_before = dict(self._nodes)
        edges_before = list(self._edges)
        order_before = list(self._node_order)
        branches_before = {
            node_id: {branch: list(destinations) for branch, destinations in branch_map.items()}
            for node_id, branch_map in self._branches.items()
        }
        counters_before = dict(self._node_id_counters)
        parameters_before = dict(self._parameters)
        node_group_before = dict(self._node_group)
        group_collect_before = dict(self._group_collect)
        cached_refs: list[tuple[Any, Optional[NodeRef]]] = []

        def capture(item: Any) -> None:
            if isinstance(item, (list, tuple)):
                for child in item:
                    capture(child)
            elif hasattr(item, "_auto_ref"):
                cached_refs.append((item, item._auto_ref))

        capture(items)
        try:
            yield
        except Exception:
            self._nodes = nodes_before
            self._edges = edges_before
            self._node_order = order_before
            self._branches = branches_before
            self._node_id_counters = counters_before
            self._parameters = parameters_before
            self._node_group = node_group_before
            self._group_collect = group_collect_before
            for item, cached_ref in cached_refs:
                item._auto_ref = cached_ref
            raise

    def _snapshot_graph(self) -> dict[str, Any]:
        """A deep-enough copy of the graph state a ``group(...)`` block may
        touch, so an exception inside the block leaves the pipeline as it was."""
        return {
            "nodes": dict(self._nodes),
            "edges": list(self._edges),
            "order": list(self._node_order),
            "branches": {
                nid: {b: list(dests) for b, dests in bm.items()}
                for nid, bm in self._branches.items()
            },
            "counters": dict(self._node_id_counters),
            "parameters": dict(self._parameters),
            "node_group": dict(self._node_group),
            "group_collect": dict(self._group_collect),
            "group_stack": list(self._group_stack),
        }

    def _restore_graph(self, snap: dict[str, Any]) -> None:
        self._nodes = snap["nodes"]
        self._edges = snap["edges"]
        self._node_order = snap["order"]
        self._branches = snap["branches"]
        self._node_id_counters = snap["counters"]
        self._parameters = snap["parameters"]
        self._node_group = snap["node_group"]
        self._group_collect = snap["group_collect"]
        self._group_stack = snap["group_stack"]

    def _finalize_group(self, gid: str, over_refs: list["NodeRef"]) -> None:
        """Validate a just-closed group's subgraph and wire its single input.

        Mirrors core's structural rules (engine/group.go) so the author sees
        the fault locally rather than at deploy: at least one inner node, and
        exactly one entry (no inner input) and one terminal (its output). The
        group's incoming edge(s) -- from the collection(s) its map ranges over
        -- are added now, once the subgraph is known good."""
        name = self._nodes[gid]["name"]
        members = [nid for nid in self._node_order if self._node_group.get(nid) == gid]
        if not members:
            raise PipelineError(
                f"Group {name!r} has no inner nodes; a group needs at least one. "
                "Build the group's body inside the `with group(...)` block."
            )
        incoming = dict.fromkeys(members, 0)
        outgoing = dict.fromkeys(members, 0)
        for from_id, to_id, *_ in self._edges:
            if self._node_group.get(from_id) == gid and self._node_group.get(to_id) == gid:
                outgoing[from_id] += 1
                incoming[to_id] += 1
        entries = [nid for nid in members if incoming[nid] == 0]
        terminals = [nid for nid in members if outgoing[nid] == 0]
        if len(entries) != 1:
            names = ", ".join(repr(self._nodes[n]["name"]) for n in entries) or "none"
            raise PipelineError(
                f"Group {name!r} must have exactly one entry node -- one inner node "
                f"with no input from inside the group, which receives each item -- "
                f"got {len(entries)} ({names}). Wire the group's inner nodes into a "
                "single chain so one is the entry."
            )
        if len(terminals) != 1:
            names = ", ".join(repr(self._nodes[n]["name"]) for n in terminals) or "none"
            raise PipelineError(
                f"Group {name!r} must have exactly one terminal node -- the inner "
                f"node whose output becomes the group's output -- got {len(terminals)} "
                f"({names}). Converge the group's inner nodes to a single output."
            )
        for ref in over_refs:
            self._add_edge(ref, gid)

    def _allocate_node_id(self, name: str, node_key: Optional[str] = None) -> str:
        """Allocate a deterministic logical node ID owned by this pipeline."""
        if node_key is not None:
            if not isinstance(node_key, str) or not _NODE_KEY_PATTERN.fullmatch(node_key):
                raise PipelineError("node_key must match ^[a-z][a-z0-9_-]{0,63}$ exactly")
            if node_key in self._nodes:
                raise PipelineError(f"Duplicate node id {node_key!r}.")
            return node_key

        base = _make_id(name)
        counter = self._node_id_counters.get(base, 0)
        while True:
            counter += 1
            candidate = f"{base}_{counter}"
            if candidate not in self._nodes:
                self._node_id_counters[base] = counter
                return candidate

    def _add_node(
        self,
        node_id: str,
        node_type: str,
        name: str,
        config: dict[str, Any],
        capabilities: list[str] | None = None,
        interface: dict[str, Any] | None = None,
    ) -> None:
        """Register a node.

        *capabilities* defaults to the lookup in ``NODE_TYPE_CAPABILITIES``
        for *node_type*. Callers that register decorator-based nodes (which
        always use the literal type ``"code"``) pass an explicit override
        so the capability reflects the decorator (``@source``, ``@sink``,
        ...) rather than the generic code-node default.

        *interface* is the ADR-032 rollout step 3 node interface (inferred
        or explicit) -- omitted from the node record entirely when
        ``None``, the same "absent means unproven, not an empty claim"
        treatment ``infer_task_interface`` itself uses.
        """
        if node_id in self._nodes:
            raise PipelineError(
                f"Duplicate node id {node_id!r} (name={name!r}). Each node must have a unique id."
            )
        # Inside a group, only a nested group may map: core refuses a non-group
        # inner node that carries a map block (ADR-050 phase 2). Refuse it here
        # with a message that names the node, rather than let the server do it.
        if self._group_stack and node_type != "group" and "map" in config:
            raise PipelineError(
                f"Node {name!r} is inside a group and carries a map=... block, "
                "but only a nested group maps in this version. Map the whole "
                "group instead, or move this node out of the group."
            )
        if self._group_stack and "after_read" in config:
            raise PipelineError(
                f"Node {name!r} is inside a group and has after_read: each item "
                "of the group would move the file. Read it outside the group."
            )
        self._nodes[node_id] = {
            "id": node_id,
            "type": node_type,
            "name": name,
            "config": config,
            "capabilities": list(capabilities)
            if capabilities is not None
            else _capabilities_for(node_type),
            "interface": interface,
        }
        self._node_order.append(node_id)
        # Record which group (if any) this node belongs to, so to_json() can
        # nest it back under its group node. A group node opened right now is
        # itself a member of whatever group encloses it (nesting), which is the
        # current top of the stack -- the new group's id is pushed only after
        # this call returns, so the group node is tagged with its parent here.
        if self._group_stack:
            self._node_group[node_id] = self._group_stack[-1]
        _record_node_site(node_id)

    def _add_edge(
        self, source: NodeRef, to_id: str, condition: bool | None = None, to_port: str = ""
    ) -> None:
        from_id = source.node_id
        if from_id not in self._nodes or to_id not in self._nodes:
            raise PipelineError("Nodes from different pipelines cannot be connected.")
        # An edge must stay within one scope: both endpoints in the same group,
        # or both at the top level. A group node is the only boundary between a
        # subgraph and the rest -- its inner nodes reach the outside only
        # through it, never by a direct edge (ADR-050 phase 2). This catches
        # wiring a node inside a group to one outside it, which would otherwise
        # produce an edge the server cannot place in either graph.
        if self._node_group.get(from_id) != self._node_group.get(to_id):
            raise PipelineError(
                f"Edge {from_id!r} -> {to_id!r} crosses a group boundary. A node "
                "inside a group connects to the outside only through the group "
                "itself; wire the group's input (its map=over=...) and consume "
                "the group's output downstream of the group."
            )
        if condition is not None and type(condition) is not bool:
            raise PipelineError("Edge condition must be true, false, or omitted.")
        edge = _Edge(from_id, to_id, condition, source.port, to_port)
        for existing in self._edges:
            if existing.from_id != from_id or existing.to_id != to_id:
                continue
            if existing == edge:
                return
            if existing.condition != condition:
                raise PipelineError(
                    f"Edge {from_id!r} -> {to_id!r} cannot belong to multiple branches."
                )
        self._check_ports(edge)
        self._edges.append(edge)

    def _check_ports(self, edge: _Edge) -> None:
        """Refuse an edge that leaves open which output or input it is of."""
        outputs = self._task_ports(edge.from_id, "outputs")
        if outputs and (edge.from_port or tasknode.RESULT) not in outputs:
            raise PipelineError(
                f"Node {edge.from_id!r} has the outputs {', '.join(outputs)}. Say which one goes to "
                f"{edge.to_id!r}, such as {edge.from_id}[{next(iter(outputs))!r}]."
            )
        inputs = self._task_ports(edge.to_id, "inputs")
        if inputs is None:
            return
        port = edge.to_port or tasknode.INPUT
        if port not in inputs:
            raise PipelineError(
                f"Node {edge.to_id!r} has "
                + (f"the inputs {', '.join(inputs)}" if inputs else "no input")
                + ". Give them by name when you call the task."
            )
        if "map" not in self._nodes[edge.to_id]["config"] and any(
            e.to_id == edge.to_id and (e.to_port or tasknode.INPUT) == port for e in self._edges
        ):
            raise PipelineError(
                f"Two nodes go into the input {port!r} of {edge.to_id!r}, which takes one. Use "
                "union(...) to make one of them, or a task with an argument for each."
            )

    def _value_of(self, ref: Any) -> Optional[dict[str, Any]]:
        """What *ref* stands for, if that is one value or a file of a task."""
        if not isinstance(ref, NodeRef) or ref.node_id not in self._nodes:
            return None
        ports = self._task_ports(ref.node_id, "outputs") or {}
        value = ports.get(ref.port or tasknode.RESULT, {}).get("value", {})
        return value if value.get("kind") in ("scalar", "artifact") else None

    def _task_ports(self, node_id: str, group: str) -> Optional[dict[str, Any]]:
        """The ports that a ``task`` node declares, or None for another node."""
        node = self._nodes[node_id]
        return node["interface"][group] if node["type"] == "task" else None

    # -- Serialization -----------------------------------------------------

    def to_json(self) -> dict[str, Any]:
        """Convert pipeline to Brokoli API JSON format with auto-layout."""
        self._validate_conditional_routing()
        positions = self._auto_layout()

        # Group members (ADR-050 phase 2) are stored flat; nest them back under
        # their group node here, so only top-level nodes appear at the top and
        # each group carries its own nodes/edges/collect. Membership is one
        # level deep, so a recursive serializer handles nesting.
        members_by_group: dict[str, list[str]] = {}
        for nid in self._node_order:
            gid = self._node_group.get(nid)
            if gid is not None:
                members_by_group.setdefault(gid, []).append(nid)

        def _serialize(nid: str) -> dict[str, Any]:
            node = self._nodes[nid]
            node_data: dict[str, Any] = {
                "id": node["id"],
                "type": node["type"],
                "name": node["name"],
                "config": copy.deepcopy(node["config"]),
                "capabilities": list(node.get("capabilities") or _capabilities_for(node["type"])),
                "position": positions.get(nid, {"x": 0, "y": 0}),
            }
            if node.get("interface") is not None:
                node_data["interface"] = copy.deepcopy(node["interface"])
            self._annotate_schema_hint(node, node_data)
            if node["type"] == "group":
                node_data["collect"] = self._group_collect.get(nid, "union")
                node_data["nodes"] = [_serialize(c) for c in members_by_group.get(nid, [])]
                node_data["edges"] = [
                    edge.to_json()
                    for edge in self._edges
                    if self._node_group.get(edge.from_id) == nid
                    and self._node_group.get(edge.to_id) == nid
                ]
            return node_data

        nodes: list[dict[str, Any]] = [
            _serialize(nid) for nid in self._node_order if self._node_group.get(nid) is None
        ]

        uses_task_interfaces = bool(self._parameters) or any(
            n.get("interface") is not None for n in self._nodes.values()
        )
        has_group = any(n["type"] == "group" for n in self._nodes.values())
        result: dict[str, Any] = {
            "pipeline_id": self.pipeline_id,
            "name": self.name,
            "description": self.description,
            "schedule": self.schedule,
            "enabled": self.enabled,
            "ir_version": (
                MAPPED_GROUPS_IR_VERSION
                if has_group
                else TASK_INTERFACE_IR_VERSION
                if uses_task_interfaces
                else CONDITIONAL_ROUTING_IR_VERSION
                if any(edge.condition is not None for edge in self._edges)
                else IR_VERSION
            ),
            "nodes": nodes,
            "edges": [
                edge.to_json()
                for edge in self._edges
                if self._node_group.get(edge.from_id) is None
                and self._node_group.get(edge.to_id) is None
            ],
            "tags": self.tags,
            "depends_on": self.depends_on,
        }

        if self.dependency_rules:
            result["dependency_rules"] = copy.deepcopy(self.dependency_rules)
        if self.params:
            result["params"] = dict(self.params)

        if self.schedule_timezone:
            result["schedule_timezone"] = self.schedule_timezone

        # Omitted unless set: servers older than the data_intervals
        # feature have fail-closed decoders that would 400 on the field.
        # Deploy preflight refuses those servers first with a clear
        # message (see brokoli/compatibility.py).
        if self.catch_up:
            result["catchup"] = True
        # The default is left out for the same reason.
        if self.overlap != "allow":
            result["overlap"] = self.overlap

        if self.sla_deadline:
            result["sla_deadline"] = self.sla_deadline
            result["sla_timezone"] = self.sla_timezone

        hooks = self._build_hooks()
        if hooks:
            result["hooks"] = hooks

        if self.webhook:
            result["webhook_token"] = ""  # server will generate

        # ADR-032 rollout step 3: pipeline-level parameters inferred from
        # @task keyword defaults/annotations. Omitted unless non-empty,
        # matching every other optional field here -- a pipeline that
        # never used typed task parameters compiles identically to before.
        if self._parameters:
            result["parameters"] = copy.deepcopy(self._parameters)

        return result

    def to_normalized_json(self) -> dict[str, Any]:
        """Return normalized IR for snapshots and semantic comparisons."""
        from brokoli.ir import normalize_ir

        return normalize_ir(self.to_json())

    def to_yaml(self) -> str:
        """Convert pipeline to YAML format.

        Produces clean, human-readable YAML without escape sequences.
        Scripts in code nodes are rendered as YAML block scalars (``|``).

        Example::

            with Pipeline("my-pipeline") as p:
                source_db("Load", query="SELECT 1", conn_id="pg")

            print(p.to_yaml())
        """
        try:
            import yaml
        except ImportError:
            raise ImportError("PyYAML is required for YAML output. Install it: pip install pyyaml")

        data = self.to_json()

        # Custom representer: render multi-line strings as block scalars (|)
        # so scripts, queries, etc. appear clean without \\n escapes.
        def _str_representer(dumper: yaml.Dumper, value: str) -> yaml.ScalarNode:
            if "\n" in value:
                return dumper.represent_scalar("tag:yaml.org,2002:str", value, style="|")
            return dumper.represent_scalar("tag:yaml.org,2002:str", value)

        class _CleanDumper(yaml.Dumper):
            pass

        _CleanDumper.add_representer(str, _str_representer)

        return yaml.dump(
            data,
            Dumper=_CleanDumper,
            default_flow_style=False,
            sort_keys=False,
            allow_unicode=True,
            width=120,
        )

    # -- Private helpers ---------------------------------------------------

    def _condition_inputs(self, node_id: str) -> int:
        """The inputs of a condition. The first node of a group reads the item,
        and no edge says so."""
        incoming = sum(1 for _, to_id, *_ in self._edges if to_id == node_id)
        return 1 if incoming == 0 and node_id in self._node_group else incoming

    def _validate_conditional_routing(self) -> None:
        conditional_sources = {
            from_id for from_id, _, condition, *_ in self._edges if condition is not None
        }
        if not conditional_sources:
            return

        adjacency: dict[str, list[str]] = {node_id: [] for node_id in self._nodes}
        reverse_adjacency: dict[str, list[str]] = {node_id: [] for node_id in self._nodes}
        for from_id, to_id, *_ in self._edges:
            adjacency.setdefault(from_id, []).append(to_id)
            reverse_adjacency.setdefault(to_id, []).append(from_id)

        for source_id in conditional_sources:
            node = self._nodes.get(source_id)
            if node is None or node.get("type") != "condition":
                raise PipelineError(
                    f"Conditional edge source {source_id!r} must be a condition node."
                )
            incoming = self._condition_inputs(source_id)
            if incoming != 1:
                raise PipelineError(
                    f"Condition node {source_id!r} must have exactly one input; got {incoming}."
                )
            expression = node.get("config", {}).get("expression", "")
            if not isinstance(expression, str) or not expression.strip():
                raise PipelineError(
                    f"Condition node {source_id!r} requires a non-empty expression."
                )

            ancestors = list(reverse_adjacency.get(source_id, ()))
            visited_ancestors: set[str] = set()
            while ancestors:
                node_id = ancestors.pop()
                if node_id in visited_ancestors:
                    continue
                visited_ancestors.add(node_id)
                if self._nodes.get(node_id, {}).get("type") == "condition":
                    raise PipelineError(
                        "Nested conditional routing is not supported; condition "
                        f"node {source_id!r} is downstream of {node_id!r}."
                    )
                ancestors.extend(reverse_adjacency.get(node_id, ()))

            for from_id, to_id, condition, *_ in self._edges:
                if from_id == source_id and condition is None:
                    raise PipelineError(
                        f"Condition node edge {source_id!r} -> {to_id!r} "
                        "must use .when() or .otherwise()."
                    )

            stack = list(adjacency.get(source_id, ()))
            visited: set[str] = set()
            while stack:
                node_id = stack.pop()
                if node_id in visited:
                    continue
                visited.add(node_id)
                if self._nodes.get(node_id, {}).get("type") == "condition":
                    raise PipelineError(
                        "Nested conditional routing is not supported; condition "
                        f"node {node_id!r} is downstream of {source_id!r}."
                    )
                stack.extend(adjacency.get(node_id, ()))

    @staticmethod
    def _annotate_schema_hint(
        node: dict[str, Any],
        node_data: dict[str, Any],
    ) -> None:
        """Add ``_schema_hint`` to source nodes for downstream inference."""
        if "source" not in node.get("capabilities", ()):
            return
        if node["type"] == "source_db" and "query" in node["config"]:
            node_data["config"]["_schema_hint"] = "query_result"
            return
        if node["type"] == "source_api":
            node_data["config"]["_schema_hint"] = "api_response"

    def _build_hooks(self) -> dict[str, dict[str, Any]]:
        # Hooks are pre-normalized by _coerce_hook at construction; emit
        # them as-is. (They used to be replaced by an empty webhook
        # placeholder here, discarding whatever the user passed.)
        hooks: dict[str, dict[str, Any]] = {}
        for hook_name in _HOOK_NAMES:
            value = getattr(self, hook_name, None)
            if value is not None:
                hooks[hook_name] = dict(value)
        return hooks

    def _auto_layout(self) -> dict[str, dict[str, int]]:
        """Compute positions via topological sort (left-to-right layers)."""
        if not self._nodes:
            return {}

        # Build adjacency and in-degree maps.
        in_degree: dict[str, int] = {nid: 0 for nid in self._nodes}
        adj: dict[str, list[str]] = {nid: [] for nid in self._nodes}
        for from_id, to_id, *_ in self._edges:
            if from_id not in adj or to_id not in in_degree:
                continue
            adj[from_id].append(to_id)
            in_degree[to_id] += 1

        # Kahn's algorithm -> layers.
        layers: list[list[str]] = []
        queue = [nid for nid, deg in in_degree.items() if deg == 0]
        visited: set[str] = set()

        while queue:
            layers.append(list(queue))
            visited.update(queue)
            next_queue: list[str] = []
            for nid in queue:
                for dep in adj[nid]:
                    in_degree[dep] -= 1
                    if in_degree[dep] == 0 and dep not in visited:
                        next_queue.append(dep)
            queue = next_queue

        # Assign positions: x by layer, y centered vertically.
        positions: dict[str, dict[str, int]] = {}
        for layer_idx, layer in enumerate(layers):
            x = LAYOUT_X_ORIGIN + layer_idx * LAYOUT_X_GAP
            total_height = (len(layer) - 1) * LAYOUT_Y_GAP
            start_y = max(LAYOUT_Y_MIN, LAYOUT_Y_CENTER - total_height // 2)
            for i, nid in enumerate(layer):
                positions[nid] = {"x": x, "y": start_y + i * LAYOUT_Y_GAP}

        # Place any disconnected nodes that Kahn's didn't visit.
        for nid in self._nodes:
            if nid not in positions:
                positions[nid] = {
                    "x": LAYOUT_X_ORIGIN,
                    "y": LAYOUT_Y_MIN + len(positions) * LAYOUT_Y_GAP,
                }

        return positions


# -- Mapped groups (ADR-050 phase 2, IR 2.3) ------------------------------

_COLLECT_MODES: tuple[str, ...] = ("union", "none", "list")


@contextmanager
def group(
    name: str,
    *,
    map: "Map",
    collect: str = "union",
    node_key: Optional[str] = None,
) -> "Iterator[NodeRef]":
    """A named subgraph, run once per item of an upstream collection.

    Use it as a context manager inside a ``with Pipeline(...)`` block. Every
    node created in the body belongs to the group; the group runs that whole
    subgraph once per item of the collection its ``map`` ranges over, and
    ``collect`` says how the per-item outputs become the group's one output.
    The group reference the ``with`` binds is an ordinary node downstream::

        with Pipeline("per-table-load") as p:
            tables = source_db("List tables", query="...", conn_id="warehouse")
            with group(
                "Per table",
                map=Map(over=tables, key="table_name", on_item_failure="continue"),
                collect="union",
            ) as per_table:
                read = code("Read one table", script="output_data = {...}")
                transform("Shape", input=read, rules=[])
            sink_db("Write all", input=per_table, table="all_tables", conn_id="warehouse")

    The subgraph must have exactly one entry node (one inner node with no
    input from inside the group; it receives each item) and one terminal node
    (whose output is the group's output). An inner node reaches the outside
    only through the group itself -- wiring one directly to a node outside the
    group is an error.

    Args:
        name: The group's display name.
        map: A :class:`~brokoli.Map` naming the collection(s) to map over.
            Required: a group that does not map is not supported in this
            version.
        collect: How the per-item outputs combine. ``"union"`` (the default)
            concatenates them into one dataset; ``"none"`` discards them (a
            group run for its sinks' side effects); ``"list"`` makes one row
            per item so a later group can map over the result again.
        node_key: An explicit, stable id for the group node (otherwise one is
            derived from the name).

    A server that does not advertise the ``mapped-groups`` execution feature
    refuses the deploy -- a server without the group executor would otherwise
    ignore the subgraph and run a wrong pipeline.
    """
    pipeline = Pipeline.current()
    if pipeline is None:
        raise PipelineError("group(...) must be used inside a `with Pipeline(...)` block.")
    if not isinstance(name, str) or not name.strip():
        raise PipelineError("group(name=...) needs a non-empty name.")
    if collect not in _COLLECT_MODES:
        raise PipelineError(
            f"group(collect=...) must be one of {', '.join(_COLLECT_MODES)}, got {collect!r}"
        )
    if map is None:
        raise PipelineError(
            "group(map=...) is required: a group that does not map is not "
            "supported in this version."
        )
    if not isinstance(map, Map):
        raise PipelineError(f"group(map=...) must be a brokoli.Map, got {type(map).__name__}")

    # The collection(s) the group ranges over must be real nodes reachable in
    # the current scope; validate before opening so a bad over fails early.
    over_refs = map.refs()
    pipeline._validate_refs(over_refs)

    gid = pipeline._allocate_node_id(name, node_key)
    config: dict[str, Any] = {"map": map.to_config()}

    snapshot = pipeline._snapshot_graph()
    pipeline._add_node(gid, "group", name, config, capabilities=_capabilities_for("group"))
    pipeline._group_collect[gid] = collect
    pipeline._group_stack.append(gid)
    try:
        yield NodeRef(gid, pipeline)
    except BaseException:
        pipeline._restore_graph(snapshot)
        raise
    finally:
        if pipeline._group_stack and pipeline._group_stack[-1] == gid:
            pipeline._group_stack.pop()

    # Normal completion: the body ran without error. Validate the subgraph and
    # wire the group's single input edge(s) from the mapped collection(s).
    pipeline._finalize_group(gid, over_refs)

"""Pipeline validation — catch errors at deploy time, not runtime."""

from __future__ import annotations

import datetime
import json
import posixpath
import re
import urllib.error
import urllib.request
from typing import Any, Callable, Iterator

from brokoli.mapping import MAPPABLE_SINKS
from brokoli.pagination import VALID_PAGINATION_STRATEGIES
from brokoli.parsing import ParseError  # noqa: F401 — re-exported for consumers
from brokoli.pipeline import NODE_TYPES
from brokoli.taskbundle import FORMAT as TASK_BUNDLE_FORMAT
from brokoli.tasknode import FORMAT as TASK_NODE_FORMAT

REQUEST_TIMEOUT = 10
# The server gives its plugins 30 seconds to answer.
PLUGIN_TIMEOUT = 40

ALLOWED_DBT_COMMANDS = {"run", "test", "build", "seed", "snapshot", "compile", "ls"}

VALID_SOURCE_API_RESPONSES = {"dataset", "scalar", "artifact"}
EXECUTION_PROFILE_VERSION = 1
VALID_JOIN_COLLISION_POLICIES = {"error", "prefix", "alias"}

# Node types the server refuses an outgoing edge from: a sink writes the
# data out and a notify/migrate node is terminal, so none of them produces
# anything a downstream node could consume (core engine/validate.go,
# validateEdgeSemantics). This is a type set, matching the server's own
# switch -- a decorator @sink (type "code") is deliberately not included,
# exactly as the server leaves it out.
_NO_OUTGOING_EDGE_TYPES = {"sink_file", "sink_db", "sink_api", "notify", "migrate"}

# A pipeline of several nodes may hold these without an edge. The server
# accepts a call so since 0.32.
_STANDALONE_TYPES = {"migrate", "call"}


class ValidationIssue:
    """A single validation issue."""

    def __init__(self, node_name: str, field: str, message: str, severity: str = "error") -> None:
        self.node_name = node_name
        self.field = field
        self.message = message
        self.severity = severity

    def __str__(self) -> str:
        prefix = "ERROR" if self.severity == "error" else "WARN"
        if self.node_name:
            return f"[{prefix}] {self.node_name}: {self.message}"
        return f"[{prefix}] Pipeline: {self.message}"


class ValidationResult:
    """Collection of validation errors/warnings."""

    def __init__(self) -> None:
        self.errors: list[ValidationIssue] = []
        self.warnings: list[ValidationIssue] = []

    def add_error(self, node_name: str, field: str, message: str) -> None:
        self.errors.append(ValidationIssue(node_name, field, message, "error"))

    def add_warning(self, node_name: str, field: str, message: str) -> None:
        self.warnings.append(ValidationIssue(node_name, field, message, "warning"))

    @property
    def valid(self) -> bool:
        return len(self.errors) == 0

    def print_report(self) -> None:
        for e in self.errors:
            print(f"  ✗ {e}")
        for w in self.warnings:
            print(f"  ! {w}")
        if self.valid and not self.warnings:
            print("  ✓ All checks passed")


# ── Per-node-type validators ──────────────────────────────────────────────────
#
# Each validator receives (node_name, config, result) and adds errors/warnings.
# Early-return style: check required fields and bail.


def _validate_source_db(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("query"):
        result.add_error(name, "query", "Source DB requires a 'query'")
    if not config.get("conn_id") and not config.get("uri"):
        result.add_error(name, "conn_id", "Source DB requires 'conn_id' or 'uri'")


def _validate_source_api(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("url"):
        result.add_error(name, "url", "Source API requires a 'url'")

    response = config.get("response", "dataset")
    if response not in VALID_SOURCE_API_RESPONSES:
        result.add_error(
            name,
            "response",
            f"Source API 'response' must be one of {sorted(VALID_SOURCE_API_RESPONSES)}, "
            f"got {response!r}",
        )

    records = config.get("records")
    value_path = config.get("value_path")
    if records is not None and value_path is not None:
        result.add_error(
            name,
            "records",
            "Source API cannot set both 'records' and 'value_path' — "
            "'records' extracts a list for response='dataset', 'value_path' "
            "extracts a single value for response='scalar'; use only one",
        )

    pagination = config.get("pagination")
    if pagination is not None:
        if response != "dataset":
            result.add_error(
                name,
                "pagination",
                f"Source API 'pagination' requires response='dataset' (got response={response!r})",
            )
        if not isinstance(pagination, dict):
            result.add_error(
                name,
                "pagination",
                "Source API 'pagination' must be a dict-shaped config "
                "(build it with brokoli.pagination.offset_pages(...) or similar)",
            )
        else:
            strategy = pagination.get("strategy")
            if strategy not in VALID_PAGINATION_STRATEGIES:
                result.add_error(
                    name,
                    "pagination",
                    f"Unknown pagination strategy {strategy!r}. Must be one of "
                    f"{sorted(VALID_PAGINATION_STRATEGIES)}",
                )

    execution = config.get("execution")
    if execution is not None:
        if not isinstance(execution, dict):
            result.add_error(name, "execution", "Source API 'execution' must be a dict")
        else:
            marker = execution.get("profile")
            strict = False
            if marker is not None:
                if not isinstance(marker, dict):
                    result.add_error(
                        name, "execution.profile", "Execution profile must be an object"
                    )
                else:
                    if marker.get("version") != EXECUTION_PROFILE_VERSION:
                        result.add_error(
                            name,
                            "execution.profile.version",
                            "Unsupported execution profile version",
                        )
                    if not isinstance(marker.get("name"), str) or not marker.get("name"):
                        result.add_error(
                            name, "execution.profile.name", "Execution profile name is required"
                        )
                    strict = marker.get("strict", False)
                    if not isinstance(strict, bool):
                        result.add_error(
                            name,
                            "execution.profile.strict",
                            "Execution profile strict must be boolean",
                        )
            for field in ("max_concurrency", "checkpoint_every", "page_max_retries"):
                value = execution.get(field)
                if value is not None and (
                    not isinstance(value, int) or isinstance(value, bool) or value < 1
                ):
                    result.add_error(
                        name, f"execution.{field}", f"{field} must be a positive integer"
                    )
            rps = execution.get("requests_per_second")
            if rps is not None and (
                not isinstance(rps, (int, float)) or isinstance(rps, bool) or rps <= 0
            ):
                result.add_error(
                    name, "execution.requests_per_second", "requests_per_second must be positive"
                )
            strategy = pagination.get("strategy") if isinstance(pagination, dict) else None
            if (
                strict
                and strategy in {"cursor", "next_link", "link_header"}
                and execution.get("max_concurrency", 1) > 1
            ):
                result.add_error(
                    name,
                    "execution.max_concurrency",
                    f"strict execution profile requests concurrency for sequential pagination strategy {strategy}",
                )


def _validate_source_file(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("path"):
        result.add_error(name, "path", "Source File requires a 'path'")
    _validate_file_pick(name, config, result)
    _validate_after_read(name, config, result)


def _validate_file_pick(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    """Mirrors core's ``filePickErrors`` (engine/file_pick.go)."""
    pick = config.get("pick")
    if pick is None or pick == "":
        return
    if pick != "newest":
        result.add_error(name, "pick", f"pick {pick!r} is not supported: use 'newest'")
        return
    path = config.get("path")
    # A variable's value is not known yet, and may hold a slash.
    if not isinstance(path, str) or not path or "${" in path:
        return
    directory, _, pattern = path.rpartition("/")
    if not pattern:
        result.add_error(name, "path", f"path {path!r} ends in a slash: name the file to look for")
    elif "*" in directory or "?" in directory:
        result.add_error(
            name,
            "path",
            f"path {path!r} has a wildcard in a directory: only the file name can be a pattern",
        )


def _validate_after_read(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    """Mirrors core's ``fileArchiveErrors`` (engine/file_archive.go)."""
    after = config.get("after_read")
    if after is None:
        return
    if not isinstance(after, dict) or set(after) - {"move_to"}:
        result.add_error(
            name, "after_read", 'after_read must be an object such as {"move_to": "archive/"}'
        )
        return
    directory = after.get("move_to")
    if not isinstance(directory, str) or not directory.strip():
        result.add_error(
            name, "after_read", "after_read.move_to must name the directory the file moves to"
        )
        return
    directory, path = directory.strip(), config.get("path")
    if ".." in directory.split("/"):
        result.add_error(name, "after_read", "after_read.move_to: '..' is not allowed")
    elif (
        isinstance(path, str)
        and path
        and "${" not in directory + path
        and _clean_dir(directory) == _clean_dir(posixpath.dirname(path))
    ):
        result.add_error(
            name,
            "after_read",
            f"after_read.move_to {directory!r} is the directory the file is read from",
        )


def _clean_dir(path: str) -> str:
    """``path`` as Go's ``path.Clean`` writes it: normpath keeps a leading
    double slash, which that makes one."""
    cleaned = posixpath.normpath(path or ".")
    return cleaned[1:] if cleaned.startswith("//") else cleaned


_ITEM_REFERENCE = re.compile(r"\$\{item\.[^}]*\}")


def _item_reference_in(value: Any) -> bool:
    """Whether a config value, or a key in it, has an ``${item.x}``."""
    if isinstance(value, str):
        return _ITEM_REFERENCE.search(value) is not None
    if isinstance(value, dict):
        return any(_item_reference_in(k) or _item_reference_in(v) for k, v in value.items())
    if isinstance(value, (list, tuple)):
        return any(_item_reference_in(v) for v in value)
    return False


def _validate_mapped_sink(
    name: str, node_type: str, config: dict[str, Any], result: ValidationResult
) -> None:
    """Mirrors core's ``mappedSinkErrors`` (engine/map_sink.go). Where a
    sink_api may use an item's values is left to the server."""
    used = [key for key, value in config.items() if key != "map" and _item_reference_in(value)]
    if "map" not in config:
        for key in used:
            result.add_error(
                name, key, f"${{item...}} in '{key}' needs map=Map(...): only an item has values"
            )
        return
    if node_type == "sink_file":
        if config.get("path") and "path" not in used:
            result.add_error(
                name,
                "path",
                "'path' is the same for every item, so each would write over the last; "
                "put an item value in it, such as orders_${item.region}.csv",
            )
        for key in used:
            if key != "path":
                result.add_error(
                    name, key, "On a mapped sink_file, ${item...} can only be in 'path'"
                )
    elif node_type == "sink_db":
        if str(config.get("mode", "")).strip().lower() != "upsert":
            result.add_error(
                name,
                "mode",
                "A mapped sink_db needs mode='upsert': its items commit one by one, "
                "so a resumed run writes some of them again",
            )
        for key in ("create_table", "truncate"):
            if config.get(key) is True:
                result.add_error(
                    name, key, f"'{key}' cannot be used with map: every item would do it"
                )
        for key in used:
            result.add_error(
                name, key, "A sink_db takes no ${item...}: a table name cannot come from data"
            )


# What each transform rule needs, as the server's transformRuleRequirements
# (engine/transform_requirements.go) has it. "a|b" is either of the two.
_TRANSFORM_RULES: dict[str, tuple[str, ...]] = {
    "rename_columns": ("mapping",),
    "rename": ("mapping",),
    "add_column": ("name", "expression"),
    "project": ("projections", "expression_version"),
    "projection": ("projections", "expression_version"),
    "filter_rows": ("condition",),
    "filter": ("condition",),
    "filter_native": ("predicate", "expression_version"),
    "apply_function": ("column", "function"),
    "function": ("column", "function"),
    "replace_values": ("column", "mapping"),
    "replace": ("column", "mapping"),
    "drop_columns": ("columns",),
    "drop": ("columns",),
    "sort": ("columns",),
    "deduplicate": ("columns",),
    "dedup": ("columns",),
    "aggregate": ("group_by", "agg_fields|aggregations"),
    "agg": ("group_by", "agg_fields|aggregations"),
}


def _validate_transform(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    rules = config.get("rules")
    if not rules:
        result.add_warning(
            name, "rules", "Transform has no rules — will pass data through unchanged"
        )
        return
    for i, rule in enumerate(rules, start=1):
        kind = rule.get("type")
        needs = _TRANSFORM_RULES.get(kind)
        if needs is None:
            result.add_error(
                name,
                "rules",
                f"rule {i}: the server has no transform rule {kind!r}. "
                f"It has {', '.join(sorted(_TRANSFORM_RULES))}",
            )
            continue
        for need in needs:
            if not any(rule.get(field) for field in need.split("|")):
                result.add_error(name, "rules", f"rule {i} ({kind}) requires {need.split('|')[0]}")
        for field in ("columns", "group_by"):
            if isinstance(rule.get(field), str):
                result.add_error(name, "rules", f"rule {i} ({kind}): {field} must be a list")


def _validate_quality_check(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("rules"):
        result.add_error(name, "rules", "Quality Check requires at least one rule")


def _is_bundle_digest(value: str) -> bool:
    """Content addresses have the shape core's taskbundle.IsDigest accepts:
    ``sha256:`` + 64 lowercase hex chars."""
    if not value.startswith("sha256:"):
        return False
    return len(value) == 71 and all(c in "0123456789abcdef" for c in value[7:])


_PARAM_REFERENCE = re.compile(r"\$\{param\.[^}]*\}")


def _validate_code(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    script = config.get("script")
    task_bundle = config.get("task_bundle")
    if isinstance(script, str) and (reference := _PARAM_REFERENCE.search(script)) is not None:
        # Mirrors the server's codeScriptParamError (core v0.15.0).
        result.add_error(
            name,
            "script",
            f"Code script contains {reference.group(0)}, which the server does not substitute "
            "in code: whoever starts the run would choose the code. Read params[...] instead",
        )
    for key in ("timeout", "max_memory_mb", "max_cpu_seconds"):
        value = config.get(key)
        if value is not None and (
            isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0
        ):
            result.add_error(name, key, f"Code '{key}' must be a positive number")
    if not script and not task_bundle:
        result.add_error(name, "script", "Code node requires a 'script' or a 'task_bundle'")
    if script and task_bundle:
        result.add_error(
            name,
            "task_bundle",
            "Code node cannot carry both a 'script' and a 'task_bundle' "
            "(they are mutually exclusive on the server)",
        )

    _validate_task_bundle(name, task_bundle, TASK_BUNDLE_FORMAT, result)

    # ``.expand()`` (brokoli-sdk#2) attaches an "expansion" policy block
    # to an otherwise-ordinary "code" node instead of introducing a new
    # node type -- validate its shape here alongside the rest of "code".
    expansion = config.get("expansion")
    if expansion is not None and not expansion.get("over"):
        result.add_error(
            name,
            "expansion",
            "expand() requires at least one keyword mapping a task "
            "parameter to a CollectionRef, e.g. .expand(file=files)",
        )


def _validate_task(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("task_bundle"):
        result.add_error(name, "task_bundle", "Task node requires a 'task_bundle'")
    _validate_task_bundle(name, config.get("task_bundle"), TASK_NODE_FORMAT, result)


def _validate_task_bundle(
    name: str, task_bundle: Any, bundle_format: str, result: ValidationResult
) -> None:
    """Check the reference to a content-addressed archive (ADR-031) as the
    server does: digest and format are the whole address."""
    if isinstance(task_bundle, dict) and task_bundle:
        digest = task_bundle.get("digest")
        if not isinstance(digest, str) or not _is_bundle_digest(digest):
            result.add_error(
                name,
                "task_bundle.digest",
                "task_bundle.digest must be a content address of the form "
                "'sha256:' + 64 hex characters",
            )
        fmt = task_bundle.get("format")
        if fmt != bundle_format:
            result.add_error(
                name,
                "task_bundle.format",
                f"task_bundle.format must be {bundle_format!r}",
            )
    elif task_bundle is not None and not isinstance(task_bundle, dict):
        result.add_error(
            name,
            "task_bundle",
            "'task_bundle' must be an object with 'digest' and 'format'",
        )


_PLATFORM_REFERENCE = re.compile(r"\$\{(interval|env|param|secret|var|run)\.[^}]*\}")
_BASH_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_bash(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    command = config.get("command")
    if not isinstance(command, str) or not command.strip():
        result.add_error(name, "command", "Bash node requires a non-empty 'command'")
    elif (reference := _PLATFORM_REFERENCE.search(command)) is not None:
        result.add_error(
            name,
            "command",
            f"Bash command contains {reference.group(0)}, which must be passed through 'env' instead of shell source",
        )

    if "working_dir" in config and not isinstance(config["working_dir"], str):
        result.add_error(name, "working_dir", "Bash 'working_dir' must be a string")

    if "env" not in config:
        return
    env = config["env"]
    if not isinstance(env, dict):
        result.add_error(name, "env", "Bash 'env' must be an object of string values")
        return
    for key, value in env.items():
        if not isinstance(key, str) or _BASH_ENV_NAME.fullmatch(key) is None:
            result.add_error(
                name, "env", f"Bash environment name {key!r} is not a valid shell variable name"
            )
            return
        if not isinstance(value, str) or "\x00" in value:
            result.add_error(name, "env", "Bash 'env' values must be strings without NUL bytes")
            return


_GO_DURATION = re.compile(
    r"^-?([0-9]+(\.[0-9]*)?|\.[0-9]+)(ns|us|\u00b5s|ms|s|m|h)(([0-9]+(\.[0-9]*)?|\.[0-9]+)(ns|us|\u00b5s|ms|s|m|h))*$"
)
_WAIT_REQUIRES = {
    "file_exists": "path",
    "http": "url",
    "pipeline": "pipeline_id",
}


def _validate_wait(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    # Mirrors the server's parseWaitCondition (engine/wait.go).
    condition = config.get("condition")
    if not condition:
        result.add_error(
            name,
            "condition",
            "Wait node needs a condition (file_exists, http, interval_elapsed, pipeline)",
        )
        return
    if condition not in (*_WAIT_REQUIRES, "interval_elapsed"):
        result.add_error(
            name,
            "condition",
            f"Unknown wait condition {condition!r} (known: file_exists, http, interval_elapsed, pipeline)",
        )
        return
    required = _WAIT_REQUIRES.get(condition)
    if required and not config.get(required):
        result.add_error(name, required, f"Wait condition {condition} needs a {required}")
    for key in ("poll_interval", "timeout", "offset"):
        value = config.get(key)
        if value is None or value == "":
            continue
        if not isinstance(value, str) or _GO_DURATION.fullmatch(value) is None:
            result.add_error(
                name, key, f"Wait {key} {value!r} is not a duration such as '30s' or '2h'"
            )
        elif key != "offset" and (value.startswith("-") or not re.search(r"[1-9]", value)):
            # The offset may be zero or negative; the poll interval and
            # the timeout must be positive.
            result.add_error(name, key, f"Wait {key} {value!r} must be a positive duration")


def _validate_apply_pipelines(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    # Mirrors the server's parseApplyPipelinesConfig (engine/apply_pipelines.go).
    if config.get("apply") not in (None, "", "review", "auto"):
        result.add_error(name, "apply", f"apply is {config['apply']!r}; use 'review' or 'auto'")
    for key, limit in (("max_pipelines", 1000), ("max_nodes", 500)):
        value = config.get(key)
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= limit:
            result.add_error(name, key, f"{key} is {value!r}; use a whole number from 1 to {limit}")
    for key in ("allow_empty", "run_on_input_change"):
        if not isinstance(config.get(key, False), bool):
            result.add_error(name, key, f"{key} must be True or False")


_CONTRACT_IR_KEYS = ("ir_version", "contract", "input", "rules")


def _validate_contract_gate(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    # The server decodes the contract in full; this catches the shapes that
    # cannot be a contract at all before a deploy round trip.
    contract = config.get("contract")
    if contract is None:
        result.add_error(name, "contract", "contract_gate requires a 'contract'")
        return
    if not isinstance(contract, dict):
        result.add_error(
            name,
            "contract",
            "contract_gate 'contract' must be an actually-fine contract: its IR as a dict, "
            "or an actually_fine.Contract",
        )
        return
    missing = [key for key in _CONTRACT_IR_KEYS if key not in contract]
    if missing:
        result.add_error(
            name, "contract", f"contract_gate contract is missing {', '.join(missing)}"
        )


def _validate_union(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if config.get("mode") != "union":
        result.add_error(
            name,
            "mode",
            f"Union node currently only supports mode='union', got {config.get('mode')!r}",
        )


def _validate_dataset_transform(
    name: str, config: dict[str, Any], result: ValidationResult
) -> None:
    """Shared validator for the ``dataset_map``/``dataset_filter`` partition-transform nodes."""
    function = config.get("function")
    if not isinstance(function, dict) or not function.get("name"):
        result.add_error(name, "function", "requires a function reference with a 'name'")


def _validate_condition(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("expression") and not config.get("script"):
        result.add_error(name, "expression", "Condition node requires an 'expression' or 'script'")


# Enumerations transcribed from the core engine's switches; anything
# outside them is silently coerced server-side (join defaults to inner,
# sink_file to json), which is exactly the silent-mismatch class this
# validator exists to catch.
_JOIN_TYPES = {"inner", "left", "right", "full", "outer", "full_outer"}
_NOTIFY_TYPES = {"slack", "webhook"}
# sink_db and migrate both generate the write SQL from the rows and honor
# the same write modes.
_SINK_DB_MODES = {"append", "overwrite", "upsert"}
_MIGRATE_MODES = {"append", "overwrite", "upsert"}
_CURSOR_NULL_POLICIES = {"stop", "warn"}
_DRIFT_POLICIES = {"add", "fail", "ignore"}
_DEDUP_POLICIES = {"latest", "first", "fail"}
_DELETE_POLICIES = {"soft_delete"}
_RETRY_BACKOFFS = {"fixed", "exponential", "linear"}
_SINK_FILE_FORMATS = {"csv", "json", "sql"}


def _has_reference(value: Any) -> bool:
    """Whether the server substitutes something in *value* when the node runs."""
    return isinstance(value, str) and "${" in value


def _validate_enum(name, config, key, allowed, result):
    value = config.get(key)
    if value is not None and value != "" and not _has_reference(value) and value not in allowed:
        result.add_error(
            name,
            key,
            f"'{key}' value {value!r} is not one of {sorted(allowed)} -- the "
            "server would silently coerce it rather than honor it",
        )


# retry_delay reaches the engine in MILLISECONDS (the editor labels the
# field "Delay (ms)" and defaults it to 1000), while timeout in the same
# call is in SECONDS. Nothing in the SDK said so, and the natural Python
# reading of retry_delay=1 is one second — which silently becomes one
# millisecond, disabling backoff and retrying a failing upstream as fast
# as the network allows. Anything under this bound is far likelier to be
# a unit mistake than a deliberate sub-50ms retry.
_RETRY_DELAY_SUSPICIOUS_MS = 50


def _validate_retry_delay(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    delay = config.get("retry_delay")
    if delay is None or isinstance(delay, bool) or not isinstance(delay, (int, float)):
        return
    if delay < 0:
        result.add_error(name, "retry_delay", "'retry_delay' cannot be negative")
        return
    retries = config.get("max_retries") or 0
    if retries and 0 < delay < _RETRY_DELAY_SUSPICIOUS_MS:
        result.add_error(
            name,
            "retry_delay",
            f"'retry_delay' is in milliseconds, so {delay!r} retries almost immediately "
            f"and defeats the backoff -- did you mean {int(delay * 1000)} (that many seconds)? "
            "Note that 'timeout' on the same node is in seconds.",
        )


def _validate_dedup_policy(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    _validate_enum(name, config, "dedup_policy", _DEDUP_POLICIES, result)
    if config.get("dedup_policy") and config.get("mode") != "upsert":
        result.add_warning(name, "dedup_policy", "dedup_policy is only used with mode='upsert'")


def _validate_sink_db(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("table"):
        result.add_error(name, "table", "Sink DB requires a 'table'")
    if not config.get("conn_id") and not config.get("uri"):
        result.add_error(name, "conn_id", "Sink DB requires 'conn_id' or 'uri'")
    _validate_enum(name, config, "mode", _SINK_DB_MODES, result)
    if config.get("mode") == "upsert" and not config.get("key_columns"):
        result.add_error(
            name,
            "key_columns",
            "Sink DB mode='upsert' requires 'key_columns' -- the column(s) a "
            "row collides on, e.g. key_columns=['id']",
        )
    _validate_dedup_policy(name, config, result)


def _validate_sink_file(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("path"):
        result.add_error(name, "path", "Sink File requires a 'path'")
    _validate_enum(name, config, "format", _SINK_FILE_FORMATS, result)
    extension = posixpath.splitext(str(config.get("path", "")))[1][1:].lower()
    written = config.get("format")  # without one the server goes by the extension
    if written and extension in _SINK_FILE_FORMATS and extension != written:
        result.add_warning(
            name, "format", f"The file is named .{extension} and {written} is written to it"
        )
    if (written or extension) in _SINK_FILE_FORMATS and (written or extension) != "sql":
        for option in ("table", "dialect", "create_table", "batch_size"):
            if option in config:
                result.add_warning(name, option, f"{option} is only used with format='sql'")
    part = config.get("part_size_mb")
    if isinstance(part, (int, float)) and not (part % 1 == 0 and 5 <= part <= 1024):
        result.add_error(
            name,
            "part_size_mb",
            f"part_size_mb is {part}; it must be a whole number from 5 to 1024",
        )
    if part is not None and not config.get("conn_id"):
        result.add_warning(
            name, "part_size_mb", "part_size_mb is only used with a conn_id of S3 or Azure"
        )


def _validate_call(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("pipeline_id"):
        result.add_error(name, "pipeline_id", "call requires the pipeline to run")


_SINK_ROWS_PLACEHOLDER = "{{rows}}"


def _references_rows(template: Any) -> bool:
    """Whether a sink_api body_template names the rows placeholder anywhere.

    Recurses through object values and array elements; object keys do not
    count, and a scalar counts only when it is exactly ``{{rows}}``. Mirrors
    core's ``templateReferencesRows`` (engine/node_handlers.go) so the SDK
    refuses the same templates the server does.
    """
    if isinstance(template, str):
        return template == _SINK_ROWS_PLACEHOLDER
    if isinstance(template, dict):
        return any(_references_rows(value) for value in template.values())
    if isinstance(template, list):
        return any(_references_rows(element) for element in template)
    return False


def _validate_sink_api(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("url"):
        result.add_error(name, "url", "Sink API requires a 'url'")
    # A body_template that never names the {{rows}} placeholder would drop
    # every row of each batch, so the server refuses it (core engine/validate.go,
    # via templateReferencesRows). An absent or null body_template is valid: the
    # rows array then becomes the whole request body.
    if (
        "body_template" in config
        and config["body_template"] is not None
        and not _references_rows(config["body_template"])
    ):
        result.add_error(
            name,
            "body_template",
            f"body_template does not reference {_SINK_ROWS_PLACEHOLDER}, so every row would be"
            f" dropped; put {_SINK_ROWS_PLACEHOLDER} where the batch rows should go",
        )


def _validate_join(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("left_key") and not config.get("right_key"):
        result.add_error(name, "on", "Join requires join keys (left_key=... / right_key=...)")
    _validate_enum(name, config, "join_type", _JOIN_TYPES, result)
    policy = config.get("collision_policy", "prefix")
    _validate_enum(name, config, "collision_policy", VALID_JOIN_COLLISION_POLICIES, result)
    right_alias = config.get("right_alias", "")
    if policy == "alias" and not isinstance(right_alias, str):
        result.add_error(
            name, "right_alias", "Join alias collision policy requires a string right_alias"
        )
    elif policy == "alias" and not right_alias.strip():
        result.add_error(name, "right_alias", "Join collision_policy='alias' requires right_alias")
    elif policy != "alias" and right_alias:
        result.add_error(
            name,
            "right_alias",
            "Join right_alias is only valid with collision_policy='alias'",
        )


def _validate_dbt(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    command = config.get("command", "")
    if not command:
        result.add_error(name, "command", "dbt node requires a 'command'")
        return
    if not _has_reference(command) and command not in ALLOWED_DBT_COMMANDS:
        result.add_error(
            name,
            "command",
            f"dbt command '{command}' is not allowed. Must be one of: {', '.join(sorted(ALLOWED_DBT_COMMANDS))}",
        )


def _validate_notify(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    if not config.get("webhook_url"):
        result.add_error(name, "webhook_url", "Notify node requires a 'webhook_url'")
    _validate_enum(name, config, "notify_type", _NOTIFY_TYPES, result)


def _validate_migrate(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    # Match the config keys the migrate factory actually emits: source_uri /
    # dest_uri and source_conn_id / dest_conn_id. (The check previously looked
    # for target_* keys that never exist, so it always failed.)
    has_uris = config.get("source_uri") and config.get("dest_uri")
    has_conns = config.get("source_conn_id") and config.get("dest_conn_id")
    if not has_uris and not has_conns:
        result.add_error(
            name,
            "conn",
            "Migrate node requires 'source_uri' + 'target_uri' or 'source_conn_id' + 'target_conn_id'",
        )
    _validate_enum(name, config, "mode", _MIGRATE_MODES, result)
    if config.get("mode") == "upsert" and not config.get("key_columns"):
        result.add_error(
            name,
            "key_columns",
            "Migrate mode='upsert' requires 'key_columns' -- the column(s) a "
            "row collides on, e.g. key_columns=['id']",
        )
    _validate_dedup_policy(name, config, result)
    if "partition" in config:
        _validate_migrate_partition(name, config, result)
    _validate_migrate_reads(name, config, result)


def _validate_migrate_reads(name: str, config: dict[str, Any], result: ValidationResult) -> None:
    """The options for incremental copies, change data capture and drift. A
    server reads some of these combinations as if one option were not there."""
    _validate_enum(name, config, "cursor_null_policy", _CURSOR_NULL_POLICIES, result)
    _validate_enum(name, config, "drift_policy", _DRIFT_POLICIES, result)
    _validate_enum(name, config, "delete_policy", _DELETE_POLICIES, result)

    cdc = bool(config.get("cdc"))
    incremental = bool(config.get("incremental"))
    soft_delete = config.get("delete_policy") == "soft_delete"
    cursor = config.get("cursor_column")

    def refuse(wrong: bool, field: str, message: str) -> None:
        if wrong:
            result.add_error(name, field, f"Migrate {message}")

    refuse(
        incremental and not _COLUMN_NAME.match(str(cursor or "")),
        "cursor_column",
        f"cursor_column {cursor!r} must be a plain column name",
    )
    refuse(
        incremental and config.get("mode") != "upsert",
        "mode",
        "cursor_column needs mode='upsert': the rows at the last cursor value are read again",
    )
    refuse(
        soft_delete and incremental,
        "delete_policy",
        "delete_policy='soft_delete' reads the whole source to see what is gone, so it "
        "cannot be combined with cursor_column",
    )
    refuse(
        (cdc or soft_delete) and not config.get("key_columns"),
        "key_columns",
        f"{'cdc' if cdc else 'delete_policy'} needs key_columns to tell rows apart",
    )
    refuse(cdc and not config.get("source_table"), "source_table", "cdc needs source_table")
    refuse(cdc and incremental, "cdc", "cdc cannot be combined with cursor_column")
    refuse(
        "partition" in config and (cdc or incremental or soft_delete),
        "partition",
        "partition cannot be combined with cdc, cursor_column or delete_policy",
    )
    if config.get("drift_policy") and not config.get("create_table"):
        result.add_warning(name, "drift_policy", "drift_policy has no effect without create_table")


_COLUMN_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _partition_boundary_error(strategy: str, value: Any) -> str:
    if strategy == "numeric":
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value != value:
            return "must be a finite number"
        if value in (float("inf"), float("-inf")):
            return "must be a finite number"
        return ""
    if not isinstance(value, str):
        return "must be an RFC3339 timestamp string"
    try:
        parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return "must be an RFC3339 timestamp string"
    if parsed.tzinfo is None or "T" not in value:
        return "must be an RFC3339 timestamp string"
    return ""


def _validate_migrate_partition(
    name: str, config: dict[str, Any], result: ValidationResult
) -> None:
    # Mirrors the server's parseMigratePartitionConfig and the partitioned
    # migrate rules in engine/validate.go (core v0.17.0).
    partition = config["partition"]
    if not isinstance(partition, dict):
        result.add_error(name, "partition", "Migrate partition must be an object")
        return
    column = partition.get("column")
    if not isinstance(column, str) or _COLUMN_NAME.fullmatch(column) is None:
        result.add_error(name, "partition", "partition.column must be a simple SQL identifier")
        return
    strategy = str(partition.get("strategy") or "").strip().lower()
    if strategy not in ("numeric", "date"):
        result.add_error(name, "partition", "partition.strategy must be numeric or date")
        return
    boundaries = partition.get("boundaries")
    if not isinstance(boundaries, list) or len(boundaries) < 2:
        result.add_error(name, "partition", "partition.boundaries must contain at least two values")
        return
    for i, boundary in enumerate(boundaries):
        problem = _partition_boundary_error(strategy, boundary)
        if problem:
            result.add_error(name, "partition", f"partition.boundaries[{i}] {problem}")
            return
    keys = (
        [datetime.datetime.fromisoformat(b.replace("Z", "+00:00")) for b in boundaries]
        if strategy == "date"
        else boundaries
    )
    if any(a >= b for a, b in zip(keys, keys[1:])):
        result.add_error(name, "partition", "partition.boundaries must be strictly increasing")
    if "max_parallel" in partition:
        value = partition["max_parallel"]
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or value != int(value)
            or not 1 <= value <= 64
        ):
            result.add_error(name, "partition", "partition.max_parallel must be between 1 and 64")
    if str(config.get("mode", "")).lower() != "upsert":
        result.add_error(name, "mode", "Partitioned migrate requires mode='upsert'")
    key_columns = config.get("key_columns") or []
    if not key_columns:
        result.add_error(name, "key_columns", "Partitioned migrate requires key_columns")
    elif column.lower() not in {str(k).lower() for k in key_columns}:
        result.add_error(
            name, "key_columns", f"partition.column {column!r} must be included in key_columns"
        )
    if config.get("create_table") is True:
        result.add_error(name, "create_table", "Partitioned migrate requires create_table=False")


# Dispatch table: node type -> validator
_NODE_VALIDATORS: dict[str, Callable[[str, dict[str, Any], ValidationResult], None]] = {
    "source_db": _validate_source_db,
    "source_api": _validate_source_api,
    "source_file": _validate_source_file,
    "transform": _validate_transform,
    "quality_check": _validate_quality_check,
    "code": _validate_code,
    "task": _validate_task,
    "bash": _validate_bash,
    "wait": _validate_wait,
    "apply_pipelines": _validate_apply_pipelines,
    "call": _validate_call,
    "contract_gate": _validate_contract_gate,
    "condition": _validate_condition,
    "sink_db": _validate_sink_db,
    "sink_file": _validate_sink_file,
    "sink_api": _validate_sink_api,
    "join": _validate_join,
    "dbt": _validate_dbt,
    "notify": _validate_notify,
    "migrate": _validate_migrate,
    "union": _validate_union,
    "dataset_map": _validate_dataset_transform,
    "dataset_filter": _validate_dataset_transform,
}


def _walk_nodes(nodes: list[dict[str, Any]]) -> Iterator[dict[str, Any]]:
    """*nodes* and those inside the groups among them."""
    for node in nodes:
        yield node
        yield from _walk_nodes(node.get("nodes") or [])


def _map_over_sources(config: dict[str, Any]) -> set[str]:
    """Upstream node ids feeding a node's ``map`` block.

    A mapped node runs once per item of an upstream collection, so it takes
    exactly that collection's edge -- the one incoming edge a source-capable
    node is allowed. Mirrors core's ``mapOverEdge``/``parseMapConfig``
    (engine/expansion.go, engine/map_source.go): ``map.over`` is either a
    single upstream node id or an object of parameter name to upstream node
    id. The legacy ``expansion`` block carries no such exemption server-side,
    so it is deliberately not consulted here.
    """
    block = config.get("map")
    if not isinstance(block, dict):
        return set()
    over = block.get("over")
    if isinstance(over, str):
        return {over} if over else set()
    if isinstance(over, dict):
        return {value for value in over.values() if isinstance(value, str) and value}
    return set()


# ── Public API ────────────────────────────────────────────────────────────────


def validate_pipeline(
    pipeline: Any,
    server_url: str = "",
    auth_header: str = "",
    workspace: str = "",
) -> ValidationResult:
    """Validate a pipeline definition before deploy.

    Checks:
    - Pipeline has a name and at least one node
    - All nodes have required config fields (dispatched per type)
    - All edges reference valid node IDs
    - No orphan nodes (disconnected from the DAG)
    - conn_id references exist on the server (if server_url provided)
    - No duplicate node names
    - What the server and its plugins say (if server_url is provided and the
      pipeline has nodes of a plugin)
    """
    result = ValidationResult()
    data: dict[str, Any] = pipeline.to_json()

    # Pipeline-level
    if not data.get("name"):
        result.add_error("", "name", "Pipeline name is required")

    if not data.get("nodes"):
        result.add_error("", "nodes", "Pipeline must have at least one node")
        return result

    # Node validation
    node_ids: set[str] = {n["id"] for n in data["nodes"]}
    seen_names: set[str] = set()
    has_source = False

    for node in data["nodes"]:
        name: str = node["name"]
        ntype: str = node["type"]
        config: dict[str, Any] = node.get("config", {})
        capabilities: list[str] = node.get("capabilities", [])

        if "source" in capabilities:
            has_source = True

        if name in seen_names:
            result.add_warning(name, "name", "Duplicate node name (also used by another node)")
        seen_names.add(name)

        # Retry knobs are generic across node types, so they are checked
        # here rather than in any one type's validator.
        _validate_retry_delay(name, config, result)

        # Config validation stays dispatched by exact node type -- each
        # type has its own required-field shape. Only the "does this
        # pipeline have a source" question below is answered generically
        # via the capability model, so that dbt/migrate and any
        # @source-decorated node are recognized as sources without
        # hardcoding their type strings here.
        validator = _NODE_VALIDATORS.get(ntype)
        if validator is not None:
            validator(name, config, result)
        if ntype in MAPPABLE_SINKS:
            _validate_mapped_sink(name, ntype, config, result)
        # retry_backoff is accepted on several node types; the engine
        # only implements these strategies.
        _validate_enum(name, config, "retry_backoff", _RETRY_BACKOFFS, result)

    if not has_source:
        fed = {edge["to"] for edge in data.get("edges", [])}
        first = {n["type"] for n in data["nodes"] if n["id"] not in fed}
        if first & {"code", "task", "bash", "wait"}:
            result.add_warning(
                "",
                "capabilities",
                "Pipeline has no source node: servers up to v0.31 refuse it. If its first step "
                "is a function that only produces rows, declare it with @source",
            )
        elif first <= NODE_TYPES:  # another one is a plugin's, and the server knows its kind
            result.add_warning(
                "",
                "capabilities",
                "Pipeline has no source node: every node needs an input, so nothing can start it",
            )

    # Edge validation
    for edge in data.get("edges", []):
        if edge["from"] not in node_ids:
            result.add_error(
                "", "edge", f"Edge references unknown source node: {edge['from'][:12]}"
            )
        if edge["to"] not in node_ids:
            result.add_error("", "edge", f"Edge references unknown target node: {edge['to'][:12]}")

    # Arity and topology, mirroring engine/validate.go exactly: join takes
    # exactly 2 inputs, condition exactly 1, and in a multi-node pipeline
    # every node except migrate must touch an edge ("disconnected" is a
    # server-side ERROR since v0.10.10, not a style nit).
    indegree_by_node: dict[str, int] = {nid: 0 for nid in node_ids}
    touched: set[str] = set()
    for edge in data.get("edges", []):
        if edge["to"] in indegree_by_node:
            indegree_by_node[edge["to"]] += 1
        touched.add(edge["from"])
        touched.add(edge["to"])
    types_by_id = {n["id"]: n["type"] for n in data["nodes"]}
    names_by_id = {n["id"]: n["name"] for n in data["nodes"]}
    for nid, ntype in types_by_id.items():
        if ntype == "join" and indegree_by_node[nid] != 2:
            result.add_error(
                names_by_id[nid],
                "inputs",
                f"join requires exactly 2 inputs, got {indegree_by_node[nid]}",
            )
        if ntype in ("condition", "apply_pipelines") and indegree_by_node[nid] != 1:
            result.add_error(
                names_by_id[nid],
                "inputs",
                f"{ntype} requires exactly 1 input, got {indegree_by_node[nid]}",
            )
    appliers = [
        names_by_id[nid] for nid, ntype in types_by_id.items() if ntype == "apply_pipelines"
    ]
    if len(appliers) > 1:
        result.add_error(
            appliers[1],
            "type",
            "a pipeline can have one apply_pipelines node; each would retire what the other made",
        )
    if any(
        inner["type"] == "apply_pipelines"
        for node in data["nodes"]
        for inner in _walk_nodes(node.get("nodes") or [])
    ):
        result.add_error("", "type", "an apply_pipelines node cannot be inside a group")

    # Edge direction, mirroring validateEdgeSemantics (engine/validate.go): a
    # sink/notify/migrate node produces nothing, so it cannot have an outgoing
    # edge; a source-capable node produces data from scratch, so it cannot
    # receive an incoming edge -- except the single map-over edge that feeds a
    # mapped node its items. The server answers "is this a source?" from the
    # node's declared capabilities, which the SDK always populates, so the SDK
    # does the same here rather than re-deriving it from the type.
    caps_by_id = {n["id"]: n.get("capabilities") or [] for n in data["nodes"]}
    config_by_id = {n["id"]: n.get("config", {}) for n in data["nodes"]}
    for edge in data.get("edges", []):
        from_id, to_id = edge["from"], edge["to"]
        from_type = types_by_id.get(from_id)
        if from_type in _NO_OUTGOING_EDGE_TYPES:
            result.add_error(
                names_by_id[from_id],
                "edges",
                f'Invalid connection: node "{names_by_id[from_id]}" (type {from_type}) '
                "cannot have outgoing edges",
            )
        if (
            to_id in caps_by_id
            and "source" in caps_by_id[to_id]
            # An edge into a call orders it, since server 0.32.
            and types_by_id[to_id] != "call"
            and from_id not in _map_over_sources(config_by_id.get(to_id, {}))
        ):
            result.add_error(
                names_by_id[to_id],
                "edges",
                f'Invalid connection: node "{names_by_id[to_id]}" (type {types_by_id[to_id]}) '
                "cannot receive incoming edges",
            )

    if len(node_ids) > 1:
        for nid in node_ids:
            if nid not in touched and types_by_id.get(nid) not in _STANDALONE_TYPES:
                result.add_error(
                    names_by_id[nid],
                    "edges",
                    "node is disconnected -- the server rejects this at save",
                )

    # Cycle detection (Kahn's): the server rejects cycles at save time
    # since v0.10.10; catching them locally names the members instead of
    # a deploy-time 400.
    indegree = {nid: 0 for nid in node_ids}
    adjacency: dict[str, list[str]] = {nid: [] for nid in node_ids}
    for edge in data.get("edges", []):
        src, dst = edge["from"], edge["to"]
        if src in node_ids and dst in node_ids:
            adjacency[src].append(dst)
            indegree[dst] += 1
    queue = [nid for nid, deg in indegree.items() if deg == 0]
    visited = 0
    while queue:
        current = queue.pop()
        visited += 1
        for nxt in adjacency[current]:
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                queue.append(nxt)
    if visited < len(node_ids):
        members = sorted(nid for nid, deg in indegree.items() if deg > 0)
        result.add_error(
            "",
            "edges",
            "Pipeline contains a cycle involving: " + ", ".join(members),
        )

    # Orphan detection
    connected: set[str] = set()
    for edge in data.get("edges", []):
        connected.add(edge["from"])
        connected.add(edge["to"])

    if len(data["nodes"]) > 1:
        for node in data["nodes"]:
            if node["id"] not in connected and node["type"] not in _STANDALONE_TYPES:
                result.add_warning(node["name"], "edges", "Node is disconnected from the DAG")

    # Server-side validation
    if server_url:
        _validate_connections(data, server_url, auth_header, result, workspace)
        # With an error of our own the server would only say the same again.
        if result.valid and any(n["type"] not in NODE_TYPES for n in _walk_nodes(data["nodes"])):
            _validate_plugin_nodes(data, server_url, auth_header, result, workspace)

    return result


def _headers(auth_header: str, workspace: str) -> dict[str, str]:
    headers: dict[str, str] = {}
    if auth_header:
        headers["Authorization"] = auth_header
    if workspace:
        headers["X-Workspace-ID"] = workspace
    return headers


def _validate_plugin_nodes(
    data: dict[str, Any],
    server_url: str,
    auth_header: str,
    result: ValidationResult,
    workspace: str,
) -> None:
    """Have the server validate the pipeline, which asks its plugins about their nodes."""
    try:
        req = urllib.request.Request(
            f"{server_url}/api/pipelines/validate",
            data=json.dumps(data).encode(),
            headers={"Content-Type": "application/json", **_headers(auth_header, workspace)},
        )
        with urllib.request.urlopen(req, timeout=PLUGIN_TIMEOUT) as resp:
            answer = json.loads(resp.read())
        errors, warnings = list(answer["errors"] or []), list(answer.get("warnings") or [])
    except Exception as exc:
        # The deploy itself says what is wrong with a server that cannot be reached.
        result.add_warning("", "server", f"{server_url} did not validate the pipeline: {exc}")
        return
    for message in errors:
        result.add_error("", "server", message)
    for message in warnings:
        result.add_warning("", "server", message)


def _validate_connections(
    data: dict[str, Any],
    server_url: str,
    auth_header: str,
    result: ValidationResult,
    workspace: str = "",
) -> None:
    """Check that the connections the nodes name exist on the server."""
    conn_ids_used = {
        cid: node["name"]
        for node in _walk_nodes(data["nodes"])
        for key in ("conn_id", "source_conn_id", "dest_conn_id")
        if (cid := node.get("config", {}).get(key)) and not _has_reference(cid)
    }
    if not conn_ids_used:
        return

    try:
        req = urllib.request.Request(
            f"{server_url}/api/connections", headers=_headers(auth_header, workspace)
        )
        resp = urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT)
        server_conns = json.loads(resp.read())
        server_conn_ids = {c.get("conn_id", c.get("id", "")) for c in server_conns}
    except urllib.error.URLError as exc:
        reason = getattr(exc, "reason", str(exc))
        result.add_warning(
            "",
            "server",
            f"Could not connect to {server_url}: {reason} — skipping conn_id validation",
        )
        return
    except Exception as exc:
        result.add_warning(
            "",
            "server",
            f"Error fetching connections from {server_url}: {exc} — skipping conn_id validation",
        )
        return

    for cid, node_name in conn_ids_used.items():
        if cid not in server_conn_ids:
            result.add_error(
                node_name,
                "conn_id",
                f"Connection '{cid}' does not exist on the server. Create it in Connections page first.",
            )

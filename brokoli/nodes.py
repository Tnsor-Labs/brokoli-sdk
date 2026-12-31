"""Built-in node types -- source, transform, sink, flow control."""

from __future__ import annotations

import datetime
import json
from typing import Optional, Any, TypeVar, Mapping

from brokoli.exceptions import ContextError, PipelineError
from brokoli.mapping import Map, prepare_map
from brokoli.pagination import PaginationStrategy
from brokoli.resources import ResourceRef
from brokoli.parsing import parse_quality_rule
from brokoli.pipeline import (
    Pipeline,
    NodeRef,
    ConditionRef,
    _MultiRef,
    ArtifactRef,
    DatasetRef,
    ScalarRef,
    NODE_TYPES,
    _build_union_node,
    text_params,
)
from brokoli.schema import join_dataset_schema, project_dataset_schema

# UNSET is defined in its own module (not here) so brokoli.pipeline can use
# it too without a circular import; imported here so existing call sites
# below and ``from brokoli.nodes import UNSET`` keep working unchanged.
from brokoli.sentinel import UNSET


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _current_pipeline() -> Pipeline:
    """Return the active pipeline or raise ContextError."""
    pipeline = Pipeline.current()
    if pipeline is not None:
        return pipeline
    raise ContextError("node registration")


def _build_config(base: dict, optional: dict) -> dict:
    """Build a node config dict from required fields and optional overrides.

    Only keys whose values are not UNSET and not None are included
    from *optional*.  Dict values are shallow-copied to prevent caller
    mutation.

    Args:
        base: Always-included key/value pairs.
        optional: Conditionally included key/value pairs.

    Returns:
        Merged config dict.
    """
    config: dict = {k: _normalize_value(v) for k, v in base.items()}
    for key, value in optional.items():
        if value is UNSET:
            continue
        if value is None:
            continue
        if isinstance(value, dict):
            config[key] = {k: _normalize_value(v) for k, v in value.items()}
        elif isinstance(value, list):
            config[key] = [_normalize_value(v) for v in value]
        else:
            config[key] = _normalize_value(value)
    return config


def _add_retry_timeout(
    optional: dict,
    retries: Any,
    retry_backoff: str,
    retry_delay: Any,
    timeout: Any,
) -> None:
    """Merge the engine's generic per-node retry/timeout knobs into *optional*.

    ``max_retries``, ``retry_backoff``, ``retry_delay``, and ``timeout`` are
    read by the runner for every node type -- not just the handful of
    source/sink nodes that historically exposed them from the SDK
    (brokoli-sdk#48). Mutates *optional* in place; keys stay UNSET (and so
    get dropped by ``_build_config``) unless the caller passed a value.

    **Units differ between these two knobs, matching what the engine and
    the editor already use:** ``retry_delay`` is in **milliseconds** (the
    editor labels it "Delay (ms)" and defaults to 1000), while ``timeout``
    is in **seconds**. Writing ``retry_delay=1`` therefore asks for a
    one-millisecond wait, which retries a failing upstream as fast as the
    network allows; ``validate_pipeline`` rejects suspiciously small
    values for exactly that reason.
    """
    if retries is not UNSET and retries is not None:
        optional["max_retries"] = retries
        optional["retry_backoff"] = retry_backoff
    if retry_delay is not UNSET and retry_delay is not None:
        optional["retry_delay"] = retry_delay
    if timeout is not UNSET and timeout is not None:
        optional["timeout"] = timeout


def _normalize_value(value: Any) -> Any:
    """Compile a typed resource reference to its wire value; pass others through.

    Lets ``conn_id=Connection("warehouse")`` be used interchangeably with the
    plain string -- the ``Connection`` becomes its bare name in the IR, so
    validation, serialization, and the backend all see the string they
    already expect.
    """
    if isinstance(value, ResourceRef):
        return value.ir_value()
    return value


_RefT = TypeVar("_RefT", bound=NodeRef)


def _register_node(
    node_type: str,
    name: str,
    config: dict,
    *inputs: NodeRef,
    ref_cls: type[_RefT] = NodeRef,  # type: ignore[assignment]
    node_key: Optional[str] = None,
    map: Optional[Map] = None,
    capabilities: Optional[list[str]] = None,
) -> _RefT:
    """Register a node in the current pipeline and connect inputs.

    Args:
        node_type: The node type string (e.g. ``"source_db"``).
        name: Human-readable node name.
        config: Node configuration dict.
        *inputs: Upstream ``NodeRef`` objects to connect as edges.
        ref_cls: The ``NodeRef`` subclass to return (see
            ``brokoli.pipeline``'s typed refs -- ``ScalarRef``,
            ``ArtifactRef``, ``DatasetRef``, ``CollectionRef``). Defaults
            to plain ``NodeRef`` for node kinds where none of the typed
            refs cleanly apply.
        map: Run the node once per item of an upstream collection
            (ADR-050); see :class:`brokoli.Map`.
        capabilities: The node's roles, for a type that
            ``NODE_TYPE_CAPABILITIES`` does not have.

    Returns:
        A ``ref_cls`` instance pointing to the newly registered node.

    Raises:
        ContextError: If no pipeline context is active.
    """
    pipeline = _current_pipeline()
    pipeline._validate_refs(list(inputs))
    map_refs = prepare_map(pipeline, config, map, node_type, inputs)
    node_id = pipeline._allocate_node_id(name, node_key)
    pipeline._add_node(node_id, node_type, name, config, capabilities)

    for inp in inputs:
        if isinstance(inp, NodeRef):
            pipeline._add_edge(inp, node_id)
    for ref in map_refs:
        pipeline._add_edge(ref, node_id)

    return ref_cls(node_id, pipeline)


def _input_args(input: Optional[NodeRef]) -> tuple[NodeRef, ...]:
    """Return a tuple of inputs suitable for ``_register_node``."""
    if input is None:
        return ()
    return (input,)


def _declared_schema(ref: NodeRef) -> dict | None:
    node = ref.pipeline._nodes.get(ref.node_id)
    schema = node.get("config", {}).get("schema") if node else None
    return schema if isinstance(schema, dict) else None


# ===================================================================
# Sources
# ===================================================================


def source_db(
    name: str,
    query: str = "",
    conn_id: Any = UNSET,
    uri: Any = UNSET,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
    schema: Any = UNSET,
    pool: Any = UNSET,
    map: Optional[Map] = None,
) -> DatasetRef:
    """Database source -- query Postgres, MySQL, or SQLite.

    Example::

        with Pipeline("Sales ETL") as p:
            raw = source_db(
                "Extract orders",
                query="SELECT * FROM orders WHERE date > '2025-01-01'",
                conn_id="warehouse",
                retries=3,
            )
    """
    optional: dict = {
        "conn_id": conn_id,
        "uri": uri,
        "schema": schema,
    }
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    optional["pool"] = pool

    config = _build_config({"query": query}, optional)
    return _register_node("source_db", name, config, ref_cls=DatasetRef, node_key=node_key, map=map)


def source_api(
    name: str,
    url: str = "",
    method: str = "GET",
    headers: Any = UNSET,
    body: Any = UNSET,
    conn_id: Any = UNSET,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    params: Any = UNSET,
    response: str = "dataset",
    records: Any = UNSET,
    value_path: Any = UNSET,
    pagination: Any = UNSET,
    node_key: Optional[str] = None,
    schema: Any = UNSET,
    execution_profile: Any = UNSET,
    profile: Any = UNSET,
    source_type: Any = UNSET,
    pool: Any = UNSET,
    map: Optional[Map] = None,
) -> DatasetRef | ScalarRef | ArtifactRef:
    """REST API source -- fetch data from an HTTP endpoint.

    Example::

        with Pipeline("Weather Ingest") as p:
            weather = source_api(
                "Fetch forecast",
                url="https://api.weather.gov/gridpoints/OKX/33,37/forecast",
                headers={"Accept": "application/geo+json"},
                timeout=60,
            )

    Query params
    ------------
    ``params`` is a plain dict of query-string key/value pairs, merged
    onto ``url`` by the backend at request time. Values may contain the
    same ``${param.day}``-style references as ``url``/``headers``/``query``
    (see the "References" section of the README) -- the SDK does not
    interpret or expand these itself; it passes ``params`` through
    unchanged as opaque config for the backend/scheduler to resolve.

    Response shape (closing RFC V2 §5.1's ambiguous-output-contract gap)
    ----------------------------------------------------------------------
    ``response`` declares how to interpret the HTTP response body, and
    is always present in the compiled config (like ``method``) so the
    contract is never ambiguous:

    - ``"dataset"`` (default): the body is, or contains via ``records``,
      a list of records forming a tabular dataset. Returns a
      :class:`~brokoli.pipeline.DatasetRef`.
    - ``"scalar"``: the body contains a single value at ``value_path``.
      Returns a :class:`~brokoli.pipeline.ScalarRef`.
    - ``"artifact"``: the raw response is stored as an opaque artifact
      (e.g. a file/binary download); no record extraction happens.
      Returns an :class:`~brokoli.pipeline.ArtifactRef`.

    ``records`` is a dot-path into the JSON body pointing at the list of
    records to extract for ``response="dataset"`` (e.g. ``"results"``,
    or ``"data.items"`` for a nested ``{"data": {"items": [...]}}``
    shape). ``value_path`` is the equivalent dot-path for
    ``response="scalar"``. Setting both is rejected by
    ``brokoli.validation`` -- they are mutually exclusive.

    Pagination (RFC V2 §14.2-14.4) -- SDK-side config only
    ---------------------------------------------------------
    ``pagination`` accepts a strategy built with one of
    ``brokoli.pagination.offset_pages``, ``cursor_pages``,
    ``numbered_pages``, ``next_link_pages``, or ``link_header_pages``,
    optionally chained with ``.with_execution(...)`` to attach a
    concurrency/rate-limit/retry/checkpoint policy. Requires
    ``response="dataset"``.

    ``profile=public_api_safe()`` (or ``execution_profile=...``) expands a
    portable, versioned source execution policy into explicit IR values.

    This function produces the declarative ``pagination`` / ``execution``
    config blocks consumed by the backend. The backend expands pages, applies
    concurrency/rate-limit/retry/checkpoint policy, and stitches the result.

    Example (the RFC's GBIF worked example)::

        from brokoli import source_api
        from brokoli.pagination import offset_pages

        occurrences = source_api(
            "GBIF Occurrences",
            url="https://api.gbif.org/v1/occurrence/search",
            params={"hasCoordinate": "true", "occurrenceStatus": "PRESENT"},
            records="results",
            pagination=offset_pages(
                page_size=300, max_records=30_000, end_flag="endOfRecords",
            ).with_execution(max_concurrency=4, requests_per_second=5),
        )
    """
    if schema is not UNSET and response != "dataset":
        raise PipelineError("source_api schema is only valid when response='dataset'")
    optional: dict = {
        "headers": dict(headers) if headers is not UNSET and headers is not None else UNSET,
        "body": body,
        "conn_id": conn_id,
        "params": dict(params) if params is not UNSET and params is not None else UNSET,
        "records": records,
        "value_path": value_path,
        "schema": schema,
    }
    selected_profile = execution_profile if execution_profile is not UNSET else profile
    if execution_profile is not UNSET and profile is not UNSET:
        raise PipelineError("source_api accepts only one of profile or execution_profile")
    if selected_profile is not UNSET and selected_profile is not None:
        if not isinstance(selected_profile, dict):
            raise PipelineError("source_api execution_profile must be a profile config dict")
        profile_config = dict(selected_profile)
        for key in ("timeout", "max_retries", "retry_backoff", "retry_delay"):
            if key in profile_config:
                optional[key] = profile_config.pop(key)
        optional["execution"] = profile_config
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    optional["source_type"] = source_type
    optional["pool"] = pool

    if pagination is not UNSET and pagination is not None:
        if isinstance(pagination, PaginationStrategy):
            optional["pagination"] = pagination.to_config()
            exec_config = pagination.execution_config()
            if exec_config:
                optional.setdefault("execution", {}).update(exec_config)
        elif isinstance(pagination, dict):
            optional["pagination"] = dict(pagination)
        else:
            raise TypeError(
                "source_api(pagination=...) must be a PaginationStrategy "
                "(from brokoli.pagination, e.g. offset_pages(...)) or a "
                f"plain dict, got {type(pagination).__name__}"
            )

    config = _build_config({"url": url, "method": method, "response": response}, optional)
    ref_cls = {
        "dataset": DatasetRef,
        "scalar": ScalarRef,
        "artifact": ArtifactRef,
    }.get(response, DatasetRef)
    # ref_cls is picked at runtime from a dict, so mypy sees a union of
    # classes rather than the single type _register_node's TypeVar needs --
    # the union is exactly this function's own declared return type.
    return _register_node("source_api", name, config, ref_cls=ref_cls, node_key=node_key, map=map)  # type: ignore[return-value]


def source_file(
    name: str,
    path: str = "",
    format: str = "csv",
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
    schema: Any = UNSET,
    conn_id: Any = UNSET,
    pool: Any = UNSET,
    pick: Any = UNSET,
    after_read: Any = UNSET,
) -> DatasetRef:
    """File source -- read CSV, JSON, Excel, or XML.

    Example::

        with Pipeline("CSV Import") as p:
            data = source_file("Read users", path="/data/users.csv", format="csv")

    ``pick="newest"`` makes the file name in ``path`` a pattern, and the run
    reads the most recently modified file that matches. It fails when none
    does.

    ``after_read={"move_to": "archive/"}`` moves the file that was read to
    that directory, written the way ``path`` is, once every node of the run
    has succeeded, so the next run does not read it again::

        source_file(
            "Partner orders",
            path="inbound/orders_*.csv",
            conn_id="partner-sftp",
            pick="newest",
            after_read={"move_to": "archive/"},
        )

    Both need a server of version 0.29.0 or later; an older one would ignore
    them, so deploy refuses it.
    """
    optional: dict = {
        "schema": schema,
        "conn_id": conn_id,
        "pick": pick,
        "after_read": after_read,
    }
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    optional["pool"] = pool
    config = _build_config({"path": path, "format": format}, optional)
    return _register_node("source_file", name, config, ref_cls=DatasetRef, node_key=node_key)


# ===================================================================
# Processing
# ===================================================================


def _parse_transform_rules(rules: list) -> list:
    """Convert a list of transform rules (strings or dicts) to rule objects.

    Validates and normalizes dict rules against the backend's
    TransformRule schema so schema drift surfaces at Pipeline build
    time, not at pipeline run time.

    Accepts this shorthand for ergonomic reasons and rewrites it to
    the canonical shape:

        # rename shorthand
        {"type": "rename", "from": "ts", "to": "event_time"}
        #  → {"type": "rename", "mapping": {"ts": "event_time"}}

    Rejects rename shapes with no canonical equivalent so the user
    sees a clear error immediately instead of "rename_columns
    requires mapping" at run time from a worker pod log they can't
    easily reach.

    A string becomes an "expression" rule, which the server does not
    have: validation refuses it, and a deploy with it.
    """
    parsed: list = []
    for i, rule in enumerate(rules):
        if isinstance(rule, str):
            # Legacy passthrough — the backend doesn't understand this
            # shape, but tests and older user code construct it.
            parsed.append({"type": "expression", "expression": rule})
            continue
        if not isinstance(rule, dict):
            raise TypeError(
                f"transform rule #{i + 1} must be a dict or string, "
                f"got {type(rule).__name__}. Use e.g. "
                "{'type': 'rename', 'mapping': {'old': 'new'}}"
            )
        rule = dict(rule)  # defensive copy
        rtype = rule.get("type", "")

        # Rename normalization: accept {from, to} shorthand, convert
        # to the canonical {mapping: {from: to}} shape the engine
        # expects. Without this the SDK sends the shorthand straight
        # through and every rename rule fails at run time with
        # "rename_columns requires mapping".
        if rtype in ("rename", "rename_columns"):
            if "from" in rule and "to" in rule and "mapping" not in rule:
                rule["mapping"] = {rule.pop("from"): rule.pop("to")}
            elif "from" in rule or "to" in rule:
                # Partial shorthand — missing half of the pair.
                raise ValueError(
                    f"transform rule #{i + 1} (rename): {{from, to}} shorthand "
                    "requires both keys; use {'mapping': {old: new}} for the canonical form"
                )
            if not isinstance(rule.get("mapping"), dict) or not rule["mapping"]:
                raise ValueError(
                    f"transform rule #{i + 1} (rename): requires non-empty 'mapping' "
                    "dict, e.g. {'type': 'rename', 'mapping': {'old_col': 'new_col'}}"
                )

        parsed.append(rule)
    return parsed


def transform(
    name: str,
    input: Optional[NodeRef] = None,
    rules: list | None = None,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
) -> DatasetRef:
    """Transform data -- filter, sort, rename, aggregate, deduplicate.

    Example::

        with Pipeline("Clean") as p:
            raw = source_db("Extract", query="SELECT * FROM events")
            clean = transform(
                "Normalize",
                input=raw,
                rules=[
                    {"type": "filter_rows", "condition": "status != 'deleted'"},
                    {"type": "rename", "mapping": {"ts": "event_time"}},
                ],
            )

    Rule types match the backend engine's TransformRule schema:

        rename / rename_columns  -> {"mapping": {"old": "new", ...}}
        drop_columns             -> {"columns": ["col1", "col2"]}
        apply_function           -> {"column": "name", "function": "trim"}
        add_column               -> {"name": "x", "expression": "a + b"}
        filter_rows              -> {"condition": "col > 0"}
        replace_values           -> {"column": "status", "mapping": {"a": "b"}}
        sort                     -> {"columns": ["col"], "ascending": True}
                                    (the largest first without ascending)
        deduplicate              -> {"columns": ["id"]}
        aggregate                -> {"group_by": ["k"],
                                     "agg_fields": [{"column": "v",
                                                     "function": "sum"}]}
    """
    config: dict = {}
    if rules:
        config["rules"] = _parse_transform_rules(list(rules))
    _add_retry_timeout(config, retries, retry_backoff, retry_delay, timeout)

    return _register_node(
        "transform",
        name,
        config,
        *_input_args(input),
        ref_cls=DatasetRef,
        node_key=node_key,
    )


def project(
    name: str,
    input: Optional[NodeRef] = None,
    columns: Mapping[str, dict] | None = None,
    node_key: Optional[str] = None,
) -> DatasetRef:
    """Project native scalar expressions into a new dataset shape."""
    if not columns:
        raise ValueError("project requires a non-empty columns mapping")
    projections: list[dict[str, Any]] = []
    for output_name, expression in columns.items():
        if not output_name or not isinstance(expression, dict) or not expression.get("op"):
            raise ValueError("project columns require non-empty names and expression objects")
        projections.append({"name": output_name, "expr": dict(expression)})
    input_schema = None
    if input is not None:
        input_schema = input.pipeline._nodes[input.node_id].get("config", {}).get("schema")
    config = {
        "expression_version": 1,
        "projections": projections,
    }
    derived_schema = project_dataset_schema(input_schema, projections)
    if derived_schema is not None:
        config["schema"] = derived_schema
    return _register_node(
        "project",
        name,
        config,
        *_input_args(input),
        ref_cls=DatasetRef,
        node_key=node_key,
    )


def filter_rows(
    name: str,
    input: Optional[NodeRef] = None,
    predicate: dict | None = None,
    node_key: Optional[str] = None,
) -> DatasetRef:
    """Filter rows using the versioned native predicate expression DSL."""
    if not isinstance(predicate, dict) or not predicate.get("op"):
        raise ValueError("filter_rows requires a predicate expression")
    return _register_node(
        "filter",
        name,
        {"expression_version": 1, "predicate": dict(predicate)},
        *_input_args(input),
        ref_cls=DatasetRef,
        node_key=node_key,
    )


def aggregate(
    name: str,
    input: Optional[NodeRef] = None,
    group_by: list[str] | None = None,
    aggregations: list[dict] | None = None,
    node_key: Optional[str] = None,
) -> DatasetRef:
    """Aggregate a dataset natively using explicit group and measure fields."""
    if not group_by:
        raise ValueError("aggregate requires a non-empty group_by list")
    if not aggregations:
        raise ValueError("aggregate requires a non-empty aggregations list")
    return _register_node(
        "aggregate",
        name,
        {
            "expression_version": 1,
            "group_by": list(group_by),
            "agg_fields": [dict(field) for field in aggregations],
        },
        *_input_args(input),
        ref_cls=DatasetRef,
        node_key=node_key,
    )


def join(
    name: str,
    left: Optional[NodeRef] = None,
    right: Optional[NodeRef] = None,
    on: str = "",
    left_key: str = "",
    right_key: str = "",
    how: str = "inner",
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
    collision_policy: str = "prefix",
    right_alias: str = "",
) -> DatasetRef:
    """Join two datasets -- inner, left, right, or full.

    Example (same column name on both sides)::

        with Pipeline("Merge") as p:
            users = source_db("Users", query="SELECT * FROM users")
            orders = source_db("Orders", query="SELECT * FROM orders")
            merged = join("User orders", left=users, right=orders,
                          left_key="user_id", how="left")

    Example (differing column names)::

        merged = join("User orders", left=users, right=orders,
                      left_key="id", right_key="user_id", how="left")

    ``right_key`` defaults to ``left_key`` when omitted -- the common
    same-column-name case. ``on`` is accepted for backward compatibility
    (either a bare column name, or ``"left=right"`` for differing names)
    but cannot be combined with ``left_key``/``right_key`` -- brokoli-sdk#51:
    that split-on-"=" string form was undocumented and silently mis-splits a
    column name that itself contains "=".

    ``collision_policy`` controls the output schema when right-side columns
    overlap the left side. ``prefix`` preserves the legacy ``right_`` naming,
    ``error`` rejects non-key collisions, and ``alias`` prefixes retained
    right-side columns with ``right_alias``.
    """
    if on and (left_key or right_key):
        raise PipelineError(
            f"join({name!r}, ...): pass either on=... or left_key=/right_key=..., not both."
        )

    if left_key or right_key:
        resolved_left, resolved_right = left_key, (right_key or left_key)
    elif "=" in on:
        parts = on.split("=", 1)
        resolved_left, resolved_right = parts[0].strip(), parts[1].strip()
        if not resolved_left or not resolved_right:
            raise PipelineError(
                f"join({name!r}, on={on!r}): expected 'column' or "
                "'left_column=right_column' with a non-empty name on "
                "each side."
            )
    else:
        resolved_left = resolved_right = on

    valid_collision_policies = {"error", "prefix", "alias"}
    if not isinstance(collision_policy, str) or collision_policy not in valid_collision_policies:
        raise PipelineError(
            f"join({name!r}): collision_policy must be one of "
            f"{sorted(valid_collision_policies)}, got {collision_policy!r}."
        )
    if not isinstance(right_alias, str):
        raise PipelineError(f"join({name!r}): right_alias must be a string.")
    if collision_policy == "alias" and not right_alias.strip():
        raise PipelineError(f"join({name!r}): collision_policy='alias' requires right_alias.")
    if collision_policy != "alias" and right_alias:
        raise PipelineError(
            f"join({name!r}): right_alias is only valid with collision_policy='alias'."
        )

    config: dict = {
        "join_type": how,
        "left_key": resolved_left,
        "right_key": resolved_right,
        "collision_policy": collision_policy,
    }
    if right_alias:
        config["right_alias"] = right_alias

    _add_retry_timeout(config, retries, retry_backoff, retry_delay, timeout)

    args: list[NodeRef] = []
    if left is not None:
        args.append(left)
    if right is not None:
        args.append(right)
    if left is not None and right is not None:
        derived_schema = join_dataset_schema(
            _declared_schema(left),
            _declared_schema(right),
            resolved_left,
            resolved_right,
            collision_policy,
            right_alias,
        )
        if derived_schema is not None:
            config["schema"] = derived_schema
    return _register_node("join", name, config, *args, ref_cls=DatasetRef, node_key=node_key)


def _parse_quality_rules(rules: list) -> list:
    """Convert a list of quality rules (strings or dicts) to rule objects.

    String rules are parsed via ``brokoli.parsing.parse_quality_rule``.
    Dict rules are shallow-copied.
    """
    parsed: list = []
    for rule in rules:
        if isinstance(rule, str):
            parsed.append(parse_quality_rule(rule))
            continue
        if isinstance(rule, dict):
            parsed.append(dict(rule))
            continue
    return parsed


def quality_check(
    name: str,
    input: Optional[NodeRef] = None,
    rules: list | None = None,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
) -> NodeRef:
    """Quality check -- validate data against rules.

    Example::

        with Pipeline("QA") as p:
            data = source_db("Extract", query="SELECT * FROM users")
            quality_check(
                "Validate users",
                input=data,
                rules=[
                    "not_null(email)",
                    "unique(user_id)",
                    "min(age, 0)",
                    {"column": "name", "rule": "not_null", "params": {},
                     "on_failure": "block"},
                ],
            )
    """
    config: dict = {}
    if rules:
        config["rules"] = _parse_quality_rules(list(rules))
    _add_retry_timeout(config, retries, retry_backoff, retry_delay, timeout)

    return _register_node("quality_check", name, config, *_input_args(input), node_key=node_key)


def _contract_ir(contract: Any) -> Any:
    """The canonical contract IR for *contract*, as a plain dict.

    Accepts the IR itself, or an ``actually_fine.Contract`` (anything with a
    ``to_ir()`` method), without making actually-fine a dependency.
    """
    to_ir = getattr(contract, "to_ir", None)
    if callable(to_ir):
        return to_ir()
    if isinstance(contract, Mapping):
        return json.loads(json.dumps(dict(contract)))
    return contract


def contract_gate(
    name: str,
    input: Optional[NodeRef] = None,
    contract: Any = None,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
) -> DatasetRef:
    """Contract gate -- enforce an actually-fine data contract on a dataset.

    ``contract`` is a canonical actually-fine contract: either the IR as a
    dict, or an ``actually_fine.Contract`` from the actually-fine Python SDK.
    Records the contract clears flow on downstream; quarantined records are
    dropped, and a breach of a ``reject`` or ``halt`` rule fails the node
    after its evidence is recorded. The server decodes the contract and
    refuses an invalid one when the pipeline is saved.

    Example::

        with Pipeline("Orders") as p:
            orders = source_db("Extract", query="SELECT * FROM orders")
            clean = contract_gate("Orders contract", input=orders, contract={
                "ir_version": "1.0",
                "contract": {"id": "orders", "version": "1"},
                "input": {"kind": "record-stream"},
                "rules": [{
                    "id": "email-valid", "kind": "record", "path": "$.email",
                    "predicate": {"op": "format", "format": "email"},
                    "on_breach": {"severity": "error", "action": "quarantine"},
                }],
            })
            sink_db("Load", input=clean, table="orders")
    """
    config: dict = {"contract": _contract_ir(contract)}
    _add_retry_timeout(config, retries, retry_backoff, retry_delay, timeout)
    return _register_node(
        "contract_gate", name, config, *_input_args(input), ref_cls=DatasetRef, node_key=node_key
    )


def code(
    name: str,
    input: Optional[NodeRef] = None,
    language: str = "python",
    script: str = "",
    python_path: Any = UNSET,
    timeout: Any = UNSET,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    node_key: Optional[str] = None,
    output_schema: Any = UNSET,
    node_path: Any = UNSET,
    max_memory_mb: Any = UNSET,
    max_cpu_seconds: Any = UNSET,
    pool: Any = UNSET,
    map: Optional[Map] = None,
) -> NodeRef:
    """Custom code node -- run Python (or other) scripts.

    Example::

        with Pipeline("Custom") as p:
            data = source_db("Extract", query="SELECT * FROM events")
            code("Enrich", input=data, timeout=60, script=\"\"\"
                import pandas as pd
                df = pd.DataFrame(rows, columns=columns)
                df['year'] = pd.to_datetime(df['date']).dt.year
                output_data = {"columns": list(df.columns), "rows": df.to_dict("records")}
            \"\"\")

    ``timeout`` (seconds) overrides the engine's 30-second default for the
    script's execution. (brokoli-sdk#48 -- previously not exposed here at
    all, even though every source/sink node had it.) ``max_memory_mb`` and
    ``max_cpu_seconds`` cap the script process; ``node_path`` picks the
    Node executable for ``language="typescript"``.

    A run parameter cannot be written into ``script`` as ``${param.x}``:
    the server refuses it, because whoever starts a run would choose the
    code. Read ``params["x"]`` inside the script instead.
    """
    optional: dict = {"python_path": python_path, "output_schema": output_schema}
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    optional["node_path"] = node_path
    optional["max_memory_mb"] = max_memory_mb
    optional["max_cpu_seconds"] = max_cpu_seconds
    optional["pool"] = pool
    config = _build_config({"language": language, "script": script}, optional)
    return _register_node("code", name, config, *_input_args(input), node_key=node_key, map=map)


def bash(
    name: str,
    input: Optional[NodeRef] = None,
    command: str = "",
    working_dir: Any = UNSET,
    env: Any = UNSET,
    timeout: Any = UNSET,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    max_memory_mb: Any = UNSET,
    max_cpu_seconds: Any = UNSET,
    node_key: Optional[str] = None,
    pool: Any = UNSET,
) -> NodeRef:
    """Run a trusted Bash command and pass the input dataset through unchanged.

    Bash nodes execute as the worker OS user and are not a sandbox. The
    deployment must allow the ``bash`` node type, and the worker must have a
    Bash executable. Put dynamic values in ``env`` and quote their shell use;
    platform references are deliberately refused in ``command``.
    """
    optional = {
        "working_dir": working_dir,
        "env": env,
        "max_memory_mb": max_memory_mb,
        "max_cpu_seconds": max_cpu_seconds,
    }
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    optional["pool"] = pool
    config = _build_config({"command": command}, optional)
    return _register_node("bash", name, config, *_input_args(input), node_key=node_key)


# ===================================================================
# Sinks
# ===================================================================


def sink_db(
    name: str,
    input: Optional[NodeRef] = None,
    table: str = "",
    mode: str = "append",
    conn_id: Any = UNSET,
    uri: Any = UNSET,
    key_columns: Any = UNSET,
    truncate: Any = UNSET,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
    create_table: Any = UNSET,
    table_engine: Any = UNSET,
    pool: Any = UNSET,
    map: Optional[Map] = None,
    dedup_policy: Any = UNSET,
) -> NodeRef:
    """Database sink -- write a dataset to a table.

    The server generates and runs the write SQL from the input rows, so no
    upstream ``sql_generate`` node is needed. ``mode`` selects how:

    * ``"append"`` (default) -- add the rows to whatever is already there.
    * ``"overwrite"`` -- clear the table first, then add the rows.
    * ``"upsert"`` -- insert, updating rows that collide on ``key_columns``
      (required for upsert; the conflict target). Supported on Postgres,
      SQLite and MySQL, and on Oracle by a server newer than 0.34.1.

    ``truncate=True`` clears an ``overwrite`` with ``TRUNCATE`` instead of
    ``DELETE``. A DELETE leaves one dead row behind per row removed, so a
    table replaced on every run sits at a multiple of its real size and
    each clear scans the leftovers. Over ten overwrite cycles of a
    50,000-row table, measured on Postgres 16::

        DELETE     7013ms   500,000 dead rows   137 MB
        TRUNCATE   2591ms           0 dead rows  13 MB

    ``truncate`` is off by default because it is not free: TRUNCATE takes a lock
    that blocks anything *reading* the table for the whole load, where
    DELETE lets readers keep seeing the previous contents until the write
    commits. Turn it on for a table nothing queries mid-load; leave it off
    for one backing a dashboard. Ignored on SQLite, which has no TRUNCATE
    and already optimises a whole-table DELETE into the same thing.

    ``create_table=True`` creates the table from the input's columns when
    it does not exist. ``table_engine`` sets the engine of a table created
    on ClickHouse (``"MergeTree"`` when unset).

    ``dedup_policy`` says which row an ``upsert`` writes when several rows of
    the input have the same ``key_columns``: the ``"latest"`` (default), the
    ``"first"``, or ``"fail"`` to stop the run before anything is written.
    SQLite only knows ``"latest"``. Needs server 0.34.2.

    Example::

        with Pipeline("Load") as p:
            users = source_db("Extract", query="SELECT * FROM staging.users")
            sink_db("Write users", input=users, table="public.users",
                    mode="upsert", key_columns=["id"], conn_id="warehouse")

    ``map=Map(over=input, group_by=...)`` writes one part of the input per
    item (see :class:`brokoli.Map`). Each item commits on its own, so it
    needs ``mode="upsert"`` and no ``create_table`` or ``truncate``.
    """
    optional: dict = {
        "conn_id": conn_id,
        "uri": uri,
        "key_columns": (
            list(key_columns) if key_columns is not UNSET and key_columns is not None else UNSET
        ),
        "truncate": truncate,
    }
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    optional["create_table"] = create_table
    optional["table_engine"] = table_engine
    optional["dedup_policy"] = dedup_policy
    optional["pool"] = pool

    config = _build_config({"table": table, "mode": mode}, optional)
    return _register_node("sink_db", name, config, *_input_args(input), node_key=node_key, map=map)


def sink_file(
    name: str,
    input: Optional[NodeRef] = None,
    path: str = "",
    format: str = "csv",
    compress: Any = UNSET,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
    conn_id: Any = UNSET,
    pool: Any = UNSET,
    map: Optional[Map] = None,
    table: Any = UNSET,
    dialect: Any = UNSET,
    create_table: Any = UNSET,
    batch_size: Any = UNSET,
    part_size_mb: Any = UNSET,
) -> NodeRef:
    """File sink -- write data to a file as CSV, JSON or SQL.

    ``format`` is one of ``"csv"``, ``"json"`` or ``"sql"`` (the server has
    no Parquet sink); anything else is coerced to ``"json"``.

    Example::

        with Pipeline("Export") as p:
            data = source_db("Extract", query="SELECT * FROM reports")
            sink_file("Save report", input=data, path="/output/report.json",
                      format="json")

    ``format="sql"`` writes INSERT statements. ``table`` is the table they
    insert into (the file's name when unset), ``dialect`` decides the quoting
    (``"postgres"``, ``"mysql"``, ...), ``create_table`` writes a CREATE TABLE
    first, and ``batch_size`` is how many rows go in one statement (100)::

        sink_file("Seed", input=data, path="/output/customers.sql", format="sql",
                  table="customers", dialect="postgres", create_table=True)

    ``map=Map(over=input, group_by=...)`` writes one file per item (see
    :class:`brokoli.Map`). ``path`` has to use the item's values::

        sink_file("Per region", input=data, path="reports/${item.region}.csv",
                  map=Map(over=data, group_by="region"))

    A file on S3 or Azure goes up in parts, and those stores accept 10,000 and
    50,000 of them. ``part_size_mb`` is the size of one, from 5 to 1024 MiB (16).
    A file of more than 156 GiB on S3, or 781 GiB on Azure, needs a larger one::

        sink_file("Archive", input=data, path="archive/events.csv",
                  conn_id="exports-s3", part_size_mb=64)
    """
    optional: dict = {
        "compress": compress,
        "conn_id": conn_id,
        "table": table,
        "dialect": dialect,
        "create_table": create_table,
        "batch_size": batch_size,
        "part_size_mb": part_size_mb,
    }
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    optional["pool"] = pool
    config = _build_config({"path": path, "format": format}, optional)
    return _register_node(
        "sink_file", name, config, *_input_args(input), node_key=node_key, map=map
    )


def sink_api(
    name: str,
    input: Optional[NodeRef] = None,
    url: str = "",
    method: str = "POST",
    body: Any = UNSET,
    headers: Any = UNSET,
    conn_id: Any = UNSET,
    batch_size: Any = UNSET,
    auth_user: Any = UNSET,
    auth_password: Any = UNSET,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
    pool: Any = UNSET,
    map: Optional[Map] = None,
) -> NodeRef:
    """API sink -- send data to an HTTP endpoint.

    Example::

        with Pipeline("Webhook") as p:
            data = source_db("Extract", query="SELECT * FROM events")
            sink_api("Post events", input=data,
                     conn_id="external-api", url="/events",
                     batch_size=200)

    ``conn_id`` inherits the base URL and Basic Auth from a saved
    connection, the same way ``source_api`` does -- a relative ``url``
    (starting with ``/``) is appended to the connection's host; an absolute
    one is used as-is. (brokoli-sdk#48 deliberately shipped without this
    parameter because the engine's connection resolver had no case for
    ``sink_api`` yet -- fixed server-side in brokoli#137; safe to use as of
    any server carrying that fix.)

    ``batch_size`` (default 100) controls how many rows go in each POST;
    ``auth_user``/``auth_password`` send HTTP Basic Auth directly, without a
    saved connection. If both are set, the connection wins: a ``conn_id``
    whose saved connection has credentials replaces ``auth_user``/
    ``auth_password`` on the outgoing request, the same precedence
    ``source_api`` already has.

    ``map=Map(over=input, group_by=...)`` sends each item's rows in requests
    of their own (see :class:`brokoli.Map`). ``${item.column}`` may be in the
    url's path or query, a header's value and the ``body``.
    """
    optional: dict = {
        "body_template": body,
        "headers": dict(headers) if headers is not UNSET and headers is not None else UNSET,
        "conn_id": conn_id,
        "batch_size": batch_size,
        "auth_user": auth_user,
        "auth_password": auth_password,
    }
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    optional["pool"] = pool
    config = _build_config({"url": url, "method": method}, optional)
    return _register_node("sink_api", name, config, *_input_args(input), node_key=node_key, map=map)


# ===================================================================
# Flow control
# ===================================================================


def _migrate_partition(partition: Any) -> Any:
    """A copy of a migrate partition spec, with datetime boundaries as the
    RFC3339 strings the server compares."""
    if not isinstance(partition, Mapping):
        return partition
    spec = dict(partition)
    boundaries = spec.get("boundaries")
    if isinstance(boundaries, (list, tuple)):
        spec["boundaries"] = [
            b.isoformat() if isinstance(b, datetime.datetime) else b for b in boundaries
        ]
    return spec


def migrate(
    name: str,
    source_uri: str = "",
    target_uri: str = "",
    query: str = "",
    table: str = "",
    mode: str = "append",
    key_columns: Any = UNSET,
    source_conn_id: Any = UNSET,
    target_conn_id: Any = UNSET,
    dialect: Any = UNSET,
    chunk_size: Any = UNSET,
    create_table: Any = UNSET,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
    partition: Any = UNSET,
    pool: Any = UNSET,
    cursor_column: Any = UNSET,
    cursor_null_policy: Any = UNSET,
    drift_policy: Any = UNSET,
    delete_policy: Any = UNSET,
    route_rejects: Any = UNSET,
    cdc: Any = UNSET,
    source_table: Any = UNSET,
    cdc_max_batch: Any = UNSET,
    dedup_policy: Any = UNSET,
) -> DatasetRef:
    """Database migration -- copy rows from one database to another.

    Runs ``query`` against the source and writes the results into ``table``
    on the target, generating the SQL from the rows. ``mode`` works the same
    as :func:`sink_db`:

    * ``"append"`` (default) -- add the rows.
    * ``"overwrite"`` -- clear the target table first, then add the rows.
    * ``"upsert"`` -- insert, updating rows that collide on ``key_columns``
      (required for upsert).

    ``dialect`` overrides the target SQL dialect (inferred from the URI/
    connection when unset), ``chunk_size`` overrides the per-insert-batch
    row count (default 5000), and ``create_table`` creates the target table
    if it doesn't exist. (brokoli-sdk#48 -- previously none of the three had
    an SDK parameter; only settable by hand-editing the compiled YAML.)

    ``partition`` splits the copy into ranges of one column that run in
    parallel and retry independently::

        partition={"column": "id", "strategy": "numeric",
                   "boundaries": [0, 1_000_000, 2_000_000], "max_parallel": 4}

    ``strategy`` is ``"numeric"`` or ``"date"`` (boundaries as RFC3339
    strings or timezone-aware ``datetime``), the boundaries strictly
    increase, and ``max_parallel`` is 1 to 64 (default 4). A partitioned
    copy must be an upsert whose ``key_columns`` include the partition
    column, into an existing table (``create_table`` off), so a retried
    range cannot duplicate rows.

    ``cursor_column`` makes the copy incremental: the first run copies
    everything, and each later one reads the rows at or past the largest
    value it has seen in that column. Use ``mode="upsert"``, since the rows
    with exactly that value are read again. ``cursor_null_policy`` is
    ``"stop"`` or ``"warn"`` when rows have no value there, which a later run
    never reads.

    ``drift_policy`` says what to do with a column that the source gained,
    with ``create_table``: ``"add"`` it (default), ``"fail"`` or ``"ignore"``
    it. ``delete_policy="soft_delete"`` marks rows that left the source in
    ``__brokoli_deleted_at``; it needs ``key_columns``. ``route_rejects``
    writes the rows that the target refuses to ``<table>_rejects`` and goes
    on, instead of failing.

    ``cdc=True`` follows a PostgreSQL table through its change log, deletes
    included, after a first full copy. It needs ``source_table`` and
    ``key_columns``; ``query`` may be left out and then copies the whole
    table. ``cdc_max_batch`` limits the changes that one run applies
    (default 10000)::

        migrate("Follow orders", source_conn_id="shop",
                target_conn_id="warehouse", cdc=True,
                source_table="public.orders", table="orders",
                key_columns=["id"], create_table=True)

    These options need server 0.29.0 or newer.

    ``dedup_policy`` is for ``mode="upsert"`` and works as in :func:`sink_db`.

    Example::

        with Pipeline("Replicate") as p:
            migrate("Copy users",
                    source_conn_id="oltp", target_conn_id="warehouse",
                    query="SELECT * FROM users", cursor_column="updated_at",
                    table="analytics.users", mode="upsert", key_columns=["id"],
                    chunk_size=1000)
    """
    optional: dict = {
        "source_conn_id": source_conn_id,
        "dest_conn_id": target_conn_id,
        "key_columns": (
            list(key_columns) if key_columns is not UNSET and key_columns is not None else UNSET
        ),
        "dialect": dialect,
        "chunk_size": chunk_size,
        "create_table": create_table,
        "incremental": True if cursor_column is not UNSET and cursor_column else UNSET,
        "cursor_column": cursor_column,
        "cursor_null_policy": cursor_null_policy,
        "drift_policy": drift_policy,
        "delete_policy": delete_policy,
        "route_rejects": route_rejects,
        "cdc": cdc,
        "source_table": source_table,
        "cdc_max_batch": cdc_max_batch,
        "dedup_policy": dedup_policy,
    }
    if cdc is True and not query and source_table is not UNSET and source_table:
        query = f"SELECT * FROM {source_table}"
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    optional["partition"] = _migrate_partition(partition)
    optional["pool"] = pool

    config = _build_config(
        {
            "source_uri": source_uri,
            "dest_uri": target_uri,
            "source_query": query,
            "dest_table": table,
            "mode": mode,
        },
        optional,
    )
    return _register_node("migrate", name, config, ref_cls=DatasetRef, node_key=node_key)


def _dbt_vars(vars: Any) -> Any:
    """dbt ``--vars`` as the server reads it: a string. A mapping becomes
    compact JSON with sorted keys, so the same vars always compile to the
    same IR (and the TypeScript SDK emits the same string)."""
    if isinstance(vars, Mapping):
        return json.dumps(dict(vars), sort_keys=True, separators=(",", ":"))
    return vars


def dbt(
    name: str,
    command: str = "run",
    project_dir: Any = UNSET,
    target: Any = UNSET,
    select: Any = UNSET,
    profiles_dir: Any = UNSET,
    vars: Any = UNSET,
    input: Optional[NodeRef] = None,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
    conn_id: Any = UNSET,
    target_schema: Any = UNSET,
    output_model: Any = UNSET,
    pool: Any = UNSET,
) -> DatasetRef:
    """Run dbt commands -- run, test, build, seed, snapshot, compile, ls.

    ``vars`` is passed to dbt's ``--vars``: a dict is sent as JSON, a
    string as written. ``conn_id`` generates the dbt profile from a Brokoli
    connection, so the warehouse password is not kept twice; an explicit
    ``profiles_dir`` still wins. ``target_schema`` sets the schema of that
    generated profile. ``output_model`` names the model whose table this
    node hands downstream when the selection builds more than one.

    A dbt node reads from the warehouse itself (via ``conn_id`` or a
    ``profiles_dir``), so it is a source: it takes no upstream input and
    cannot receive an incoming edge. Wire its output onward instead.

    Example::

        with Pipeline("Analytics") as p:
            models = dbt("Transform", command="build",
                         select="staging.events marts.revenue",
                         project_dir="/app/dbt", target="prod")
            models >> notify("Done", notify_type="slack",
                             webhook_url="https://hooks.slack.com/...")
    """
    optional: dict = {
        "project_dir": project_dir,
        "target": target,
        "select": select,
        "profiles_dir": profiles_dir,
        "vars": _dbt_vars(vars),
        "conn_id": conn_id,
        "target_schema": target_schema,
        "output_model": output_model,
    }
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    optional["pool"] = pool
    config = _build_config({"command": command}, optional)
    return _register_node(
        "dbt",
        name,
        config,
        *_input_args(input),
        ref_cls=DatasetRef,
        node_key=node_key,
    )


def notify(
    name: str,
    input: Optional[NodeRef] = None,
    notify_type: str = "webhook",
    webhook_url: str = "",
    message: Any = UNSET,
    channel: Any = UNSET,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
) -> NodeRef:
    """Send a notification -- Slack, webhook, or email.

    Example::

        with Pipeline("ETL") as p:
            data = source_api("Fetch", url="https://api.example.com/data")
            data >> notify("Alert Team", notify_type="slack",
                           webhook_url="https://hooks.slack.com/...",
                           message="Pipeline {{pipeline}} completed with {{rows}} rows",
                           channel="#data-alerts")
    """
    optional: dict = {
        "message": message,
        "channel": channel,
    }
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, timeout)
    config = _build_config(
        {"notify_type": notify_type, "webhook_url": webhook_url},
        optional,
    )
    return _register_node("notify", name, config, *_input_args(input), node_key=node_key)


def _go_duration(value: Any) -> Any:
    """A duration as the server reads it: a Go duration string like ``"90s"``.

    Strings pass through unchanged; a number is seconds; a
    ``datetime.timedelta`` is converted.
    """
    if isinstance(value, datetime.timedelta):
        value = value.total_seconds()
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        if float(value).is_integer():
            return f"{int(value)}s"
        return f"{int(round(value * 1000))}ms"
    return value


_WAIT_CONDITIONS = ("file_exists", "http", "interval_elapsed", "pipeline")


def wait(
    name: str,
    input: Optional[NodeRef] = None,
    condition: str = "",
    path: Any = UNSET,
    url: Any = UNSET,
    expect_status: Any = UNSET,
    offset: Any = UNSET,
    pipeline_id: Any = UNSET,
    poll_interval: Any = UNSET,
    timeout: Any = UNSET,
    node_key: Optional[str] = None,
) -> DatasetRef:
    """Wait for a condition without holding a run slot.

    When the condition is not met yet, the run parks: it frees its
    concurrency slot, and the server re-checks every ``poll_interval``
    (default 30s) until the condition holds or ``timeout`` (default 6h)
    passes, which fails the node. Any input passes through unchanged.

    ``condition`` is one of:

    * ``"file_exists"`` -- ``path`` (a path or glob in an allowed data
      directory) matches something.
    * ``"http"`` -- ``GET url`` returns ``expect_status`` (default 200).
    * ``"interval_elapsed"`` -- the run's data interval has ended, plus
      ``offset``.
    * ``"pipeline"`` -- the latest run of ``pipeline_id`` succeeded.

    Durations (``poll_interval``, ``timeout``, ``offset``) take a Go
    duration string such as ``"90s"`` or ``"2h30m"``, a number of seconds,
    or a ``datetime.timedelta``.

    A wait is a pass-through: it sits between two nodes and holds the rows
    until its condition holds, so wire it after a source (not before one --
    a source takes no incoming edge).

    Example::

        with Pipeline("Daily load") as p:
            rows = source_file("Read export", path="/data/exports/${run.date}/orders.csv")
            ready = wait("Approval landed", input=rows, condition="file_exists",
                         path="/data/approvals/${run.date}/ok.flag",
                         poll_interval="5m", timeout="4h")
            ready >> sink_db("Publish", table="orders", conn_id="dwh")
    """
    optional: dict = {
        "path": path,
        "url": url,
        "expect_status": expect_status,
        "offset": _go_duration(offset) if offset is not UNSET else UNSET,
        "pipeline_id": pipeline_id,
        "poll_interval": _go_duration(poll_interval) if poll_interval is not UNSET else UNSET,
        "timeout": _go_duration(timeout) if timeout is not UNSET else UNSET,
    }
    config = _build_config({"condition": condition}, optional)
    return _register_node(
        "wait", name, config, *_input_args(input), ref_cls=DatasetRef, node_key=node_key
    )


def call(
    name: str,
    pipeline: Any,
    params: Optional[dict[str, Any]] = None,
    node_key: Optional[str] = None,
    retries: Any = UNSET,
    retry_backoff: str = "exponential",
    retry_delay: Any = UNSET,
) -> DatasetRef:
    """Run another pipeline as a step, and continue when it has succeeded.

    ``pipeline`` is its ``pipeline_id``, or the :class:`Pipeline` itself. It
    must be in the same workspace. ``params`` are the text values that its
    ``${param.name}`` references read.

    The called pipeline has a run of its own. This node fails when that run
    fails, is cancelled, or has not finished after 24 hours. It returns one row
    with ``child_run_id``, ``pipeline_id`` and ``status``, and not the data
    of the run.

    ``retries`` runs the pipeline again when its run fails, each time as a new
    run with 24 hours of its own. The retries of a call need server 0.37: an
    older one looks at the failed run again. ``retry_delay`` is in milliseconds.

    A node before it only orders it: ``a >> call(...)`` starts the pipeline when
    ``a`` has succeeded, and passes nothing on. That, and a call without any
    edge in a pipeline of several nodes, need server 0.32.

    Example::

        with Pipeline("Nightly", schedule="0 2 * * *") as p:
            regions = call("Load regions", "load-regions")
            orders = call("Load orders", "load-orders", params={"date": "${run.date}"})
            report = call("Build report", "build-report")
            (regions | orders) >> report
    """
    if isinstance(pipeline, Pipeline):
        pipeline = pipeline.pipeline_id
    # Text, because a server before 0.32 writes a large number as 2.0261014e+07.
    optional = {"params": text_params(params) or UNSET}
    _add_retry_timeout(optional, retries, retry_backoff, retry_delay, UNSET)
    config = _build_config({"pipeline_id": pipeline}, optional)
    return _register_node("call", name, config, ref_cls=DatasetRef, node_key=node_key)


_PLUGIN_CAPABILITIES = {
    "source": ["source", "dataset-output"],
    "sink": ["sink"],
    "transform": ["compute", "dataset-output"],
    "action": ["compute", "dataset-output"],
}


def plugin(
    name: str,
    type: str,
    *,
    stream: Optional[str] = None,
    config: Optional[dict[str, Any]] = None,
    input: Optional[NodeRef] = None,
    kind: Optional[str] = None,
    node_key: Optional[str] = None,
) -> DatasetRef:
    """Run a node that a plugin on the server provides.

    ``type`` is the node type that the plugin declares, such as
    ``"source_example_hello"``. A source or a sink also needs ``stream``, the one
    of the plugin's streams to read or write. ``config`` holds the plugin's own
    settings. The plugin must be installed on the server before the deploy.

    ``kind`` is ``"source"``, ``"sink"``, ``"transform"`` or ``"action"``, as the
    plugin declares. Leave it out when ``type`` starts with ``source_`` or
    ``sink_``, or is a transform. An action does something, with or without an
    ``input``, so a pipeline can start with one.

    A node type that uses saved connections gets the ones that ``config`` names
    in ``conn_id`` or in the list ``connections``.

    Example::

        greetings = plugin("Greetings", "source_example_hello", stream="greetings")
        greetings >> sink_file("Save", path="/data/hello.csv")
    """
    if not type:
        raise PipelineError(f"plugin({name!r}): type is the node type that the plugin declares")
    if type in NODE_TYPES:
        raise PipelineError(f"plugin({name!r}): {type} is a node type of Brokoli, not of a plugin")
    if kind is None:
        prefix = type.partition("_")[0]
        kind = prefix if prefix in _PLUGIN_CAPABILITIES else "transform"
    if kind not in _PLUGIN_CAPABILITIES:
        raise PipelineError(
            f"plugin({name!r}): kind={kind!r} must be one of {tuple(_PLUGIN_CAPABILITIES)}"
        )
    if kind in ("source", "sink") and not stream:
        raise PipelineError(f"plugin({name!r}): a {kind} needs stream=")
    settings = _build_config(dict(config or {}), {"stream": UNSET if stream is None else stream})
    return _register_node(
        type,
        name,
        settings,
        *_input_args(input),
        ref_cls=DatasetRef,
        node_key=node_key,
        capabilities=_PLUGIN_CAPABILITIES[kind],
    )


def apply_pipelines(
    name: str,
    input: NodeRef,
    apply: str = "review",
    max_pipelines: Any = UNSET,
    max_nodes: Any = UNSET,
    allow_empty: Any = UNSET,
    run_on_input_change: Any = UNSET,
    node_key: Optional[str] = None,
) -> DatasetRef:
    """Create, update and retire pipelines to match the definitions in *input*.

    This makes the pipeline holding it a *generator*. *input* has one row for
    each pipeline: a ``key`` that names it from one run to the next, and its
    definition in ``pipeline``, in the form ``Pipeline.to_json()`` returns.
    A pipeline whose key is no longer returned is paused and kept.

    A run acts with the permissions of whoever last saved the generator.

    Args:
        apply: ``"review"`` creates new pipelines paused and proposes each
            later change as a change request. ``"auto"`` applies them.
        max_pipelines: The run fails when more are returned. The server's
            default is 100, and its limit 1000.
        max_nodes: The most nodes in each pipeline, up to 500.
        allow_empty: Accept an input without rows, which retires every
            pipeline this one made. Otherwise the run fails.
        run_on_input_change: Also run after another pipeline in the workspace
            writes a file or table that this one reads.

    Returns:
        A ref to a dataset saying what was done, with a row for each
        pipeline: ``key``, ``pipeline_id``, ``name``, ``action``, ``detail``.

    Example::

        with Pipeline("Shop loads", schedule="0 5 * * *") as p:
            shops = source_db("Shops", query="SELECT id, api_url FROM shops", conn_id="crm")
            apply_pipelines("Apply", define(shops), apply="auto")

        # where define is a @task returning
        # [{"key": 42, "pipeline": {"name": "Load 42", "nodes": [...], "edges": [...]}}, ...]
    """
    config = _build_config(
        {"apply": apply},
        {
            "max_pipelines": max_pipelines,
            "max_nodes": max_nodes,
            "allow_empty": allow_empty,
            "run_on_input_change": run_on_input_change,
        },
    )
    return _register_node(
        "apply_pipelines", name, config, input, ref_cls=DatasetRef, node_key=node_key
    )


def condition_node(
    name: str,
    expression: str = "",
    input: Optional[NodeRef] = None,
    node_key: Optional[str] = None,
) -> ConditionRef:
    """If/else branch based on a data condition.

    Example::

        with Pipeline("Branch") as p:
            data = source_db("Extract", query="SELECT * FROM events")
            gate = condition_node("Has data?", expression="row_count > 0",
                                  input=data)
            gate.when(sink_db("Load", table="events"))
            gate.otherwise(notify("No data", webhook_url="https://example.test"))
    """
    config = _build_config({"expression": expression}, {})
    return _register_node(
        "condition",
        name,
        config,
        *_input_args(input),
        ref_cls=ConditionRef,
        node_key=node_key,
    )


def parallel(*nodes: NodeRef) -> _MultiRef | NodeRef:
    """Mark nodes as parallel.  Returns a multi-ref for chaining.

    Example::

        with Pipeline("Fan-out") as p:
            raw = source_db("Extract", query="SELECT 1")
            a = transform("A", input=raw, rules=["FILTER x > 0"])
            b = transform("B", input=raw, rules=["FILTER x < 0"])
            parallel(a, b) >> sink_db("Load", table="results")
    """
    pipeline = Pipeline.current()
    refs = [n for n in nodes if isinstance(n, NodeRef)]

    owner = pipeline or (refs[0].pipeline if refs else None)
    if owner is not None:
        owner._validate_refs(refs)

    if len(refs) == 1:
        return refs[0]
    if owner is not None:
        return _MultiRef(refs, owner)
    return refs[0] if refs else nodes[0]


def union(name: str, *refs: NodeRef, node_key: Optional[str] = None) -> DatasetRef:
    """Combine multiple dataset/collection refs' manifests into one dataset.

    Compiles to a single ``union`` IR node (capabilities: ``compute``,
    ``dataset-output``) with an edge from each of *refs*, rather than a
    chain of individual merge edges.

    Equivalent, for a single upstream dynamic collection, to
    ``collection_ref.collect(mode="union")``
    (:meth:`brokoli.pipeline.CollectionRef.collect`) -- both compile to
    the same node type/capabilities/config, just with a different edge
    count (one edge per explicit ref here, vs. one edge from the
    collection there).

    Example::

        combined = union("Combine Pages", page_a, page_b, page_c)

    Note:
        SDK API surface and IR compilation only -- there is no backend
        support yet for actually combining dataset manifests at run time
        (brokoli-sdk#2).
    """
    if not refs:
        raise ValueError("union() requires at least one ref to combine")
    pipeline = _current_pipeline()
    return _build_union_node(pipeline, name, list(refs), node_key=node_key)

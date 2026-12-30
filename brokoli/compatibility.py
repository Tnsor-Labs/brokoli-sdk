"""Server compatibility negotiation for pipeline deployment."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
import warnings
from dataclasses import dataclass
from typing import Any, Iterable, Iterator

from brokoli.exceptions import CompatibilityError
from brokoli.pipeline import NODE_TYPES

REQUEST_TIMEOUT = 10
LEGACY_STATUS_CODES = {404, 405}

# ADR-030 §3: a feature that proves a server-side RUNTIME capability
# exists (a wrapper idiom, a worker language, a mount mechanism) must
# fail closed even when the server's response simply omits
# supported_execution_features -- absence cannot prove the runtime
# exists, and treating it as "predates the whole mechanism" stopped
# being a safe assumption the moment new runtime-existence features
# started shipping after capabilities advertising already existed. A
# purely declarative feature (data_intervals, conditional-routing, ...)
# keeps the legacy waiver below: an old server that genuinely predates
# GET /api/capabilities' execution-feature field can still run those.
# task-runtime-v1/task-bundle-v2/task-ports-v1 (ADR-032, ADR-033) are
# runtime-existence features by the same reasoning: a server old enough
# to omit the field entirely cannot have a task-runtime harness, a v2
# bundle resolver, or port-aware routing. Without them here, a task
# pipeline would PASS preflight against such a server and then be
# hard-refused by its validator -- the exact "deployed, then fails" case
# this gate exists to prevent.
RUNTIME_EXISTENCE_FEATURES = frozenset(
    {
        "code-streaming-emit",
        "code-typescript",
        "task-bundles",
        "task-parameters-v1",
        "task-runtime-v1",
        "task-bundle-v2",
        "task-ports-v1",
        # ADR-050: a server old enough to omit the feature list predates
        # mapping, and would ignore a `map` block and run the node once
        # over its whole input.
        "node-map",
        # ADR-050 phase 2: likewise predates the group executor -- it would
        # not run a group's subgraph at all, so a group pipeline must fail
        # closed rather than pass preflight against it.
        "mapped-groups",
        # ADR-050 phase 4: a server without it cannot save what a generator
        # returns, so every run of one would fail.
        "pipeline-generators",
        # A server without it does not know the node type.
        "call",
        # A server without it would let the runs overlap.
        "run-overlap",
    }
)


class LegacyServerWarning(UserWarning):
    """The target server could not prove pipeline IR compatibility."""


@dataclass(frozen=True)
class ServerCapabilities:
    """Capability fields required by the current SDK preflight.

    ``supported_execution_features`` is ``None`` when the server predates
    the field (pre-v0.10.11): those servers execute several gated
    features without advertising them, so absence means "skip feature
    gating", never "no features". A present-but-malformed field fails
    closed like every other capability field.
    """

    supported_ir_versions: tuple[str, ...]
    supported_execution_features: tuple[str, ...] | None = None
    # The node types the server knows (the keys of node_type_capabilities)
    # and the ones its operator turned off. None when the server predates
    # the field, which skips the check rather than failing it.
    node_types: tuple[str, ...] | None = None
    disabled_node_types: tuple[str, ...] | None = None
    # The node types a `map` block may be put on (ADR-050). None when the
    # server predates the field; such a server cannot advertise node-map
    # either, so a mapped pipeline is refused for that instead.
    map_node_types: tuple[str, ...] | None = None
    # PUT /api/pipelines/by-pipeline-id/{pipeline_id} creates or replaces.
    pipeline_upsert: bool = False


def upsert_path(pipeline_id: str) -> str:
    """The path that creates or replaces the pipeline with *pipeline_id*."""
    return f"/api/pipelines/by-pipeline-id/{urllib.parse.quote(pipeline_id, safe='')}"


def _legacy_or_raise(message: str, allow_legacy_server: bool) -> None:
    if not allow_legacy_server:
        raise CompatibilityError(
            f"{message} Re-run with --allow-legacy-server only if this is a "
            "trusted server version that predates GET /api/capabilities."
        )
    warnings.warn(
        f"{message} Continuing because --allow-legacy-server was explicitly set; "
        "pipeline IR compatibility could not be verified.",
        LegacyServerWarning,
        stacklevel=3,
    )


def fetch_server_capabilities(
    server: str,
    auth_header: str = "",
    *,
    allow_legacy_server: bool = False,
) -> ServerCapabilities | None:
    """Fetch and validate the server's pipeline compatibility response.

    ``None`` is returned only when an unavailable legacy endpoint was
    explicitly allowed. A server that reports an incompatible version can
    never be bypassed with the legacy flag.
    """
    server = server.rstrip("/")
    headers = {"Authorization": auth_header} if auth_header else {}
    request = urllib.request.Request(
        f"{server}/api/capabilities",
        headers=headers,
        method="GET",
    )

    try:
        response = urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT)
        payload = json.loads(response.read())
    except urllib.error.HTTPError as exc:
        if exc.code in (401, 403):
            raise CompatibilityError(
                f"Server {server} rejected the capability check with HTTP {exc.code}. "
                "Verify the Brokoli token or API key."
            ) from exc
        if exc.code in LEGACY_STATUS_CODES:
            _legacy_or_raise(
                f"Server {server} does not expose GET /api/capabilities (HTTP {exc.code}).",
                allow_legacy_server,
            )
            return None
        raise CompatibilityError(
            f"Server {server} capability check failed with HTTP {exc.code}; deployment was blocked."
        ) from exc
    except (urllib.error.URLError, TimeoutError) as exc:
        reason = getattr(exc, "reason", str(exc))
        _legacy_or_raise(
            f"Could not reach {server} to verify pipeline compatibility: {reason}.",
            allow_legacy_server,
        )
        return None
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CompatibilityError(
            f"Server {server} returned malformed JSON from /api/capabilities; "
            "deployment was blocked."
        ) from exc

    if not isinstance(payload, dict):
        raise CompatibilityError(
            f"Server {server} returned an invalid /api/capabilities payload: "
            "expected a JSON object."
        )

    versions = payload.get("supported_ir_versions")
    if (
        not isinstance(versions, list)
        or not versions
        or any(not isinstance(version, str) or not version for version in versions)
    ):
        raise CompatibilityError(
            f"Server {server} returned an invalid /api/capabilities payload: "
            "'supported_ir_versions' must be a non-empty list of strings."
        )

    features = payload.get("supported_execution_features")
    if features is not None and (
        not isinstance(features, list) or any(not isinstance(f, str) or not f for f in features)
    ):
        raise CompatibilityError(
            f"Server {server} returned an invalid /api/capabilities payload: "
            "'supported_execution_features' must be a list of non-empty strings."
        )

    node_type_capabilities = payload.get("node_type_capabilities")
    if node_type_capabilities is not None and not isinstance(node_type_capabilities, dict):
        raise CompatibilityError(
            f"Server {server} returned an invalid /api/capabilities payload: "
            "'node_type_capabilities' must be an object."
        )

    # A server that disables nothing may send null rather than [].
    disabled = payload.get("disabled_node_types")
    if disabled is not None and (
        not isinstance(disabled, list) or any(not isinstance(t, str) or not t for t in disabled)
    ):
        raise CompatibilityError(
            f"Server {server} returned an invalid /api/capabilities payload: "
            "'disabled_node_types' must be a list of non-empty strings."
        )

    map_types = payload.get("map_node_types")
    if map_types is not None and (
        not isinstance(map_types, list) or any(not isinstance(t, str) or not t for t in map_types)
    ):
        raise CompatibilityError(
            f"Server {server} returned an invalid /api/capabilities payload: "
            "'map_node_types' must be a list of non-empty strings."
        )

    return ServerCapabilities(
        tuple(versions),
        None if features is None else tuple(features),
        None if node_type_capabilities is None else tuple(node_type_capabilities),
        None if disabled is None and node_type_capabilities is None else tuple(disabled or ()),
        None if map_types is None else tuple(map_types),
        # Only a literal true: anything else means asking the older way.
        payload.get("pipeline_upsert") is True,
    )


# Node types the server's node_type_capabilities table does not list
# although it runs them: "task" is gated by its execution features instead
# (task-runtime-v1, task-bundle-v2), which required_execution_features
# already checks. So is "group" (mapped-groups).
_UNLISTED_NODE_TYPES = frozenset({"task", "group"})


# Options that a server from before them ignores, which would give a wrong
# result and no error: a file named like the pattern, a full copy instead of an
# incremental one.
_OPTIONS_OLD_SERVERS_IGNORE = {
    "source_file": ("pick", "after_read"),
    "migrate": ("cursor_column", "cdc", "drift_policy", "delete_policy", "route_rejects"),
}


def _all_nodes(nodes: Any) -> Iterator[dict[str, Any]]:
    """Every node, with those inside groups."""
    for node in nodes or []:
        if isinstance(node, dict):
            yield node
            yield from _all_nodes(node.get("nodes"))


def node_type_problems(payload: dict[str, Any], capabilities: ServerCapabilities) -> list[str]:
    """Why the server would refuse the pipeline's node types, if it would.

    A node type the server does not list is one it predates; one in its
    ``disabled_node_types`` is one its operator turned off. Either way the
    server's validator refuses the pipeline, so deploy says so first. A
    ``map`` block on a type outside the server's ``map_node_types`` is
    refused the same way (ADR-050).
    """
    types: set[str] = set()
    mapped: set[str] = set()
    for node in _all_nodes(payload.get("nodes")):
        if isinstance(node.get("type"), str):
            types.add(node["type"])
            config = node.get("config")
            # A group maps by nature, so map_node_types does not list it.
            if isinstance(config, dict) and "map" in config and node["type"] != "group":
                mapped.add(node["type"])
    problems: list[str] = []
    disabled = set(capabilities.disabled_node_types or ())
    for node_type in sorted(types):
        if node_type in disabled:
            problems.append(f"{node_type} nodes are disabled on this server")
        elif (
            capabilities.node_types is not None
            and node_type not in capabilities.node_types
            # A plugin's type is not listed either; the server refuses the
            # pipeline when the plugin is not installed.
            and node_type in NODE_TYPES - _UNLISTED_NODE_TYPES
        ):
            problems.append(
                f"this server does not know the {node_type} node type; upgrade the server"
            )
    # pipeline_upsert arrived in 0.29.0, so a server without it is older.
    if not capabilities.pipeline_upsert:
        for node_type, options in _OPTIONS_OLD_SERVERS_IGNORE.items():
            used = {
                option
                for node in _all_nodes(payload.get("nodes"))
                if node.get("type") == node_type
                for option in node.get("config") or {}
            }
            problems.extend(
                f"this server ignores {option} on {node_type} nodes; upgrade it to 0.29.0"
                for option in options
                if option in used
            )
    if capabilities.map_node_types is not None:
        mappable = set(capabilities.map_node_types)
        for node_type in sorted(mapped - mappable):
            problems.append(
                f"this server cannot map {node_type} nodes (it maps "
                f"{', '.join(sorted(mappable)) or 'none'})"
            )
    return problems


# Feature names follow the server's vocabulary (models.SupportedExecutionFeatures
# in the core repo). "dataset-map"/"dataset-filter" are reserved names the
# server deliberately does not advertise yet -- its runtime rejects
# SDK-emitted configs for those nodes -- so requiring them here correctly
# blocks deployment to any feature-advertising server until they run.
def required_execution_features(payload: dict[str, Any]) -> set[str]:
    """The execution features a compiled pipeline payload depends on."""
    required: set[str] = set()

    def _scan(nodes: Any, edges: Any) -> None:
        """Collect the features a set of nodes/edges needs. Recurses into a
        group's inner subgraph (ADR-050 phase 2), so an inner task, an inner
        conditional edge or a nested group are gated like any top-level one."""
        for edge in edges or []:
            if not isinstance(edge, dict):
                continue
            if "condition" in edge:
                required.add("conditional-routing")
            # ADR-032 named ports. No released server advertises
            # task-ports-v1 yet, so this gate refuses every port-carrying
            # deploy -- deliberately. The alternative is worse: a server that
            # doesn't understand from_port/to_port drops them and silently
            # routes the edge as if it were unported, which is a wrong
            # pipeline rather than a refused one.
            if edge.get("from_port") or edge.get("to_port"):
                required.add("task-ports-v1")
        for node in nodes or []:
            if not isinstance(node, dict):
                continue
            config = node.get("config") or {}
            node_type = node.get("type")
            # ADR-032 rollout step 3 (#439): a node's "interface" field is
            # additive IR, but a server that doesn't advertise
            # task-interface-v1 may not even accept IR 2.2 -- refuse at
            # deploy preflight rather than let a strict decoder 400 it.
            if node.get("interface") is not None:
                required.add("task-interface-v1")
            if "expansion" in config:
                required.add("dynamic-expansion")
            if node_type == "apply_pipelines":
                required.add("pipeline-generators")
            if node_type == "call":
                required.add("call")
            if node_type == "group":
                # ADR-050 phase 2: a group's own map block is run by the group
                # executor, advertised as "mapped-groups" -- not the
                # single-node "node-map" feature -- so a group requires
                # mapped-groups even though its config carries "map". Accepting
                # ir_version 2.3 does not imply the executor runs, exactly as
                # 2.2 acceptance does not imply task-interface routing, so this
                # is a deploy refusal against a server that lacks it. The inner
                # subgraph can need features of its own, so scan it too.
                required.add("mapped-groups")
                _scan(node.get("nodes"), node.get("edges"))
            elif "map" in config:
                # ADR-050: a server without node-map ignores the block and runs
                # the node once over its whole input -- a green run and a wrong
                # answer -- so this is a deploy refusal, never a warning.
                required.add("node-map")
            if node_type == "task":
                # ADR-033: a "task" node is a whole separate execution path
                # (task-bundle/v2 payload dispatched over the
                # brokoli.task-runtime/v1 protocol), not a variant of "code".
                # A server that predates it doesn't merely lack a feature --
                # its validator hard-refuses any pipeline containing one, so
                # without this gate the deploy fails server-side with a
                # structural error that says nothing about which server
                # capability was missing. task_bundle is mandatory on a task
                # node (optional on a code node), so both features always
                # travel together.
                required.add("task-runtime-v1")
                required.add("task-bundle-v2")
            if config.get("input_as") == "table":
                # A server from before tables passes the task a list of rows,
                # and the task fails on it.
                required.add("task-tables-v1")
            if node_type == "union":
                required.add("union")
            elif node_type == "dataset_map":
                required.add("dataset-map")
            elif node_type == "dataset_filter":
                required.add("dataset-filter")
            # Plain pagination long predates feature advertising; the
            # execution policy block is what implies checkpoint/page-retry
            # runtime semantics.
            if node_type == "source_api" and "execution" in config and "pagination" in config:
                required.add("pagination-checkpoints")
            # emit()/begin_emit() are wrapper contract features (ADR-029,
            # core "code-streaming-emit"): on a server whose wrapper
            # predates them the names simply don't exist and the script
            # fails at run time -- or worse, a bare emit falls back to
            # passthrough. A string scan is the same pragmatic test the
            # pagination gate uses: false positives (the word in a comment)
            # only ever refuse a deploy against a server too old to run
            # modern scripts anyway.
            if node_type == "code":
                # code(language="typescript") is accepted by this SDK, but the
                # server advertises code-typescript only when a Node runtime
                # actually resolved at startup (it is not in the static
                # feature list). Without this gate a Python-authored
                # TypeScript node deploys against a server with no Node and
                # fails at run time. The TypeScript SDK has always gated
                # this; the Python SDK can author the same node and did not.
                if config.get("language") == "typescript":
                    required.add("code-typescript")
                script = config.get("script") or ""
                if "emit(" in script or "begin_emit(" in script:
                    required.add("code-streaming-emit")
                if "task_bundle" in config:
                    # ADR-031: task bundles need a server that can resolve and
                    # mount them; an older server (no such feature) must be
                    # refused at deploy, never reach "deployed, then fails at
                    # run time".
                    required.add("task-bundles")

    _scan(payload.get("nodes"), payload.get("edges"))
    # catch_up compiles to the pipeline-level catchup field (ADR-028):
    # per-interval catch-up only exists on servers that advertise
    # data_intervals, and older strict decoders reject the field outright.
    if payload.get("catchup"):
        required.add("data_intervals")
    if payload.get("overlap"):
        required.add("run-overlap")
    # ADR-032 rollout step 3: a pipeline-level "parameters" declaration
    # needs the same gate as a node's own "interface" field above.
    if payload.get("parameters"):
        required.add("task-interface-v1")
        # ...and a second, stricter gate. task-interface-v1 only says the
        # server understands the declaration; it does not say the server
        # DELIVERS the resolved values to the task. Until #487 that was
        # exactly the gap: servers validated a submitted parameter,
        # recorded it on the run, and then ran the task with its default,
        # producing a green run and a wrong answer. Refusing here is the
        # only way an SDK can keep a declaring pipeline off a server that
        # would silently ignore what the user submitted.
        required.add("task-parameters-v1")
    return required


def preflight_server_compatibility(
    pipelines: Iterable[Any],
    server: str,
    auth_header: str = "",
    *,
    allow_legacy_server: bool = False,
) -> ServerCapabilities | None:
    """Fail before persistence if any pipeline IR is unsupported.

    Returns what the server can do, or ``None`` for an allowed legacy server
    that does not say.
    """
    pipeline_list = list(pipelines)
    capabilities = fetch_server_capabilities(
        server,
        auth_header,
        allow_legacy_server=allow_legacy_server,
    )
    if capabilities is None:
        return None

    supported = set(capabilities.supported_ir_versions)
    for pipeline in pipeline_list:
        payload = pipeline.to_json()
        ir_version = payload.get("ir_version")
        if not isinstance(ir_version, str) or not ir_version:
            name = getattr(pipeline, "name", "<unnamed>")
            raise CompatibilityError(
                f"Pipeline {name!r} does not declare a valid 'ir_version'; deployment was blocked."
            )
        if ir_version not in supported:
            name = getattr(pipeline, "name", "<unnamed>")
            supported_text = ", ".join(capabilities.supported_ir_versions)
            raise CompatibilityError(
                f"Pipeline {name!r} requires IR {ir_version}, but server "
                f"{server.rstrip('/')} supports: {supported_text}. Upgrade the "
                "server or use a compatible SDK. --allow-legacy-server cannot "
                "override a version mismatch reported by the server."
            )

        required = required_execution_features(payload)
        if capabilities.supported_execution_features is not None:
            missing = required - set(capabilities.supported_execution_features)
        else:
            # This server responded to GET /api/capabilities (it is not
            # the LEGACY_STATUS_CODES case above) but its payload simply
            # has no 'supported_execution_features' key -- a real,
            # narrow window of servers that shipped capabilities before
            # that field existed. Declarative features get the legacy
            # waiver they always had; runtime-existence features do not,
            # because a server old enough to omit the field cannot have
            # the wrapper/worker/mount machinery a 0.11.x+ feature name
            # refers to.
            missing = required & RUNTIME_EXISTENCE_FEATURES
        problems = node_type_problems(payload, capabilities)
        if problems:
            name = getattr(pipeline, "name", "<unnamed>")
            raise CompatibilityError(
                f"Pipeline {name!r} cannot run on {server.rstrip('/')}: "
                + "; ".join(problems)
                + ". --allow-legacy-server cannot override this."
            )

        if missing:
            name = getattr(pipeline, "name", "<unnamed>")
            missing_text = ", ".join(sorted(missing))
            raise CompatibilityError(
                f"Pipeline {name!r} requires execution feature(s) the "
                f"server does not support: {missing_text}. The server "
                "advertises what it can actually run; deploying anyway "
                "would persist a pipeline that fails at run time. "
                "--allow-legacy-server cannot override this."
            )
    return capabilities

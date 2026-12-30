"""Local test harness -- assert graph shape and task logic without a server.

brokoli-sdk#15 M2, and brokoli-sdk#57 item 9 for :func:`live_pipeline`.
The offline helpers *inspect* a compiled pipeline and *call* your task
functions in isolation; they deliberately do **not** run the DAG or
emulate the engine, since executing a pipeline is the Go runtime's job,
never a Python approximation of it. What you get:

* :class:`Graph` / :func:`graph` -- assert nodes, edges, and config
  without deploying.
* :func:`run_task` -- unit-test a task's Python logic on sample input.
* :func:`ir_snapshot` -- a canonical IR string for golden-file tests.
* :func:`assert_stable_ir` -- prove a builder recompiles to identical IR.
* :func:`live_pipeline` -- deploy for real against a running server, fire
  runs, and clean up -- for the integration tests the offline helpers
  above deliberately don't cover.

Typical use::

    from brokoli import Pipeline, source_api, transform, sink_db
    from brokoli.testing import graph, run_task, assert_stable_ir

    def build():
        with Pipeline("orders", pipeline_id="orders") as p:
            src = source_api("Fetch", url="https://api/orders")
            clean = transform("Clean", input=src,
                              rules=[{"type": "drop_columns", "columns": ["raw"]}])
            src >> clean >> sink_db("Load", table="orders", conn_id="dw")
        return p

    def test_shape():
        g = graph(build())
        g.assert_nodes("Fetch", "Clean", "Load")
        g.assert_edge("Fetch", "Clean")
        assert g.kind("Fetch") == "source_api"

    def test_stable():
        assert_stable_ir(build)   # recompiling unchanged source must not churn IR

    def test_runs_for_real():
        client = Client.from_env()
        with live_pipeline(client, build()) as lp:
            run = lp.run()
            detail = run.wait(timeout=60, raise_on_failure=True)
            assert detail["status"] == "success"
        # pipeline is deleted from the server here, pass or fail
"""

from __future__ import annotations

import os
import shlex
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from collections.abc import Mapping, Sequence
from typing import IO, Any, Callable, Iterator

from brokoli.client import APIError, Client, Run
from brokoli.ir import canonical_json, diff_ir, normalize_ir
from brokoli.pipeline import Pipeline

__all__ = [
    "BackendProcess",
    "Graph",
    "graph",
    "run_task",
    "ir_snapshot",
    "assert_stable_ir",
    "LivePipeline",
    "live_pipeline",
]


class BackendProcess:
    """Start a real Brokoli backend for contract/integration tests."""

    def __init__(
        self,
        command: Sequence[str] | str,
        *,
        server: str = "http://127.0.0.1:8080",
        startup_timeout: float = 30.0,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self.command = shlex.split(command) if isinstance(command, str) else list(command)
        if not self.command:
            raise ValueError("backend command must not be empty")
        self.server = server.rstrip("/")
        self.startup_timeout = startup_timeout
        self.env = dict(env or {})
        self.process: subprocess.Popen[bytes] | None = None
        # A file, because nobody reads while the tests run: a backend that
        # writes to a full pipe stops, and answers nothing any more.
        self._output: IO[bytes] | None = None

    def __enter__(self) -> "BackendProcess":
        environment = os.environ.copy()
        environment.update(self.env)
        environment["BROKOLI_TEST_SERVER_URL"] = self.server
        self._output = tempfile.TemporaryFile()
        self.process = subprocess.Popen(
            self.command,
            env=environment,
            stdout=self._output,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + self.startup_timeout
        health_url = f"{self.server}/health"
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                self._output.seek(0)
                output = self._output.read().decode(errors="replace")
                status = self.process.returncode
                self.close()
                raise RuntimeError(f"backend exited with status {status}: {output[-2000:]}")
            try:
                with urllib.request.urlopen(health_url, timeout=1):
                    return self
            except (urllib.error.URLError, TimeoutError):
                time.sleep(0.1)
        self.close()
        raise TimeoutError(f"backend did not become healthy within {self.startup_timeout:.1f}s")

    def close(self) -> None:
        if self._output is not None:
            self._output.close()
            self._output = None
        if self.process is None:
            return
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        self.process = None

    def __exit__(self, *_: object) -> None:
        self.close()


class Graph:
    """Read-only view of a compiled pipeline's nodes and edges.

    Edges are exposed by node *name* rather than internal id, so assertions
    read the way the pipeline was written. Look nodes up by either name or
    id; when two nodes share a name, name lookup resolves to the first one
    registered (ids are always unambiguous).
    """

    def __init__(self, pipeline: Pipeline) -> None:
        ir = pipeline.to_json()
        self._nodes: dict[str, dict[str, Any]] = {n["id"]: n for n in ir["nodes"]}
        self._id_by_name: dict[str, str] = {}
        for node in ir["nodes"]:
            self._id_by_name.setdefault(node["name"], node["id"])
        self._raw_edges: list[tuple[str, str]] = [(e["from"], e["to"]) for e in ir.get("edges", [])]

    def _resolve(self, key: str) -> str:
        if key in self._nodes:
            return key
        if key in self._id_by_name:
            return self._id_by_name[key]
        raise KeyError(f"no node named or id'd {key!r}; nodes are {sorted(self.node_names)}")

    @property
    def node_names(self) -> list[str]:
        return [n["name"] for n in self._nodes.values()]

    @property
    def ids(self) -> list[str]:
        return list(self._nodes)

    @property
    def edges(self) -> list[tuple[str, str]]:
        """Edges as ``(from_name, to_name)`` tuples."""
        name_of = {i: n["name"] for i, n in self._nodes.items()}
        return [(name_of[a], name_of[b]) for a, b in self._raw_edges]

    def node(self, key: str) -> dict[str, Any]:
        """The full node dict, by name or id."""
        return self._nodes[self._resolve(key)]

    def config(self, key: str) -> dict[str, Any]:
        """The node's ``config`` dict, by name or id."""
        return self.node(key).get("config", {})

    def kind(self, key: str) -> str:
        """The node's IR ``type`` (e.g. ``source_api``), by name or id."""
        return self.node(key)["type"]

    def has_edge(self, src: str, dst: str) -> bool:
        return (src, dst) in self.edges

    def downstream(self, key: str) -> list[str]:
        """Names of nodes directly downstream of *key*."""
        name = self.node(key)["name"]
        return [d for s, d in self.edges if s == name]

    def upstream(self, key: str) -> list[str]:
        """Names of nodes directly upstream of *key*."""
        name = self.node(key)["name"]
        return [s for s, d in self.edges if d == name]

    def __len__(self) -> int:
        return len(self._nodes)

    def __contains__(self, key: str) -> bool:
        try:
            self._resolve(key)
            return True
        except KeyError:
            return False

    # -- assertions: raise AssertionError with the actual state on failure --

    def assert_nodes(self, *names: str) -> None:
        """Assert the node-name set is exactly *names*."""
        actual, expected = set(self.node_names), set(names)
        if actual != expected:
            raise AssertionError(
                f"node set mismatch -- missing {sorted(expected - actual)}, "
                f"unexpected {sorted(actual - expected)}"
            )

    def assert_edge(self, src: str, dst: str) -> None:
        """Assert a direct edge ``src -> dst`` (by name) exists."""
        if not self.has_edge(src, dst):
            raise AssertionError(f"expected edge {src!r} -> {dst!r}; edges are {self.edges}")


def graph(pipeline: Pipeline) -> Graph:
    """Build a read-only :class:`Graph` view of *pipeline*."""
    return Graph(pipeline)


def run_task(task: Any, *args: Any, **kwargs: Any) -> Any:
    """Call a task's underlying Python function directly and return its result.

    Accepts any decorated wrapper (``@task``/``@source``/``@map``/...) or a
    plain function, and invokes the *real* function -- bypassing node
    registration -- so you can assert on its output. This tests your logic,
    not the engine; mock whatever I/O the function performs with
    :mod:`unittest.mock` as usual.
    """
    fn = getattr(task, "__wrapped__", task)
    if not callable(fn):
        raise TypeError(
            f"run_task expected a callable or a brokoli task wrapper, got {type(task).__name__}"
        )
    return fn(*args, **kwargs)


def ir_snapshot(pipeline: Pipeline) -> str:
    """A canonical, normalized IR string -- stable across unrelated edits.

    Ideal as a golden-file snapshot: store it once, and any *semantic*
    change to the pipeline shows up as a readable diff while cosmetic
    churn (dict ordering, layout positions) does not.
    """
    return canonical_json(normalize_ir(pipeline.to_json()))


def assert_stable_ir(builder: Callable[[], Pipeline]) -> None:
    """Assert that *builder* recompiles to identical IR.

    *builder* is a zero-arg callable that constructs and returns a fresh
    pipeline; it is called twice and the two normalized snapshots must
    match. This makes the SDK's determinism contract -- stable node ids and
    ordering, so unchanged source produces an unchanged semantic diff --
    testable in your own suite.
    """
    first = normalize_ir(builder().to_json())
    second = normalize_ir(builder().to_json())
    if first != second:
        raise AssertionError(
            "pipeline IR is not stable across rebuilds:\n"
            + diff_ir(
                second,
                first,
                local_label="rebuild-2",
                remote_label="rebuild-1",
            )
        )


@dataclass
class LivePipeline:
    """Handle to a pipeline deployed by :func:`live_pipeline` for the
    duration of one test. Not meant to be constructed directly."""

    client: Client
    remote: dict[str, Any]

    @property
    def id(self) -> str:
        """The server's internal id -- what run/delete/etc. actually key on."""
        return self.remote["id"]

    @property
    def pipeline_id(self) -> str:
        """The unique logical pipeline_id this test run deployed under."""
        return str(self.remote.get("pipeline_id", ""))

    def run(self, params: dict[str, str] | None = None) -> Run:
        """Trigger a run of this deployed pipeline."""
        return self.client.run(self.id, params)


@contextmanager
def live_pipeline(
    client: Client,
    pipeline: Pipeline,
    *,
    validate: bool = True,
    cleanup: bool = True,
) -> Iterator[LivePipeline]:
    """Deploy *pipeline* under a unique id, yield a handle to fire and
    observe real runs against it, and delete it from the server on exit.

    Formalizes what every verification script under brokoli-sdk#57
    reimplemented by hand: a unique pipeline_id per test run (so
    concurrent or repeated runs never collide on the server's slug
    uniqueness index, and a crashed prior run never leaves a stale
    pipeline in the way), and teardown that runs whether the test passed,
    failed, or raised.

    Mutates *pipeline*'s ``name``/``pipeline_id`` in place before
    deploying -- pass a freshly built ``Pipeline``, not one you still
    need under its original identity elsewhere.

    ``cleanup=False`` skips the delete on exit, useful when debugging a
    failing live test and you want to inspect the deployed pipeline
    afterward; you're responsible for removing it yourself at that point.

    Raises whatever :meth:`Client.deploy` raises (validation/compatibility
    errors) before ever yielding -- there is nothing to clean up in that
    case, since nothing was deployed.
    """
    suffix = uuid.uuid4().hex[:8]
    pipeline.pipeline_id = f"{pipeline.pipeline_id}-{suffix}"
    pipeline.name = f"{pipeline.name} ({suffix})"

    remote = client.deploy(pipeline, validate=validate)
    handle = LivePipeline(client=client, remote=remote)
    try:
        yield handle
    finally:
        if cleanup:
            try:
                client.delete_pipeline(handle.id)
            except APIError as exc:
                if exc.status != 404:
                    raise

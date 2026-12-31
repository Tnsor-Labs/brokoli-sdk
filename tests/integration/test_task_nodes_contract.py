"""Tasks that are deployed as ``task`` nodes, against the real backend.

See test_backend_contract.py for how to start one.
"""

import csv
import dataclasses
import datetime
import decimal
import importlib
import json
import os
import shlex
from typing import Optional

import pytest

from brokoli import Client, Map, Pipeline, sink_file, source_file, task, union
from brokoli.client import APIError, RunFailed
from brokoli.compatibility import fetch_server_capabilities
from brokoli.exceptions import CompatibilityError
from brokoli.result import TaskResult
from brokoli.testing import BackendProcess
from brokoli.validation import validate_pipeline

COMMAND = os.getenv("BROKOLI_BACKEND_COMMAND")
SERVER = os.getenv("BROKOLI_BACKEND_URL", "http://127.0.0.1:8080")


@pytest.fixture(scope="module")
def client():
    if not COMMAND:
        pytest.skip("BROKOLI_BACKEND_COMMAND is not configured")
    with BackendProcess(shlex.split(COMMAND), server=SERVER):
        yield Client.from_env(SERVER)


def _has(client, feature):
    server = fetch_server_capabilities(client.server, client._auth_header())
    return feature in (server.supported_execution_features or ())


@pytest.fixture
def ports(client):
    if not _has(client, "task-ports-v1"):
        pytest.skip("the backend has no task-ports-v1")


@pytest.fixture
def payments(tmp_path):
    path = tmp_path / "in.csv"
    path.write_text("id,kind,amount\n1,order,10.5\n2,refund,3\n3,order,7\n")
    return str(path)


def _run(client, pipeline, parameters=None):
    client.deploy(pipeline)
    detail = client.run(pipeline.pipeline_id, parameters=parameters).wait(
        timeout=120, raise_on_failure=True
    )
    assert detail["status"] == "success"
    return detail


def _rows(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


FACTOR = 2


def _double(row):
    return {**row, "double": row["amount"] * FACTOR}


def plain(rows):
    return [_double(row) for row in rows]


def in_place(rows):
    for row in rows:
        row["seen"] = True


def result(rows):
    return TaskResult(data=rows[:1], warnings=["only one"])


def columns_and_rows(rows):
    return {"columns": ["id"], "rows": [{"id": row["id"]} for row in rows]}


def nothing(rows):
    return []


def pandas_frame(rows):
    import pandas as pd

    return pd.DataFrame(rows).assign(note="p")


def polars_frame(rows):
    import polars as pl

    return pl.DataFrame(list(rows)).with_columns(note=pl.lit("p"))


def arrow_table(rows):
    import pyarrow as pa

    return pa.Table.from_pylist(rows)


def takes_a_table(rows: "pa.Table"):  # noqa: F821
    return rows.select(["id", "amount"])


def typed(
    rows,
    price: decimal.Decimal = decimal.Decimal("0.10"),
    day: datetime.date = datetime.date(2026, 1, 2),
    big: int = 2**60,
    words: list[str] = ["a"],
    unknown=5,
):
    return [
        {"price": repr(price), "day": repr(day), "big": big, "words": words[0], "unknown": unknown}
    ]


@pytest.mark.parametrize(
    "function, needs",
    [
        (plain, None),
        (in_place, None),
        (result, None),
        (columns_and_rows, None),
        (nothing, None),
        (typed, None),
        (pandas_frame, "pandas"),
        (polars_frame, "polars"),
        (arrow_table, "pyarrow"),
        (takes_a_table, "pyarrow"),
    ],
    ids=lambda value: getattr(value, "__name__", ""),
)
@pytest.mark.parametrize("package", ["auto", "module"])
def test_a_task_gives_the_same_rows_as_either_node(
    client, payments, tmp_path, function, needs, package
):
    if needs:
        pytest.importorskip(needs)
    if function is takes_a_table and not _has(client, "task-tables-v1"):
        pytest.skip("the backend has no task-tables-v1")
    written = {}
    for node in ("code", "task"):
        out = tmp_path / f"{node}.json"
        name = f"sdk-same-{function.__name__}-{package}-{node}-{os.getpid()}".replace("_", "-")
        with Pipeline(name, pipeline_id=name) as pipeline:
            step = task(node=node, package=package)(function)
            step(source_file("in", path=payments, format="csv")) >> sink_file(
                "out", path=str(out), format="json"
            )
        assert [n["type"] for n in pipeline.to_json()["nodes"]] == [
            "source_file",
            node,
            "sink_file",
        ]
        _run(client, pipeline, {"price": decimal.Decimal("1.50")} if function is typed else None)
        written[node] = json.loads(out.read_text()) or []  # older servers write null
    assert written["task"] == written["code"]
    if function is typed:
        assert written["task"][0]["price"] == "Decimal('1.50')"


def test_a_project_goes_along_with_the_task(client, payments, tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / ".git").mkdir()
    (project / "sdk_live_rates.py").write_text("RATE = 3\n")
    (project / "sdk_live_steps.py").write_text(
        "from sdk_live_rates import RATE\n\n"
        "def rated(rows):\n"
        "    return [{'id': r['id'], 'rated': float(r['amount']) * RATE} for r in rows]\n"
    )
    monkeypatch.syspath_prepend(str(project))
    monkeypatch.chdir(project)
    steps = importlib.import_module("sdk_live_steps")
    out = tmp_path / "out.csv"
    name = f"sdk-task-project-{os.getpid()}"
    with Pipeline(name, pipeline_id=name) as pipeline:
        rated = task(node="task", package="bundle")(steps.rated)
        rated(source_file("in", path=payments, format="csv")) >> sink_file(
            "out", path=str(out), format="csv"
        )
    _run(client, pipeline)
    assert [float(row["rated"]) for row in _rows(out)] == [31.5, 9.0, 21.0]


def test_a_task_node_may_be_the_first_step(client, tmp_path):
    out = tmp_path / "out.csv"
    name = f"sdk-task-first-{os.getpid()}"
    with Pipeline(name, pipeline_id=name) as pipeline:

        @task(node="task")
        def make():
            return [{"a": 1}]

        make() >> sink_file("out", path=str(out), format="csv")
    warnings = [w.message for w in validate_pipeline(pipeline).warnings]
    assert not any("nothing can start it" in message for message in warnings)
    try:
        client.deploy(pipeline)
    except APIError as error:
        if "at least one source node" not in str(error):
            raise
        pytest.skip("servers up to v0.31 want a source node")
    _run(client, pipeline)
    assert _rows(out) == [{"a": "1"}]


def test_a_plain_task_may_be_the_first_step(client, tmp_path):
    out = tmp_path / "out.csv"
    name = f"sdk-plain-first-{os.getpid()}"
    with Pipeline(name, pipeline_id=name) as p:

        @task
        def make():
            return [{"n": 1}, {"n": 2}]

        @task
        def label(name: str = "default"):
            return [{"name": name}]

        sink_file("Out", input=make(), path=str(out))
        sink_file("Label", input=label(), path=str(out) + ".label")
    try:
        client.deploy(p)
    except APIError as error:
        if "at least one source node" not in str(error):
            raise
        pytest.skip("servers up to v0.31 want a source node")
    _run(client, p, parameters={"name": "given"})
    assert _rows(out) == [{"n": "1"}, {"n": "2"}]
    assert _rows(str(out) + ".label") == [{"name": "given"}]


def test_a_mapped_task_node_runs_once_for_each_row(client, payments, tmp_path):
    out = tmp_path / "out.csv"
    name = f"sdk-task-map-{os.getpid()}"
    with Pipeline(name, pipeline_id=name) as pipeline:

        @task(node="task")
        def one(rows):
            return [{"id": rows[0]["id"], "of": len(rows)}]

        rows = source_file("in", path=payments, format="csv")
        one(map=Map(over=rows)) >> sink_file("out", path=str(out), format="csv")
    _run(client, pipeline)
    assert sorted((row["id"], row["of"]) for row in _rows(out)) == [
        ("1", "1"),
        ("2", "1"),
        ("3", "1"),
    ]


@dataclasses.dataclass
class Payment:
    id: int
    kind: str
    amount: float


def test_named_outputs_go_to_named_inputs(client, ports, payments, tmp_path):
    name = f"sdk-task-ports-{os.getpid()}"
    with Pipeline(name, pipeline_id=name) as pipeline:

        @task(outputs={"orders": list[Payment], "refunds": list, "none": Optional[list]})
        def split(rows):
            of = {kind: [r for r in rows if r["kind"] == kind] for kind in ("order", "refund")}
            orders = [{**r, "id": int(r["id"]), "amount": float(r["amount"])} for r in of["order"]]
            return {"orders": orders, "refunds": TaskResult(of["refund"]), "none": None}

        @task
        def report(paid, returned, limit: int = 5):
            return [{"paid": len(paid), "returned": len(returned), "limit": limit}]

        orders, refunds, _ = parts = split(source_file("in", path=payments, format="csv"))
        report(orders, refunds) >> sink_file(
            "report", path=str(tmp_path / "report.csv"), format="csv"
        )
        parts["refunds"] >> sink_file("refunds", path=str(tmp_path / "refunds.csv"), format="csv")
        union("both", orders, refunds) >> sink_file(
            "all", path=str(tmp_path / "all.csv"), format="csv"
        )
    _run(client, pipeline)
    assert _rows(tmp_path / "report.csv") == [{"paid": "2", "returned": "1", "limit": "5"}]
    assert [row["id"] for row in _rows(tmp_path / "refunds.csv")] == ["2"]
    assert sorted(row["id"] for row in _rows(tmp_path / "all.csv")) == ["1", "2", "3"]


def test_a_file_and_a_value_go_to_a_task(client, ports, payments, tmp_path):
    name = f"sdk-task-kinds-{os.getpid()}"
    with Pipeline(name, pipeline_id=name) as pipeline:

        @task(outputs={"file": bytes, "count": int, "maybe": Optional[int]})
        def summary(rows):
            return {"file": b"%d rows" % len(rows), "count": len(rows)}

        @task
        def look(count: int, file, left_out=5):
            return [{"count": repr(count), "file": repr(file), "left out": repr(left_out)}]

        @task(node="task")
        def whole(rows) -> int:
            return len(rows)

        @task
        def half(number):
            return [{"half": number / 2}]

        rows = source_file("in", path=payments, format="csv")
        parts = summary(rows)
        look(parts["count"], parts["file"], parts["maybe"]) >> sink_file(
            "look", path=str(tmp_path / "look.csv"), format="csv"
        )
        half(whole(rows)) >> sink_file("half", path=str(tmp_path / "half.csv"), format="csv")
    _run(client, pipeline)
    # The task gets the value itself, and a file by where it is.
    (look,) = _rows(tmp_path / "look.csv")
    assert look["count"] == "3" and look["left out"] == "None"
    assert "'size_bytes': 6" in look["file"] and "'uri': " in look["file"]
    assert _rows(tmp_path / "half.csv") == [{"half": "1.5"}]


WRONG = [
    ({"orders": []}, "no value for its output 'refunds'"),
    ({"orders": [], "refunds": [], "other": []}, "returned other, which is not an output"),
    ([], "declares the outputs orders, refunds and returned list"),
    ({"orders": [], "refunds": None}, "output 'refunds': .*NoneType"),
]


def test_a_task_that_returns_other_outputs_fails_and_says_which(client, ports, tmp_path):
    path = tmp_path / "which.csv"
    name = f"sdk-task-wrong-{os.getpid()}"
    with Pipeline(name, pipeline_id=name) as pipeline:

        @task(outputs=["orders", "refunds"])
        def split(rows):
            return WRONG[int(rows[0]["n"])][0]

        split(source_file("in", path=str(path), format="csv"))
    client.deploy(pipeline)
    for n, (_, says) in enumerate(WRONG):
        path.write_text(f"n\n{n}\n")
        with pytest.raises(RunFailed, match=says):
            client.run(pipeline.pipeline_id).wait(timeout=120, raise_on_failure=True)


def test_a_backend_without_named_ports_is_not_given_them(client, payments):
    if _has(client, "task-ports-v1"):
        pytest.skip("the backend has task-ports-v1")
    with Pipeline("p", pipeline_id=f"sdk-task-old-{os.getpid()}") as pipeline:

        @task(outputs=["a", "b"])
        def split(rows):
            return {"a": rows, "b": rows}

        parts = split(source_file("in", path=payments, format="csv"))
        parts["a"] >> sink_file("out", path="/tmp/never.csv", format="csv")
    with pytest.raises(CompatibilityError, match="task-ports-v1"):
        client.deploy(pipeline)

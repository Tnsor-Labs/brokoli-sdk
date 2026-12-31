"""``@task`` as a ``task`` node: ports, interface, bundle and entry module.

tests/integration/test_task_nodes_contract.py runs them on a real server.
"""

import copy
import datetime
import decimal
import io
import json
import sys
import tarfile
from pathlib import Path
from typing import Optional

import pytest

from brokoli import Map, Pipeline, group, sink_file, source_file, task
from brokoli.exceptions import PipelineError
from brokoli.result import TaskResult
from brokoli.tasknode import interface_digest

DIFFERENTIAL = Path(__file__).parent / "fixtures" / "task_interface_differential"


def rows_in():
    return source_file("in", path="in.csv", format="csv")


def node(pipeline, node_type="task"):
    (found,) = [n for n in pipeline.to_json()["nodes"] if n["type"] == node_type]
    return found


def bundle(pipeline):
    (sealed,) = pipeline.task_bundles
    return sealed


def files(sealed):
    with tarfile.open(fileobj=io.BytesIO(sealed.archive), mode="r:gz") as tar:
        return {m.name: tar.extractfile(m).read() for m in tar if m.isfile()}


def run(pipeline, **given):
    """Call the entry module of the only bundle, as the server does."""
    namespace = {}
    exec(files(bundle(pipeline))["brokoli_entry.py"].decode(), namespace)
    return namespace["brokoli_task"](**given)


def split(rows):
    return {"orders": rows[:1], "refunds": rows[1:]}


def test_outputs_are_the_ports_of_a_task_node():
    with Pipeline("p", pipeline_id="p") as p:
        parts = task(outputs=["orders", "refunds"])(split)(rows_in())
        parts["orders"] >> sink_file("a", path="a.csv", format="csv")
        _, refunds = parts
        refunds >> sink_file("b", path="b.csv", format="csv")
    assert list(node(p)["interface"]["outputs"]) == ["orders", "refunds"]
    edges = p.to_json()["edges"]
    assert [e.get("from_port") for e in edges] == [None, "orders", "refunds"]
    # One input keeps the name that every server with task nodes knows.
    assert "to_port" not in edges[0]
    assert list(node(p)["interface"]["inputs"]) == ["input"]


def test_a_type_for_each_output():
    with Pipeline("p", pipeline_id="p") as p:

        @task(
            outputs={
                "rows": list,
                "file": bytes,
                "count": int,
                "maybe": Optional[list],
                "raw": {"kind": "scalar", "type": {"kind": "json"}},
            }
        )
        def many(rows):
            return {}

        many(rows_in())
    unknown = {"kind": "dataset", "row": {"kind": "unknown"}}
    assert node(p)["interface"]["outputs"] == {
        "rows": {"value": unknown},
        "file": {"value": {"kind": "artifact"}},
        "count": {"value": {"kind": "scalar", "type": {"kind": "int64"}}},
        "maybe": {"value": unknown, "cardinality": "optional"},
        "raw": {"value": {"kind": "scalar", "type": {"kind": "json"}}},
    }


@pytest.mark.parametrize(
    "outputs, says",
    [
        ("orders", "must be a list of names"),
        ([], "one or more different names"),
        (["a", "a"], "one or more different names"),
        (["not a name"], "cannot be the name of an output"),
        ({"a": object}, "is not a type of an output"),
    ],
)
def test_outputs_that_mean_nothing_are_refused(outputs, says):
    with Pipeline("p", pipeline_id="p"):
        with pytest.raises(PipelineError, match=says):
            task(outputs=outputs)(split)(rows_in())


def test_an_output_that_the_task_does_not_have_is_refused():
    with Pipeline("p", pipeline_id="p"):
        parts = task(outputs=["orders", "refunds"])(split)(rows_in())
        with pytest.raises(Exception, match="orders"):
            parts["order"]
        with pytest.raises(PipelineError):
            parts >> sink_file("a", path="a.csv", format="csv")


def test_named_arguments_are_inputs():
    with Pipeline("p", pipeline_id="p") as p:

        @task
        def report(paid, returned, limit: int = 5):
            return [{"paid": len(paid), "returned": len(returned), "limit": limit}]

        orders = rows_in()
        refunds = source_file("more", path="more.csv", format="csv")
        report(orders, returned=refunds)
    assert sorted(node(p)["interface"]["inputs"]) == ["paid", "returned"]
    assert sorted(e["to_port"] for e in p.to_json()["edges"]) == ["paid", "returned"]
    assert run(p, paid=[1, 2], returned=[3], limit=7, other="x") == [
        {"paid": 2, "returned": 1, "limit": 7}
    ]
    assert run(p, paid=[], returned=[]) == [{"paid": 0, "returned": 0, "limit": 5}]


def test_inputs_go_to_the_arguments_in_their_order():
    def report(paid, returned: list[dict], limit: int = 5):
        return [paid, returned, limit]

    with Pipeline("p", pipeline_id="p") as p:
        task(report)(rows_in(), rows_in())
    assert [e["to_port"] for e in p.to_json()["edges"]] == ["paid", "returned"]
    assert run(p, paid=[1], returned=[2]) == [[1], [2], 5]


def test_a_task_gets_a_value_as_it_is():
    def count(rows):
        return {"count": len(rows), "file": b"", "rows": rows}

    def check(count: int, file, rows, limit: int = 5):
        return [[count, file, rows, limit]]

    with Pipeline("p", pipeline_id="p") as p:
        parts = task(outputs={"count": int, "file": bytes, "rows": list})(count)(rows_in())
        task(check)(parts["count"], parts["file"], parts["rows"])
        task(lambda_free)(parts["count"])
    _, checks, one = [n for n in p.to_json()["nodes"] if n["type"] == "task"]
    inputs = {name: port["value"] for name, port in checks["interface"]["inputs"].items()}
    assert inputs["count"] == {"kind": "scalar", "type": {"kind": "int64"}}
    assert inputs["file"] == {"kind": "artifact"} and inputs["rows"]["kind"] == "dataset"
    assert list(p.to_json()["parameters"]) == ["limit"]
    assert one["interface"]["inputs"]["input"]["value"]["kind"] == "scalar"

    _, second, third = [files(b)["brokoli_entry.py"].decode() for b in p.task_bundles]
    namespace = {}
    exec(second, namespace)
    where = {"uri": "local://x", "size_bytes": 3}
    given = {"count": [{"count": 3}], "file": [where], "rows": [{"a": 1}]}
    assert namespace["brokoli_task"](**given) == [[3, where, [{"a": 1}], 5]]
    # What was left out.
    assert namespace["brokoli_task"](count=[], file=[], rows=[]) == [[None, None, [], 5]]
    exec(third, namespace)
    assert namespace["brokoli_task"](input=[{"count": 0}]) == [0]


def lambda_free(number):
    return [number]


def test_a_task_that_asks_for_nothing_new_stays_a_code_node():
    def plain(rows):
        return rows

    def limited(rows, limit: int):
        return rows[:limit]

    with Pipeline("p", pipeline_id="p") as p:
        task(plain)(rows_in(), rows_in())
        task(limited)(rows_in(), rows_in())
    assert [n["type"] for n in p.to_json()["nodes"]].count("code") == 2

    with Pipeline("p", pipeline_id="p") as p:
        task(plain)(rows_in())
        task(plain)(rows=rows_in())
    assert [n["type"] for n in p.to_json()["nodes"]].count("code") == 2
    assert not p.task_bundles


def test_an_argument_without_a_value_is_refused():
    with Pipeline("p", pipeline_id="p"):

        def report(paid, returned):
            return paid

        with pytest.raises(PipelineError, match="returned"):
            task(node="task")(report)(rows_in())
        with pytest.raises((PipelineError, TypeError), match="other"):
            task(report)(rows_in(), other=rows_in())


def test_what_a_task_node_cannot_do_is_refused():
    with Pipeline("p", pipeline_id="p"):
        files_in = rows_in()
        with pytest.raises(PipelineError, match="Map"):
            task(node="task")(split).expand(rows=files_in)
        with pytest.raises(PipelineError, match="interface"):
            task(outputs=["a"], interface={"inputs": {}, "outputs": {}})(split)(files_in)
        with pytest.raises(PipelineError, match="node"):
            task(node="container")(split)(files_in)
        with pytest.raises(PipelineError, match="inside a group"):
            with group("g", map=Map(over=files_in, key="id")):
                task(outputs=["orders", "refunds"])(split)()
    with Pipeline("p", pipeline_id="p"):
        with pytest.raises(PipelineError, match="outputs"):
            task(outputs=["orders", "refunds"])(split)(map=Map(over=rows_in()))


def test_the_entry_returns_what_the_server_takes(capsys):
    def of(function, **options):
        with Pipeline("p", pipeline_id="p") as p:
            task(node="task", **options)(function)(rows_in())
        return p

    def in_place(rows):
        rows[0]["seen"] = True

    def result(rows):
        return TaskResult(data=rows, warnings=["look"], errors=["bad"])

    def optional(rows):
        return {"orders": None, "refunds": rows}

    assert run(of(in_place), input=[{"id": 1}]) == [{"id": 1, "seen": True}]
    assert run(of(result), input=[{"id": 1}]) == [{"id": 1}]
    assert capsys.readouterr().err == "WARNING: look\nERROR: bad\n"
    # An output that may be left out is left out; another one is sent as None,
    # and the server says that it is missing.
    maybe = of(optional, outputs={"orders": Optional[list], "refunds": list})
    assert run(maybe, input=[]) == {"refunds": []}
    assert run(of(optional, outputs=["orders", "refunds"]), input=[]) == {
        "orders": None,
        "refunds": [],
    }


def test_the_bundle_says_what_it_holds():
    with Pipeline("p", pipeline_id="p") as p:
        task("Split it", outputs=["orders", "refunds"])(split)(rows_in())
    sealed = bundle(p)
    inside = files(sealed)
    manifest = json.loads(inside["manifest.json"])
    assert node(p)["config"]["task_bundle"]["digest"] == sealed.digest
    assert sealed.upload_path == f"/api/task-bundles-v2/{sealed.digest}"
    assert manifest["interface_digest"] == interface_digest(node(p)["interface"])
    assert [f["path"] for f in manifest["files"]] == ["brokoli_entry.py"]
    assert manifest["files"][0]["size"] == len(inside["brokoli_entry.py"])
    with Pipeline("q", pipeline_id="q") as again:
        task("Split it", outputs=["orders", "refunds"])(split)(rows_in())
    assert bundle(again).digest == sealed.digest


def test_the_digest_of_an_interface_does_not_depend_on_the_order_of_fields():
    seen = set()
    for path in DIFFERENTIAL.glob("*.json"):
        interface = json.loads(path.read_text())["expected_node_interface"]
        turned = copy.deepcopy(interface)

        def turn(value):
            if isinstance(value, dict):
                if isinstance(value.get("fields"), list):
                    value["fields"].reverse()
                for inner in value.values():
                    turn(inner)
            elif isinstance(value, list):
                for inner in value:
                    turn(inner)

        turn(turned)
        assert interface_digest(turned) == interface_digest(interface), path.name
        seen.add(interface_digest(interface))
    assert len(seen) > 3


def test_the_entry_runs_without_the_sdk(monkeypatch):
    with Pipeline("p", pipeline_id="p") as p:
        task(node="task")(split)
        task(outputs=["orders", "refunds"])(split)(rows_in())
    for name in [name for name in sys.modules if name.split(".")[0] == "brokoli"]:
        monkeypatch.setitem(sys.modules, name, None)
    assert run(p, input=[1, 2]) == {"orders": [1], "refunds": [2]}


def test_what_the_server_gives_reaches_the_arguments():
    def ship(paid, /, returned=None, *, price: decimal.Decimal, day: datetime.date = None):
        return [{"paid": paid, "returned": returned, "price": price, "day": day}]

    def nothing(paid, returned):
        pass

    with Pipeline("p", pipeline_id="p") as p:
        task(ship)(rows_in(), returned=rows_in())
    ports = node(p)["interface"]["inputs"]
    assert ports["returned"]["cardinality"] == "optional" and "cardinality" not in ports["paid"]
    price = {"$bptd": "decimal", "value": "1.50"}  # as the server sends one
    assert run(p, paid=[1], price=price, day="2026-01-02") == [
        {
            "paid": [1],
            "returned": None,
            "price": decimal.Decimal("1.50"),
            "day": datetime.date(2026, 1, 2),
        }
    ]
    # With two inputs there is no one input that None could stand for.
    with Pipeline("p", pipeline_id="p") as p:
        task(nothing)(rows_in(), returned=rows_in())
    assert run(p, paid=[1], returned=[2]) is None


def test_the_inputs_of_a_task_are_all_tables_or_all_rows():
    def both(paid: "pa.Table", returned: "pa.Table"):  # noqa: F821
        return paid

    def one(paid: "pa.Table", returned):  # noqa: F821
        return paid

    with Pipeline("p", pipeline_id="p") as p:
        task(both)(rows_in(), returned=rows_in())
        with pytest.raises(
            PipelineError, match="takes paid as a pyarrow.Table and returned as rows"
        ):
            task(one)(rows_in(), returned=rows_in())
    assert node(p)["config"]["input_as"] == "table"

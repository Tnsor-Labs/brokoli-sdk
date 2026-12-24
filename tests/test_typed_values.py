"""Typed parameters, from the caller to the task and back."""

import datetime
import json
from decimal import Decimal
from typing import Optional, TypedDict

import pytest

from brokoli import Pipeline, source_db, task
from brokoli.exceptions import PipelineError
from brokoli.typed_values import _bk_typed, typed_value

UTC = datetime.timezone.utc
FIRST_DAY = datetime.date(2026, 1, 1)
STEP = 500


class Order(TypedDict):
    id: int


def run_script(node, rows, parameters=None):
    """Run a compiled task the way the server does: the script in a namespace
    with its input, and with parameters that came through JSON."""
    namespace = {
        "rows": rows,
        "columns": ["id"],
        "parameters": json.loads(json.dumps(parameters or {})),
    }
    exec(compile(node["config"]["script"], "<code-node>", "exec"), namespace)
    return namespace["output_data"]["rows"]


def compiled(pipeline):
    ir = pipeline.to_json()
    return next(n for n in ir["nodes"] if n["type"] == "code"), ir


@pytest.mark.parametrize(
    ("value", "declared", "wire"),
    [
        (7, "int64", 7),
        (2**53 - 1, "int64", 2**53 - 1),
        (2**53, "int64", {"$bptd": "int64", "value": "9007199254740992"}),
        (-(2**60), "int64", {"$bptd": "int64", "value": "-1152921504606846976"}),
        (Decimal("1.50"), "decimal", {"$bptd": "decimal", "value": "1.50"}),
        (Decimal("1E+3"), "decimal", {"$bptd": "decimal", "value": "1000"}),
        (b"\x00\xff", "bytes", {"$bptd": "bytes", "value": "AP8="}),
        (datetime.date(2026, 12, 24), "date", "2026-12-24"),
        (
            datetime.datetime(2026, 12, 24, 10, 0, 0, 5, UTC),
            "timestamp",
            {"$bptd": "timestamp", "value": "2026-12-24T10:00:00.000005Z"},
        ),
        (
            datetime.timedelta(days=2, microseconds=5),
            "duration",
            {"$bptd": "duration", "seconds": "172800", "nanos": 5000},
        ),
        (
            datetime.timedelta(seconds=-1, microseconds=-500000),
            "duration",
            {"$bptd": "duration", "seconds": "-1", "nanos": -500000000},
        ),
    ],
)
def test_a_value_survives_the_way_to_the_task(value, declared, wire):
    assert typed_value(value, "v") == wire
    arrived = _bk_typed(json.loads(json.dumps(wire)), {"kind": declared})
    assert arrived == value
    assert type(arrived) is type(value)


def test_values_inside_lists_and_maps():
    days = [datetime.date(2026, 1, 1), datetime.date(2026, 1, 2)]
    assert typed_value({"a": days}, "v") == {"a": ["2026-01-01", "2026-01-02"]}
    declared = {"kind": "map", "values": {"kind": "array", "items": {"kind": "date"}}}
    assert _bk_typed({"a": ["2026-01-01", "2026-01-02"]}, declared) == {"a": days}


def test_nanoseconds_from_the_server_are_cut_to_microseconds():
    wire = {"$bptd": "timestamp", "value": "2026-09-05T12:34:56.123456789Z"}
    assert _bk_typed(wire, {"kind": "timestamp"}).microsecond == 123456


def test_a_datetime_without_a_time_zone_is_refused():
    with pytest.raises(ValueError, match="at: .* has no time zone"):
        typed_value(datetime.datetime(2026, 1, 1), "at")


def test_a_decimal_that_is_no_number_is_refused():
    with pytest.raises(ValueError, match="price"):
        typed_value(Decimal("NaN"), "price")


def test_a_task_with_types_in_its_signature_runs():
    """``Order`` exists in this file and not on the server."""
    with Pipeline("p", pipeline_id="p") as p:
        rows = source_db("Rows", conn_id="c", query="SELECT id FROM t")

        @task
        def later(rows: list[Order], since: datetime.date, by: Optional[int] = None) -> list[Order]:
            return [{"id": r["id"], "since": since.year} for r in rows]

        later(rows)

    node, ir = compiled(p)
    assert ir["parameters"]["since"] == {"type": {"kind": "date"}, "required": True}
    assert run_script(node, [{"id": 1}], {"since": "2026-05-01"}) == [{"id": 1, "since": 2026}]


def test_a_default_may_use_names_of_the_module():
    with Pipeline("p", pipeline_id="p") as p:
        rows = source_db("Rows", conn_id="c", query="SELECT id FROM t")

        @task
        def later(
            rows, since: datetime.date = FIRST_DAY, step=STEP, at=datetime.date(2026, 2, 3)
        ):
            return [{"since": since.isoformat(), "step": step, "at": at.isoformat()}]

        with pytest.raises(PipelineError, match="FIRST_DAY"):
            later(rows)

        @task
        def sooner(rows, step=STEP, at: datetime.date = datetime.date(2026, 2, 3)):
            return [{"step": step, "at": at.isoformat()}]

        sooner(rows)

    node, ir = compiled(p)
    assert ir["parameters"]["at"]["default"] == "2026-02-03"
    assert run_script(node, [{"id": 1}]) == [{"step": 500, "at": "2026-02-03"}]


def test_a_default_from_an_enclosing_function_is_refused():
    def build():
        limit = 5
        with Pipeline("p", pipeline_id="p") as p:
            rows = source_db("Rows", conn_id="c", query="SELECT id FROM t")

            @task
            def first(rows, n=limit):
                return rows

            first(rows)
        return p

    with pytest.raises(PipelineError, match="limit"):
        build()


def test_a_task_without_types_keeps_its_script():
    with Pipeline("p", pipeline_id="p") as p:
        rows = source_db("Rows", conn_id="c", query="SELECT id FROM t")

        @task
        def same(rows, limit=3):
            return rows

        same(rows)

    script = compiled(p)[0]["config"]["script"]
    assert script.startswith("def same(")
    assert "_bk_typed" not in script

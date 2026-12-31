"""An interface written by hand has to fit the type hints (ADR-032 section 8 rule 3)."""

from __future__ import annotations

import datetime
import re
import warnings
from typing import Literal, Optional, TypedDict

import pytest

from brokoli import Pipeline, source_file, task
from brokoli.exceptions import PipelineError


class Row(TypedDict):
    id: int


class Wide(TypedDict):
    id: int
    amount: float
    day: datetime.date
    kind: Literal["a", "b"]
    tags: list[str]
    seen: dict[str, int]
    note: Optional[str]


class Loose(TypedDict, total=False):
    id: int


def record(closed=None, **fields):
    out = {
        "kind": "record",
        "fields": [
            {"name": n, "type": {"kind": t} if isinstance(t, str) else t, "required": True}
            for n, t in fields.items()
        ],
    }
    return out if closed is None else {**out, "additional_fields": not closed}


def rows(row=None):
    return {"value": {"kind": "dataset", **({"row": row} if row else {})}}


def interface(inputs=None, outputs=None):
    return {
        "contract": "brokoli.task-interface/v1",
        "inputs": {"input": rows()} if inputs is None else inputs,
        "outputs": {"result": rows()} if outputs is None else outputs,
    }


def build(func, declared, node):
    with Pipeline("p", pipeline_id="p") as pipeline:
        source = source_file("s", path="x.csv", format="csv")
        task(interface=declared, node=node)(func)(source)
    (made,) = (n for n in pipeline.to_json()["nodes"] if n["type"] in ("code", "task"))
    return made


both = pytest.mark.parametrize("node", ["code", "task"])


def returns(hint):
    def f(data):
        return data

    f.__annotations__["return"] = hint
    return f


def takes(hint):
    def f(data):
        return data

    f.__annotations__["data"] = hint
    return f


@both
@pytest.mark.parametrize(
    "row",
    [
        record(id="int64"),
        record(id="float64"),
        record(id="json"),
        record(id="unknown"),
        {"kind": "unknown"},
        None,
        record(id="int64", closed=True),
    ],
)
def test_what_the_hint_allows(node, row):
    declared = interface(outputs={"result": rows(row)})
    assert build(returns(list[Row]), declared, node)["interface"] == declared


@both
@pytest.mark.parametrize(
    "hint, row, problem",
    [
        (list[Row], record(id="string"), "'id' is string in interface, and int64 in the hint"),
        (list[Row], record(id="int64", total="float64"), "a row has to have 'total'"),
        (list[Row], record(closed=True), "a row has 'id' in the hint, and interface allows no"),
        (list[Wide], record(tags={"kind": "array", "items": {"kind": "int64"}}), "an item of 'tags' is int64"),
        (list[Wide], record(seen={"kind": "map", "keys": "string", "values": {"kind": "string"}}), "a value of 'seen' is string"),
        (list[Wide], record(day="int64"), "'day' is int64 in interface, and date in the hint"),
        (list[Wide], record(note="int64"), "'note' is int64 in interface, and string in the hint"),
    ],
)  # fmt: skip
def test_what_the_hint_contradicts(node, hint, row, problem):
    with pytest.raises(PipelineError, match=re.escape(problem)) as error:
        build(returns(hint), interface(outputs={"result": rows(row)}), node)
    assert "about the output 'result'" in str(error.value)


@both
def test_a_narrower_type_is_no_contradiction(node):
    row = record(
        day="timestamp", kind="string", amount="int64", note={"kind": "enum", "values": ["x"]}
    )
    build(returns(list[Wide]), interface(outputs={"result": rows(row)}), node)


@both
def test_an_input(node):
    # A function may ignore a field that it gets.
    build(
        takes(list[Row]), interface(inputs={"input": rows(record(id="int64", more="string"))}), node
    )
    build(takes(list[Loose]), interface(inputs={"input": rows(record(closed=True))}), node)
    with pytest.raises(PipelineError, match="about the input 'input': 'id' is string"):
        build(takes(list[Row]), interface(inputs={"input": rows(record(id="string"))}), node)


@both
def test_rows_are_no_single_value(node):
    one = interface(outputs={"result": {"value": {"kind": "scalar", "type": {"kind": "int64"}}}})
    with pytest.raises(PipelineError, match="interface says scalar, and the hint says rows"):
        build(returns(list[Row]), one, node)


def test_one_value():
    one = interface(outputs={"result": {"value": {"kind": "scalar", "type": {"kind": "int64"}}}})
    build(returns(int), one, "task")
    with pytest.raises(
        PipelineError, match="the value is int64 in interface, and string in the hint"
    ):
        build(returns(str), one, "task")


@both
def test_a_hint_without_a_portable_type_is_warned_about_once(node):
    class Odd(TypedDict):
        value: complex

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        build(returns(list[Odd]), interface(), node)
    assert len([w for w in caught if "could not infer" in str(w.message)]) == 1


@both
def test_what_is_left_out_comes_from_the_function(node):
    row = record(id="float64", closed=True)
    made = build(takes(list[Row]), {"outputs": {"result": rows(row)}}, node)["interface"]
    assert made["contract"] == "brokoli.task-interface/v1"
    assert made["inputs"]["input"]["value"]["row"]["fields"][0]["name"] == "id"
    assert made["outputs"] == {"result": rows(row)}

    made = build(returns(None), {"inputs": {"input": rows(row)}}, node)["interface"]
    assert made["inputs"] == {"input": rows(row)}
    assert made["outputs"] == {"result": rows({"kind": "unknown"})}


def test_the_input_that_is_left_out_has_the_name_of_the_argument():
    def join(left, right):
        return left

    with Pipeline("p", pipeline_id="p") as pipeline:
        a, b = (source_file(n, path=f"{n}.csv", format="csv") for n in "ab")
        task(interface={"outputs": {"result": rows()}}, node="task")(join)(a, b)
    (made,) = (n for n in pipeline.to_json()["nodes"] if n["type"] == "task")
    assert list(made["interface"]["inputs"]) == ["left", "right"]


def test_an_interface_that_is_none():
    with pytest.raises(PipelineError, match="interface must be a dict, got 'rows'"):
        build(takes(None), "rows", "code")


def test_the_input_has_another_name():
    named = interface(inputs={"orders": rows()})
    build(takes(None), named, "code")  # one input, whatever its name is
    with pytest.raises(PipelineError, match="interface has no input 'data'. It has 'orders'"):
        build(takes(None), named, "task")


def test_the_input_has_the_name_of_the_argument():
    build(takes(None), interface(inputs={"data": rows()}), "task")


def test_several_outputs_are_not_what_the_return_hint_is_about():
    several = interface(outputs={"a": rows(record(id="string")), "b": rows()})
    build(returns(list[Row]), several, "task")

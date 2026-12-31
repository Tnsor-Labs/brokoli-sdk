"""A ``@task`` on a code node gets its rows as the first argument. A function
that has no place for them is called without, as TypeScript and task nodes do."""

import warnings
from datetime import date
from typing import Any, Literal, Optional, TypedDict

import pytest

from brokoli import Map, Pipeline, task
from brokoli.interface_inference import has_rows_argument, infer_task_interface
from brokoli.taskbundle import package_task_project


class Order(TypedDict):
    id: int


def nothing():
    return [{"got": "nothing"}]


def day_only(day: str = "default"):
    return [{"got": day}]


def by_name(*, day: str = "default"):
    return [{"got": day}]


def rows_and_day(rows, day: str = "default"):
    return [{"got": [rows, day]}]


def everything(*rows):
    return [{"got": list(rows)}]


def a_date(day: date = date(2026, 1, 1)):
    return [{"got": day}]


def _built(func, call=lambda step, first: step()):
    with Pipeline("p", pipeline_id="p") as p:

        @task
        def first(rows):
            return rows

        call(task(func), first)
    document = p.to_json()
    return document["nodes"][-1], document.get("parameters", {})


def _run(node, rows=(), parameters=None):
    scope = {"rows": list(rows), "columns": ["a"], "parameters": parameters or {}}
    exec(node["config"]["script"], scope)
    return scope["output_data"]["rows"][0]["got"]


@pytest.mark.parametrize(
    "func, supplied, unsupplied",
    [
        (nothing, "nothing", "nothing"),
        (day_only, "monday", "default"),
        (by_name, "monday", "default"),
        (rows_and_day, [[], "monday"], [[], "default"]),
        (everything, [[]], [[]]),
    ],
)
def test_a_task_that_is_given_nothing(func, supplied, unsupplied):
    node, parameters = _built(func)
    assert _run(node, parameters={"day": "monday"}) == supplied
    assert _run(node) == unsupplied
    assert set(parameters) == ({"day"} if func not in (nothing, everything) else set())


@pytest.mark.parametrize("call", ["step", "map", "expand"])
def test_a_task_that_is_given_something(call):
    calls = {
        "step": lambda step, first: step(first()),
        "map": lambda step, first: step(map=Map(over={"item": first()})),
        "expand": lambda step, first: step.expand(item=first()),
    }
    # What stands first gets it, whatever its annotation says.
    assert _run(_built(day_only, calls[call])[0], rows=[{"a": 1}]) == [{"a": 1}]
    # With no place for it, the step only runs after the other.
    assert _run(_built(nothing, calls[call])[0], rows=[{"a": 1}]) == "nothing"


def test_which_arguments_are_rows():
    def shapes():
        def bare(a): ...
        def rows(a: list): ...
        def dicts(a: list[dict]): ...
        def typed(a: list[Order]): ...
        def record(a: Order): ...
        def mapping(a: dict[str, int]): ...
        def unmapped(a: complex): ...
        def not_by_name(a: str, /): ...

        return [bare, rows, dicts, typed, record, mapping, unmapped, not_by_name]

    def values():
        def text(a: str): ...
        def number(a: Optional[float] = None): ...
        def choice(a: Literal["x", "y"] = "x"): ...
        def options(**a): ...

        return [text, number, choice, options]

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert [f.__name__ for f in shapes() if not has_rows_argument(f, given=False)] == []
        assert [f.__name__ for f in values() if has_rows_argument(f, given=False)] == []


def test_rows_of_any_shape_give_no_warning():
    def report(paid, returned: list[dict], notes: list[Any]): ...

    def odd(paid, returned: list[complex]): ...

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert infer_task_interface(report).parameters == {}
    with pytest.warns(UserWarning, match="complex"):
        infer_task_interface(odd)


def test_a_first_argument_that_is_a_parameter_gets_its_type():
    node, _ = _built(a_date)
    assert _run(node, parameters={"day": "2026-02-03"}) == date(2026, 2, 3)
    assert infer_task_interface(rows_typed, ()).node_interface is None


def rows_typed(rows: list[Order]): ...


def test_an_interface_written_by_hand_does_not_name_an_argument_that_gets_no_rows():
    interface = {
        "inputs": {"input": {"value": {"kind": "dataset", "row": {"kind": "unknown"}}}},
        "outputs": {"result": {"value": {"kind": "dataset", "row": {"kind": "unknown"}}}},
    }
    with Pipeline("p", pipeline_id="p") as p:
        task(interface=interface)(nothing)()
        task(interface=interface)(day_only)()
    inputs = [node["interface"]["inputs"] for node in p.to_json()["nodes"]]
    assert inputs == [interface["inputs"]] * 2


def test_a_bundle_is_called_the_same_way(tmp_path, monkeypatch):
    (tmp_path / ".git").mkdir()
    (tmp_path / "rowless.py").write_text(
        "from datetime import date\n\n\ndef none():\n    return []\n\n\n"
        "def dated(day: date):\n    return [{'day': day}]\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    import rowless

    called = {
        rows: _entry(package_task_project(rowless.none, "None", rows=rows))
        for rows in (True, False)
    }
    assert "none(\n    rows, **" in called[True]
    assert "none(\n    **" in called[False]

    assert "_bk_typed" in _entry(package_task_project(rowless.dated, "Dated", rows=False))
    assert "_bk_typed" not in _entry(package_task_project(rowless.dated, "Dated"))

    with Pipeline("p", pipeline_id="p") as p:
        task(rowless.none, package="bundle")()
    assert _entry(p.task_bundles[0]) == called[False]


def _entry(bundle):
    import io
    import tarfile

    with tarfile.open(fileobj=io.BytesIO(bundle.archive)) as archive:
        return archive.extractfile(bundle.entry).read().decode()

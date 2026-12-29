"""Tasks that take or return an Arrow table.

pyarrow is not needed to deploy one, so these tests use stand-ins with its
names: what counts is what the SDK compiles, and what the deployed script does
with a value that has the Arrow interface.
"""

from __future__ import annotations

import types
import warnings

import pytest

from brokoli import Map, Pipeline, source_db, task
from brokoli.compatibility import required_execution_features
from brokoli.exceptions import PipelineError
from brokoli.pipeline import TASK_WRAPPER_TEMPLATE


class Table:
    """Stands in for pyarrow.Table."""

    column_names = ["a"]

    def __arrow_c_stream__(self, requested_schema=None):
        raise AssertionError("nothing here reads the table")

    def to_pylist(self):
        return [{"a": 1}]


Table.__module__ = "pyarrow.lib"
pa = types.ModuleType("pyarrow")
pa.Table = Table
arrow = pa


class NotArrow:
    class Table:
        pass


class PolarsFrame:
    columns = ["a"]

    def __arrow_c_stream__(self, requested_schema=None):
        raise AssertionError("nothing here reads the table")

    def to_dict(self, *, as_series=True):
        raise AssertionError("this is not the to_dict of pandas")

    def to_dicts(self):
        return [{"a": 1}]


class PandasFrame:
    columns = ["a"]

    def __arrow_c_stream__(self, requested_schema=None):
        raise AssertionError("nothing here reads the table")

    def to_dict(self, orient):
        assert orient == "records"
        return [{"a": 1}]


PandasFrame.__module__ = "pandas.core.frame"


def on_pa(rows: pa.Table):
    return rows


def on_alias(rows: arrow.Table, limit: int = 3) -> arrow.Table:
    return rows


def on_name(rows: Table):
    return rows


def on_type_checking(rows: pyarrow.Table):  # noqa: F821
    return rows


def on_missing(rows: pyarrow.Table, limit: int = 3) -> pyarrow.Table:  # noqa: F821
    return rows


def on_quoted(rows: "pa.Table"):
    return rows


def on_rows(rows: list):
    return rows


def on_other(rows: NotArrow.Table):
    return rows


def on_second(rows, other: pa.Table = None):
    return rows


def on_nothing():
    return []


def code_node(func, **options):
    with Pipeline("p") as p:
        source = source_db("In", conn_id="db", query="SELECT 1")
        map_over = options.pop("map", None)
        task(func, **options)(source, **({"map": Map(over=source)} if map_over else {}))
    payload = p.to_json()
    return next(n for n in payload["nodes"] if n["type"] == "code"), payload


@pytest.mark.filterwarnings("ignore:brokoli")
class TestWhichTasksTakeATable:
    @pytest.mark.parametrize("func", [on_pa, on_alias, on_name, on_type_checking, on_quoted])
    def test_the_annotation_asks_for_it(self, func):
        node, payload = code_node(func)
        assert node["config"]["input_as"] == "table"
        assert "task-tables-v1" in required_execution_features(payload)

    @pytest.mark.parametrize("func", [on_rows, on_other, on_second])
    def test_nothing_else_does(self, func):
        node, payload = code_node(func)
        assert "input_as" not in node["config"]
        assert "task-tables-v1" not in required_execution_features(payload)

    def test_without_a_parameter(self):
        from brokoli.interface_inference import takes_table

        assert not takes_table(on_nothing)

    def test_an_evaluated_annotation(self):
        def evaluated(rows):
            return rows

        from brokoli.interface_inference import takes_table

        evaluated.__annotations__["rows"] = Table
        assert takes_table(evaluated)

    def test_a_parameter_next_to_it_is_still_one_of_the_pipeline(self):
        _, payload = code_node(on_alias)
        assert list(payload["parameters"]) == ["limit"]

    def test_and_where_only_a_type_checker_imports_pyarrow(self):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            node, payload = code_node(on_missing)
        assert node["config"]["input_as"] == "table"
        assert list(payload["parameters"]) == ["limit"]

    def test_a_mapped_task(self):
        node, _ = code_node(on_pa, map=True)
        assert node["config"]["input_as"] == "table"
        assert "map" in node["config"]

    def test_a_bundle_cannot(self):
        with pytest.raises(PipelineError, match="only the standard library"):
            code_node(on_pa, package="bundle")


def run_script(returned, rows, server_has_tables):
    """Run the deployed script of a task that returns *returned*."""
    script = TASK_WRAPPER_TEMPLATE.format(
        func_source="def run(rows):\n    return _returned()", func_name="run", typed_arguments=""
    )
    scope = {"rows": rows, "columns": ["a"], "_returned": lambda: returned}
    if server_has_tables:
        scope["_output_table"] = "/somewhere/out.arrow"
    exec(script, scope)
    return scope["output_data"]


AS_ROWS = {"columns": ["a"], "rows": [{"a": 1}]}


class TestWhatIsReturned:
    @pytest.mark.parametrize("value", [Table(), PolarsFrame()])
    @pytest.mark.parametrize("rows", [[{"a": 0}], Table()])
    def test_a_table_is_kept_where_the_server_can(self, value, rows):
        assert run_script(value, rows, True) is value

    @pytest.mark.parametrize("value", [Table(), PolarsFrame(), PandasFrame()])
    def test_and_is_rows_on_an_older_server(self, value):
        assert run_script(value, [{"a": 0}], False) == AS_ROWS

    def test_a_table_in_a_dict(self):
        value = {"rows": Table()}
        assert run_script(value, [], True) is value

    def test_a_pandas_frame_goes_back_as_what_came(self):
        frame = PandasFrame()
        assert run_script(frame, [{"a": 0}], True) == AS_ROWS
        assert run_script(frame, Table(), True) is frame

    def test_nothing_passes_the_table_on(self):
        table = Table()
        assert run_script(None, table, True)["rows"] is table

    def test_rows_that_came_of_a_table(self):
        assert run_script([{"a": 1}], Table(), True) == AS_ROWS
        assert run_script([], Table(), True) == {"columns": ["a"], "rows": []}

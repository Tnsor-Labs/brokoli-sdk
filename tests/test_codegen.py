"""Tests for code generation and TaskResult."""

import pytest

from brokoli import Pipeline, task, condition, source_db
from brokoli.exceptions import PipelineError
from brokoli.result import TaskResult


class TestCodeGeneration:
    def test_task_generates_wrapper(self):
        with Pipeline("test") as p:
            src = source_db("S", query="SELECT 1", conn_id="pg")

            @task("Process")
            def process(df):
                return df

            process(src)

        nodes = p.to_json()["nodes"]
        code_node = next(n for n in nodes if n["type"] == "code")
        script = code_node["config"]["script"]
        assert "def process" in script
        # The call passes rows positionally and forwards any ADR-032
        # declared parameters the run supplied as keywords (#487).
        assert "_task_result = process(" in script
        assert "rows, **{_k: _bk_supplied[_k] for _k in _bk_names if _k in _bk_supplied}" in script

    def test_task_wrapper_forwards_declared_parameters(self):
        # A task with an annotated keyword must receive the resolved
        # value, not silently run with its default (#487). The generated
        # script is executed here against a stand-in `parameters` binding,
        # because asserting on the text alone is what let the original
        # bug ship.
        with Pipeline("test") as p:
            src = source_db("S", query="SELECT 1", conn_id="pg")

            @task("Score")
            def score(rows, threshold: float = 0.5):
                return [{"t": threshold}]

            score(src)

        script = next(
            n for n in p.to_json()["nodes"] if n["type"] == "code"
        )["config"]["script"]
        ns = {"rows": [], "columns": [], "parameters": {"threshold": 0.9}}
        exec(script, ns)
        assert ns["output_data"]["rows"] == [{"t": 0.9}]

    def test_task_wrapper_falls_back_to_defaults_without_the_binding(self):
        # A server that never sets `parameters` must not break the script.
        with Pipeline("test") as p:
            src = source_db("S", query="SELECT 1", conn_id="pg")

            @task("Score")
            def score(rows, threshold: float = 0.5):
                return [{"t": threshold}]

            score(src)

        script = next(
            n for n in p.to_json()["nodes"] if n["type"] == "code"
        )["config"]["script"]
        ns = {"rows": [], "columns": []}
        exec(script, ns)
        assert ns["output_data"]["rows"] == [{"t": 0.5}]

    def test_condition_rejects_unsupported_wrapper(self):
        with Pipeline("test") as p:
            src = source_db("S", query="SELECT 1", conn_id="pg")

            @condition("Check")
            def is_ok(df) -> bool:
                return len(df) > 0

            with pytest.raises(PipelineError, match="runtime input contract"):
                is_ok(src)

        assert len(p._nodes) == 1

    def test_task_handles_none_return(self):
        """Template should handle None return from task."""
        with Pipeline("test") as p:
            src = source_db("S", query="SELECT 1", conn_id="pg")

            @task("Noop")
            def noop(df):
                return None

            noop(src)

        nodes = p.to_json()["nodes"]
        code_node = next(n for n in nodes if n["type"] == "code")
        assert "_task_result is None" in code_node["config"]["script"]

    def test_task_handles_task_result(self):
        """Template should handle TaskResult objects."""
        with Pipeline("test") as p:
            src = source_db("S", query="SELECT 1", conn_id="pg")

            @task("WithResult")
            def with_result(rows):
                return rows

            with_result(src)

        nodes = p.to_json()["nodes"]
        code_node = next(n for n in nodes if n["type"] == "code")
        script = code_node["config"]["script"]
        assert "to_rows" in script
        assert "#WARNING" in script
        assert "#ERROR" in script


class TestTaskReturnValue:
    """brokoli-sdk#122: a task return value the wrapper cannot turn into rows
    must fail the node naming the type, not silently emit the node's input. A
    {columns, rows} dict is accepted as the code node's own output shape, and
    None keeps meaning passthrough."""

    @staticmethod
    def _run(fn, rows=None, columns=None):
        with Pipeline("t", pipeline_id="t") as p:
            src = source_db("S", query="SELECT 1", conn_id="pg")
            task("T")(fn)(src)
        script = next(n for n in p.to_json()["nodes"] if n["type"] == "code")["config"]["script"]
        ns = {"rows": rows if rows is not None else [{"id": 1}], "columns": columns or ["id"]}
        exec(script, ns)
        return ns["output_data"]

    def test_columns_rows_dict_is_the_node_output(self):
        def build(rows):
            return {"columns": ["id", "greeting"], "rows": [{"id": 1, "greeting": "hi"}]}

        out = self._run(build)
        assert out == {"columns": ["id", "greeting"], "rows": [{"id": 1, "greeting": "hi"}]}

    def test_rows_dict_without_columns_infers_them(self):
        def build(rows):
            return {"rows": [{"a": 1, "b": 2}]}

        out = self._run(build)
        assert out["rows"] == [{"a": 1, "b": 2}]
        assert sorted(out["columns"]) == ["a", "b"]

    def test_list_of_dicts_becomes_rows(self):
        def build(rows):
            return [{"a": 1}, {"a": 2}]

        assert self._run(build) == {"columns": ["a"], "rows": [{"a": 1}, {"a": 2}]}

    def test_none_passes_the_input_through(self):
        def noop(rows):
            return None

        assert self._run(noop, rows=[{"id": 9}], columns=["id"]) == {
            "columns": ["id"],
            "rows": [{"id": 9}],
        }

    class _View:
        """Large inputs reach a task as a view of a file, not as a list."""

        def __init__(self, *rows):
            self._rows = rows

        def __iter__(self):
            return (dict(r) for r in self._rows)

        def __len__(self):
            raise AssertionError("counting the rows loads all of them")

        __getitem__ = __len__

    def test_returning_a_streamed_input(self):
        def same(rows):
            return rows

        def same_in_a_dict(rows):
            return {"rows": rows}

        for fn in (same, same_in_a_dict):
            rows = self._View({"id": 1, "new": 2}, {"id": 2, "new": 3})
            out = self._run(fn, rows=rows, columns=["id"])
            assert out["rows"] is rows
            assert out["columns"] == ["id", "new"]

    def test_returning_an_empty_streamed_input(self):
        def same(rows):
            return rows

        rows = self._View()
        assert self._run(same, rows=rows, columns=["id"]) == {"columns": ["id"], "rows": rows}

    def test_an_unknown_type_fails_on_a_streamed_input_too(self):
        def lazily(rows):
            return (r for r in rows)

        with pytest.raises(TypeError, match="task returned generator, which is not rows"):
            self._run(lazily, rows=self._View())

    def test_empty_list_is_empty_output(self):
        def build(rows):
            return []

        assert self._run(build) == {"columns": ["id"], "rows": []}

    def test_plain_dict_fails_naming_the_type(self):
        def build(rows):
            return {"id": 1, "greeting": "hi"}

        with pytest.raises(TypeError, match="task returned dict, which is not rows"):
            self._run(build)

    def test_scalar_fails_naming_the_type(self):
        def build(rows):
            return 5

        with pytest.raises(TypeError, match="task returned int, which is not rows"):
            self._run(build)

    def test_list_of_non_dicts_fails(self):
        def build(rows):
            return [1, 2, 3]

        with pytest.raises(TypeError, match="not all row dicts"):
            self._run(build)

    def test_dict_with_non_list_rows_fails(self):
        def build(rows):
            return {"columns": [], "rows": 5}

        with pytest.raises(TypeError, match="'rows' is int"):
            self._run(build)


class TestTaskLifecycleHooks:
    """brokoli-sdk#126: @task(on_success=...) and a callable on_failure have no
    server-side mechanism, so they were accepted and silently discarded. They
    are now refused at decoration time, pointing at the pipeline lifecycle
    hooks that do fire. on_failure="skip" still reaches the node config."""

    def test_on_success_is_refused(self):
        def after(ctx):
            return None

        with Pipeline("t", pipeline_id="t"):
            with pytest.raises(PipelineError, match="on_success.*not honoured"):

                @task("A", on_success=after)
                def a(rows):
                    return rows

    def test_callable_on_failure_is_refused(self):
        def after(ctx):
            return None

        with Pipeline("t", pipeline_id="t"):
            with pytest.raises(PipelineError, match="on_failure.*not honoured"):

                @task("B", on_failure=after)
                def b(rows):
                    return rows

    def test_on_failure_skip_still_reaches_config(self):
        with Pipeline("t", pipeline_id="t") as p:
            src = source_db("S", query="SELECT 1", conn_id="pg")

            @task("C", on_failure="skip")
            def c(rows):
                return rows

            c(src)

        cfg = next(n for n in p.to_json()["nodes"] if n["name"] == "C")["config"]
        assert cfg["on_failure"] == "skip"

    def test_plain_task_has_no_lifecycle_config(self):
        with Pipeline("t", pipeline_id="t") as p:
            src = source_db("S", query="SELECT 1", conn_id="pg")

            @task("D")
            def d(rows):
                return rows

            d(src)

        cfg = next(n for n in p.to_json()["nodes"] if n["name"] == "D")["config"]
        assert "on_failure" not in cfg


class TestTaskResult:
    def test_basic(self):
        r = TaskResult(data=[{"a": 1}, {"a": 2}])
        assert r.row_count == 2
        assert not r.has_warnings
        assert not r.has_errors

    def test_with_warnings(self):
        r = TaskResult(data=[], warnings=["bad row"])
        assert r.has_warnings
        assert r.warnings == ["bad row"]

    def test_with_errors(self):
        r = TaskResult(data=[], errors=["fatal"])
        assert r.has_errors

    def test_to_rows(self):
        r = TaskResult(data=[{"x": 1}])
        rows = r.to_rows()
        assert rows == [{"x": 1}]

    def test_empty(self):
        r = TaskResult()
        assert r.row_count == 0
        assert r.to_rows() == []

    def test_metadata(self):
        r = TaskResult(data=[], metadata={"duration_ms": 100})
        assert r.metadata["duration_ms"] == 100


class TestSchemaHints:
    def test_source_db_has_hint(self):
        with Pipeline("test") as p:
            source_db("DB", query="SELECT 1", conn_id="pg")

        nodes = p.to_json()["nodes"]
        db_node = next(n for n in nodes if n["type"] == "source_db")
        assert db_node["config"].get("_schema_hint") == "query_result"

    def test_source_api_has_hint(self):
        with Pipeline("test") as p:
            from brokoli import source_api

            source_api("API", url="https://example.com")

        nodes = p.to_json()["nodes"]
        api_node = next(n for n in nodes if n["type"] == "source_api")
        assert api_node["config"].get("_schema_hint") == "api_response"

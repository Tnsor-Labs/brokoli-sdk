"""source_file's pick and after_read, and map=Map(...) on sinks: what they
compile to, what is refused, and the server they need."""

import json
import urllib.request

import pytest

from brokoli import Map, Pipeline, code, group, sink_api, sink_db, sink_file, source_db, source_file
from brokoli.compatibility import (
    ServerCapabilities,
    node_type_problems,
    preflight_server_compatibility,
)
from brokoli.exceptions import CompatibilityError, PipelineError
from brokoli.validation import validate_pipeline
from file_and_sink_cases import ACCEPTED, REFUSED, pipeline


def _config(p, ref):
    return next(n for n in p.to_json()["nodes"] if n["id"] == ref.node_id)["config"]


class TestCompile:
    def test_source_file_options(self):
        with Pipeline("f", pipeline_id="f") as p:
            plain = source_file("Plain", path="a.csv")
            newest = source_file(
                "Newest", path="in/a_*.csv", pick="newest", after_read={"move_to": "archive/"}
            )
        assert _config(p, plain) == {"path": "a.csv", "format": "csv"}
        assert _config(p, newest) == {
            "path": "in/a_*.csv",
            "format": "csv",
            "pick": "newest",
            "after_read": {"move_to": "archive/"},
        }

    @pytest.mark.parametrize(
        "sink, options",
        [
            (sink_file, {"path": "${item.region}.csv"}),
            (sink_api, {"url": "https://a.example/${item.region}"}),
            (sink_db, {"table": "t", "conn_id": "db", "mode": "upsert", "key_columns": ["id"]}),
        ],
    )
    def test_a_mapped_sink_with_one_edge(self, sink, options):
        with Pipeline("s", pipeline_id="s") as p:
            rows = source_db("Rows", query="SELECT 1", conn_id="db")
            one = sink("One", input=rows, map=Map(over=rows, group_by="region"), **options)
            two = sink("Two", map=Map(over=rows, group_by=("region", "day")), **options)
        assert _config(p, one)["map"] == {"over": rows.node_id, "group_by": "region"}
        assert _config(p, two)["map"] == {"over": rows.node_id, "group_by": ["region", "day"]}
        assert [e["to"] for e in p.to_json()["edges"]] == [one.node_id, two.node_id]


class TestRefusedWhenWritten:
    @pytest.mark.parametrize("group_by", ["", [], ["a", "a"], ["a", 1], {"a": 1}, 3])
    def test_group_by(self, group_by):
        with Pipeline("s"):
            rows = source_db("Rows", query="SELECT 1", conn_id="db")
            with pytest.raises(PipelineError, match="group_by"):
                Map(over=rows, group_by=group_by)

    def test_group_by_with_key(self):
        with Pipeline("s"):
            rows = source_db("Rows", query="SELECT 1", conn_id="db")
            with pytest.raises(PipelineError, match="not both"):
                Map(over=rows, group_by="a", key="a")

    def test_group_by_on_a_node_that_is_not_a_sink(self):
        with Pipeline("s") as p:
            rows = source_db("Rows", query="SELECT 1", conn_id="db")
            with pytest.raises(PipelineError, match="for sinks"):
                code("C", input=rows, script="pass", map=Map(over=rows, group_by="a"))
        assert len(p.to_json()["nodes"]) == 1

    def test_a_sink_over_another_node_than_its_input(self):
        with Pipeline("s"):
            a = source_db("A", query="SELECT 1", conn_id="db")
            b = source_db("B", query="SELECT 1", conn_id="db")
            with pytest.raises(PipelineError, match="same node as its input"):
                sink_file("W", input=a, path="${item.x}", map=Map(over=b))
            with pytest.raises(PipelineError, match="one upstream node"):
                sink_file("W", path="${item.x}", map=Map(over={"a": a, "b": b}))

    def test_after_read_inside_a_group(self):
        with Pipeline("s"):
            rows = source_db("Rows", query="SELECT 1", conn_id="db")
            with group("Each", map=Map(over=rows)):
                source_file("Fine", path="a.csv")
                with pytest.raises(PipelineError, match="inside a group"):
                    source_file("Read", path="a.csv", after_read={"move_to": "b/"})


class TestValidation:
    @pytest.mark.parametrize("name", REFUSED)
    def test_refused(self, name):
        assert not validate_pipeline(pipeline(name, REFUSED[name])).valid

    @pytest.mark.parametrize("name", ACCEPTED)
    def test_accepted(self, name):
        result = validate_pipeline(pipeline(name, ACCEPTED[name]))
        assert result.valid, [str(e) for e in result.errors]


class TestDeployGate:
    SERVER = {
        "supported_ir_versions": ["2.0", "2.1", "2.2", "2.3"],
        "supported_execution_features": ["node-map", "mapped-groups"],
        "map_node_types": ["code", "source_db", "sink_file"],
        "pipeline_upsert": True,
    }

    def _preflight(self, monkeypatch, p, **changes):
        payload = json.dumps({**self.SERVER, **changes}).encode()

        class _Response:
            def read(self):
                return payload

        monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout=0: _Response())
        preflight_server_compatibility([p], "http://x")

    @pytest.mark.parametrize("name", ["pick", "after_read"])
    def test_a_server_that_would_ignore_the_option(self, monkeypatch, name):
        p = pipeline(name, ACCEPTED[name])
        self._preflight(monkeypatch, p)
        with pytest.raises(CompatibilityError, match=f"ignores {name}.*0.29.0"):
            self._preflight(monkeypatch, p, pipeline_upsert=False)

    def test_an_option_inside_a_group(self, monkeypatch):
        with Pipeline("g", pipeline_id="g") as p:
            rows = source_db("Rows", query="SELECT 1", conn_id="db")
            with group("Each", map=Map(over=rows)):
                source_file("Read", path="a_*.csv", pick="newest")
        with pytest.raises(CompatibilityError, match="ignores pick"):
            self._preflight(monkeypatch, p, pipeline_upsert=False)

    def test_a_plain_source_file_needs_nothing_new(self, monkeypatch):
        with Pipeline("f", pipeline_id="f") as p:
            source_file("Read", path="a.csv")
        self._preflight(monkeypatch, p, pipeline_upsert=False)

    def test_another_node_type_may_have_an_option_of_that_name(self):
        node = {"id": "n", "type": "source_shop", "config": {"pick": "x"}}
        assert node_type_problems({"nodes": [node]}, ServerCapabilities(("2.2",))) == []

    def test_a_server_that_cannot_map_sinks(self, monkeypatch):
        p = pipeline("sink_file", ACCEPTED["sink_file"])
        self._preflight(monkeypatch, p)
        with pytest.raises(CompatibilityError, match="cannot map sink_file"):
            self._preflight(monkeypatch, p, map_node_types=["code", "source_db"])

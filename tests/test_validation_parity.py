"""What the SDK refuses and accepts before a deploy, against what the server does."""

import json

import pytest

from brokoli import Pipeline, dbt, group, migrate, sensor, sink_file, source_db, source_file, task
from brokoli import validation
from brokoli.mapping import Map


def _errors(pipeline, **kwargs):
    return [str(e) for e in validation.validate_pipeline(pipeline, **kwargs).errors]


@pytest.mark.parametrize(
    ("command", "accepted"),
    [("run", True), ("ls", True), ("${param.command}", True), ("debug", False), ("clean", False)],
)
def test_dbt_commands_are_those_the_server_runs(command, accepted):
    with Pipeline("p", pipeline_id="p") as p:
        dbt("D", command=command)
    assert (not _errors(p)) is accepted


@pytest.mark.parametrize("fmt", ["csv", "${param.format}"])
def test_an_option_can_hold_a_reference(fmt):
    with Pipeline("p", pipeline_id="p") as p:
        source_file("In", path="in.csv") >> sink_file("Out", path="out", format=fmt)
    assert _errors(p) == []


@pytest.mark.parametrize(("timeout", "accepted"), [(0, False), (-1, False), (5, True)])
def test_a_task_timeout_must_be_positive(timeout, accepted):
    with Pipeline("p", pipeline_id="p") as p:

        @task(timeout=timeout)
        def rows():
            return [{"a": 1}]

        rows()
    assert (not _errors(p)) is accepted


def test_a_pipeline_without_a_source_gets_the_warning_that_fits():
    with Pipeline("p", pipeline_id="p") as p:

        @sensor
        def ready():
            return True

        ready() >> sink_file("Out", path="out.csv")
    with Pipeline("q", pipeline_id="q") as q:
        sink_file("Out", path="out.csv")
    for pipeline, expected in ((p, "@source"), (q, "nothing can start it")):
        result = validation.validate_pipeline(pipeline)
        assert result.errors == []
        (warning,) = [w for w in result.warnings if w.field == "capabilities"]
        assert expected in warning.message


def test_every_connection_is_looked_up_but_not_a_reference(monkeypatch):
    class Response:
        def read(self):
            return json.dumps([{"conn_id": "known"}]).encode()

    monkeypatch.setattr(validation.urllib.request, "urlopen", lambda *a, **k: Response())
    with Pipeline("p", pipeline_id="p") as p:
        items = source_db("Items", conn_id="${var.which}", query="select 1")
        migrate(
            "Copy",
            source_conn_id="known",
            target_conn_id="missing-dest",
            query="select 1",
            table="t",
        )
        with group("Per item", map=Map(over=items)):
            source_db("Inner", conn_id="missing-inner", query="select 1")
    named = [
        e for e in _errors(p, server_url="http://server") if "does not exist on the server" in e
    ]
    assert len(named) == 2
    assert any("missing-dest" in e for e in named)
    assert any("missing-inner" in e for e in named)

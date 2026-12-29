"""The server, which asks its plugins, validates a pipeline that uses them."""

from __future__ import annotations

import pytest

from brokoli import Pipeline, plugin, sink_file, source_file
from brokoli.client import Client
from brokoli.exceptions import ValidationError
from brokoli.validation import validate_pipeline

from conftest import FakeBrokoli


def jobs() -> Pipeline:
    with Pipeline("Jobs", pipeline_id="jobs") as p:
        plugin("Load", "acme_job", kind="action", config={"job": "nightly"})
    return p


def check(p: Pipeline, server: str):
    FakeBrokoli.tokens.add("k")
    return validate_pipeline(p, server_url=server, auth_header="Bearer k", workspace="team-a")


def test_what_the_server_says_is_in_the_result(server):
    FakeBrokoli.validation = {
        "valid": False,
        "errors": ['Node "Load" (load): there is no job nightly'],
        "warnings": ["jobs are going away"],
    }
    p = jobs()
    result = check(p, server)
    assert [e.message for e in result.errors] == ['Node "Load" (load): there is no job nightly']
    assert [w.message for w in result.warnings] == ["jobs are going away"]
    assert not result.valid
    assert FakeBrokoli.validated == [p.to_json()]
    assert ("POST", "/api/pipelines/validate", "team-a") in FakeBrokoli.seen


def test_an_older_server_answers_without_warnings(server):
    FakeBrokoli.validation = {"valid": True, "errors": []}
    result = check(jobs(), server)
    assert result.valid and not result.warnings


@pytest.mark.parametrize("answer", [None, {"errors": 5}, {"message": "hello"}, ["no object"]])
def test_no_answer_is_a_warning(server, answer):
    FakeBrokoli.validation = answer
    result = check(jobs(), server)
    assert result.valid
    assert ["did not validate the pipeline" in w.message for w in result.warnings] == [True]


def test_a_pipeline_without_plugins_is_not_sent(server):
    with Pipeline("Files") as p:
        sink_file("Out", source_file("In", path="/tmp/a.csv"), path="/tmp/b.csv")
    assert check(p, server).valid
    assert FakeBrokoli.validated == []


def test_a_pipeline_that_is_wrong_already_is_not_sent(server):
    p = jobs()
    p.name = ""
    assert not check(p, server).valid
    assert FakeBrokoli.validated == []


def test_deploy_stops_unless_validation_is_skipped(server):
    FakeBrokoli.validation = {"valid": False, "errors": ["there is no job nightly"]}
    FakeBrokoli.tokens.add("k")
    client = Client(server, api_key="k")
    with pytest.raises(ValidationError) as refused:
        client.deploy(jobs())
    assert refused.value.errors == ["[ERROR] Pipeline: there is no job nightly"]
    assert FakeBrokoli.deployed == []
    client.deploy(jobs(), validate=False)
    assert len(FakeBrokoli.deployed) == 1

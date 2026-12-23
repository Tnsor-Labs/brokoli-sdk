"""apply_pipelines: the node that makes a pipeline a generator."""

import re
import runpy
from pathlib import Path

import pytest

from brokoli import Pipeline, apply_pipelines, code
from brokoli.compatibility import required_execution_features
from brokoli.validation import validate_pipeline


def _generator(**options):
    with Pipeline("Shops") as p:
        apply_pipelines("Apply", code("Define", script="output_data = rows"), **options)
    return p


def _node(p):
    return next(n for n in p.to_json()["nodes"] if n["type"] == "apply_pipelines")


def _errors(p):
    return [str(e) for e in validate_pipeline(p).errors]


def test_the_node():
    p = _generator(
        apply="auto", max_pipelines=200, max_nodes=20, allow_empty=True, run_on_input_change=True
    )
    node = _node(p)
    assert node["config"] == {
        "apply": "auto",
        "max_pipelines": 200,
        "max_nodes": 20,
        "allow_empty": True,
        "run_on_input_change": True,
    }
    assert node["capabilities"] == ["compute", "dataset-output"]
    assert [e["to"] for e in p.to_json()["edges"]] == [node["id"]]
    assert _errors(p) == []


def test_changes_are_reviewed_unless_told_otherwise():
    assert _node(_generator())["config"] == {"apply": "review"}


def test_needs_a_server_that_can_save_pipelines():
    assert "pipeline-generators" in required_execution_features(_generator().to_json())


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"apply": "yes"}, "use 'review' or 'auto'"),
        ({"max_pipelines": 0}, "from 1 to 1000"),
        ({"max_pipelines": 1001}, "from 1 to 1000"),
        ({"max_nodes": 501}, "from 1 to 500"),
        ({"max_nodes": True}, "from 1 to 500"),
        ({"max_nodes": "9"}, "from 1 to 500"),
        ({"allow_empty": "no"}, "allow_empty must be True or False"),
        ({"run_on_input_change": 1}, "run_on_input_change must be True or False"),
    ],
)
def test_wrong_settings_are_refused(options, message):
    assert any(message in e for e in _errors(_generator(**options)))


def test_one_per_pipeline():
    with Pipeline("Shops") as p:
        rows = code("Define", script="output_data = rows")
        apply_pipelines("One", rows)
        apply_pipelines("Two", rows)
    assert any("one apply_pipelines node" in e for e in _errors(p))


def test_exactly_one_input():
    with Pipeline("Shops") as p:
        ref = apply_pipelines("Apply", code("A", script="output_data = rows"))
        code("B", script="output_data = rows") >> ref
    assert any("exactly 1 input, got 2" in e for e in _errors(p))


def test_the_readme_example(tmp_path):
    text = (Path(__file__).parent.parent / "README.md").read_text()
    section = text.split("#### Pipelines that make pipelines")[1]
    # A file of its own: the task is packaged from its source.
    example = tmp_path / "shops.py"
    example.write_text(re.search(r"```python\n(.*?)```", section, re.S).group(1))
    p = runpy.run_path(str(example))["p"]
    assert _errors(p) == []

    define = next(n for n in p.to_json()["nodes"] if n["type"] == "code")
    assert "def define(rows)" in define["config"]["script"]

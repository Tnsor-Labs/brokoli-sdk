"""``brokoli deploy --watch``."""

import os
from functools import partial
from pathlib import Path

import pytest

from brokoli import cli
from brokoli.watch import files_to_deploy, snapshot, watch

from conftest import FakeBrokoli

PIPELINE = """
from brokoli import Pipeline, sink_file, source_db
from {helper} import QUERY

with Pipeline("{name}", pipeline_id="{name}") as p:
    source_db("Orders", query=QUERY, conn_id="shop") >> sink_file("Save", path="/tmp/o.csv")
"""


def save(path: Path, text: str) -> None:
    """Write a file so that it counts as changed, however fast the test is."""
    path.write_text(text)
    now = path.stat().st_mtime_ns
    save.clock = max(now, getattr(save, "clock", 0) + 1_000_000)
    os.utime(path, ns=(save.clock, save.clock))


def saves(*steps):
    """A sleep that does the next step each time, and Ctrl+C after the last."""
    remaining = iter(steps)

    def sleep(_seconds):
        try:
            step = next(remaining)
        except StopIteration:
            raise KeyboardInterrupt from None
        step()

    return sleep


def watched(target, *steps, options=()):
    """The files that a watch deploys while ``steps`` happen."""
    deployed = []

    def run(command):
        deployed.append(Path(command[command.index("deploy") + 1]).name)

    with pytest.raises(KeyboardInterrupt):
        watch(target, options, run=run, sleep=saves(*steps))
    return deployed


def test_a_save_deploys_again_and_nothing_else_does(tmp_path):
    pipeline = tmp_path / "orders.py"
    save(pipeline, "a = 1")
    data = tmp_path / "out.csv"
    assert watched(
        pipeline,
        lambda: None,
        lambda: save(pipeline, "a = 2"),
        lambda: data.write_text("written by a run"),
        lambda: None,
    ) == ["orders.py", "orders.py"]


def test_a_saved_helper_or_query_deploys_the_pipeline(tmp_path):
    pipeline, helper = tmp_path / "orders.py", tmp_path / "lib" / "shared.py"
    helper.parent.mkdir()
    save(pipeline, "a = 1")
    save(helper, "b = 1")
    assert (
        watched(
            pipeline,
            lambda: save(helper, "b = 2"),
            lambda: save(tmp_path / "orders.sql", "SELECT 1"),
        )
        == ["orders.py"] * 3
    )


def test_a_directory_deploys_only_the_pipelines_that_were_saved(tmp_path):
    root = tmp_path / "pipelines"
    (root / "lib").mkdir(parents=True)
    for name in ("one.py", "two.py"):
        save(root / name, "a = 1")
    save(root / "lib" / "shared.py", "b = 1")
    assert watched(
        root,
        lambda: save(root / "two.py", "a = 2"),
        lambda: save(root / "three.py", "a = 1"),
        lambda: (root / "one.py").unlink(),
        lambda: save(root / "lib" / "shared.py", "b = 2"),
    ) == ["pipelines", "two.py", "three.py", "pipelines"]


def test_what_a_run_or_a_tool_writes_is_not_watched(tmp_path):
    for directory in (".git", "__pycache__", "node_modules", "env"):
        (tmp_path / directory).mkdir()
        save(tmp_path / directory / "x.py", "")
    (tmp_path / "env" / "pyvenv.cfg").write_text("")
    save(tmp_path / "orders.py", "")
    assert [p.name for p in snapshot(tmp_path)] == ["orders.py"]


def test_no_change_deploys_nothing(tmp_path):
    save(tmp_path / "orders.py", "")
    seen = snapshot(tmp_path)
    assert files_to_deploy(tmp_path, seen, snapshot(tmp_path)) == []


def test_each_deploy_is_the_real_command_with_the_same_options(
    tmp_path, monkeypatch, capfd, server
):
    """Nothing stands in for the deploys here: the server gets them."""
    pipeline, helper = tmp_path / "orders.py", tmp_path / "queries_of_watch.py"
    good = PIPELINE.format(helper=helper.stem, name="orders")
    save(helper, "QUERY = 'SELECT 1'")
    save(pipeline, good)
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(tmp_path), os.getcwd()]))
    sleep = saves(
        lambda: save(helper, "QUERY = 'SELECT 2'"),
        lambda: save(pipeline, "with Pipeline("),
        lambda: save(pipeline, good),
    )
    monkeypatch.setattr(cli, "watch", partial(watch, sleep=sleep))
    FakeBrokoli.tokens = {"k"}
    monkeypatch.setattr(
        "sys.argv",
        ["brokoli", "deploy", str(pipeline), "--server", server, "--api-key", "k"]
        + ["--workspace", "ws-1", "--skip-validation", "--watch"],
    )
    with pytest.raises(SystemExit) as stopped:
        cli.main()
    assert stopped.value.code == 130
    queries = [ir["nodes"][0]["config"]["query"] for _, ir in FakeBrokoli.deployed]
    assert queries == ["SELECT 1", "SELECT 2", "SELECT 2"]
    asked = [workspace for _, path, workspace in FakeBrokoli.seen if "/api/pipelines" in path]
    assert set(asked) == {"ws-1"}
    assert "SyntaxError" in capfd.readouterr().err

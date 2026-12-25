"""A task runs on a server that does not have this package."""

import importlib.util
import io
import subprocess
import sys
import tarfile

import pytest

from brokoli import TaskResult
from brokoli.exceptions import PipelineError
from brokoli.server_source import ServerSource
from brokoli.taskbundle import BundleError

PIPELINE_FILE = '''\
"""Loads the orders."""

import json, brokoli
from brokoli import (
    Pipeline,
    TaskResult as Result,
    sink_file,
    source_file,
    task,
)
from brokoli.resources import Param

LIMIT = 2; TABLE = Param("table")


class Shape:
    def fit(self, row):
        return {**row, "big": row["a"] > LIMIT}


SHAPE = Shape()


def helper(rows, p=LIMIT):
    return [SHAPE.fit(r) for r in rows][:p + 2]


def build(name):
    return source_file(name, path=TABLE)


EXTRA = build("Extra") if False else None

with Pipeline("Orders \u00e9", pipeline_id="orders") as p, open("/dev/null") as nothing:  # a: b
    src = source_file("Read", path="/x.csv")
    COUNT = 4

    @task(
        "Shape",
        package=PACKAGE,
    )
    def shape(rows) -> Result:
        """Marks the big ones."""
        return Result(data=helper(rows, COUNT), warnings=[json.dumps("done")])

    for name in ["a", "b"]:
        source_file(name, path="/x.csv")
    out = shape(src)
    try:
        sink_file("Out", input=out, path="/y.csv", format="csv")
    except ValueError: raise

if __name__ == "__main__":
    print(json.dumps(p.to_json()))
'''

RUN = """\
import json, sys
sys.modules["brokoli"] = None  # an import of it fails
sys.path.insert(0, {path!r})
columns, rows = ["a"], [{{"a": i}} for i in range(4)]
exec(compile(open({script!r}).read(), "task", "exec"))
print(json.dumps(output_data))
"""


def load(tmp_path, source, name="orders_pipeline"):
    (tmp_path / ".git").mkdir(exist_ok=True)
    path = tmp_path / (name + ".py")
    path.write_text(source, encoding="utf-8")
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
        return module.p, module.p.to_json()
    finally:
        del sys.modules[name]


def run(tmp_path, script):
    path = tmp_path / "script.py"
    path.write_text(script, encoding="utf-8")
    code = RUN.format(path=str(tmp_path / "bundle"), script=str(path))
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)


ROWS = '"rows": [{"a": 0, "big": false}, {"a": 1, "big": false}, {"a": 2, "big": false}, {"a": 3, "big": true}]'


def test_a_task_of_the_pipeline_file_runs_with_its_module(tmp_path):
    _, ir = load(tmp_path, PIPELINE_FILE.replace("PACKAGE", '"module"'))
    node = next(n for n in ir["nodes"] if n["name"] == "Shape")
    done = run(tmp_path, node["config"]["script"])
    assert done.returncode == 0, done.stderr
    assert ROWS in done.stdout
    assert '#WARNING: "done"' in done.stderr
    included = node["config"]["package"]["included"]
    assert {"LIMIT", "SHAPE", "helper", "json", "shape"} - {"shape"} <= set(included)
    assert not {"Pipeline", "TABLE", "p", "src"} & set(included)


def test_a_task_of_the_pipeline_file_runs_as_a_bundle(tmp_path):
    source = PIPELINE_FILE.replace("PACKAGE", '"bundle"')
    # A bundle is refused if a function that stays uses the SDK.
    i, j = source.index("def build"), source.index("with Pipeline")
    pipeline, _ = load(tmp_path, source[:i] + source[j:])
    (archive,) = (b.archive for b in pipeline.task_bundles)
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        for member in tar.getmembers():
            if member.isfile():
                target = tmp_path / "bundle" / member.name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(tar.extractfile(member).read())
    done = run(tmp_path, (tmp_path / "bundle" / "entry.py").read_text(encoding="utf-8"))
    assert done.returncode == 0, done.stderr
    assert ROWS in done.stdout


@pytest.mark.parametrize("how", ["TaskResult", "TaskResult as Result"])
def test_a_task_that_returns_a_task_result_carries_it(tmp_path, how):
    name = how.split()[-1]
    _, ir = load(
        tmp_path,
        f"""\
from brokoli import Pipeline, task, {how}

with Pipeline("P") as p:
    @task
    def checked(rows) -> {name}:
        return {name}(data=rows, errors=["bad row"])
    checked()
""",
    )
    config = ir["nodes"][0]["config"]
    assert config["package"]["included"] == [name]
    done = run(tmp_path, config["script"])
    assert done.returncode == 0, done.stderr
    assert '"rows": [{"a": 0}, {"a": 1}, {"a": 2}, {"a": 3}]' in done.stdout
    assert "#ERROR: bad row" in done.stderr


@pytest.mark.parametrize("package, error", [("module", PipelineError), ("bundle", BundleError)])
def test_a_task_that_needs_the_pipeline_is_refused(tmp_path, package, error):
    with pytest.raises(error, match="it uses TABLE, which is part of the definition"):
        load(
            tmp_path,
            f"""\
from brokoli import Pipeline, task
from brokoli.resources import Param

TABLE = Param("table")

def table():
    return TABLE

with Pipeline("P") as p:
    @task(package="{package}")
    def read(rows):
        return [{{"t": table()}}]
    read()
""",
        )


def test_a_module_without_the_sdk_is_unchanged():
    source = "import json\n\nif __name__ == '__main__':\n    print(json)\n"
    assert ServerSource(source).source == source


@pytest.mark.parametrize(
    "source, want",
    {
        "a parenthesized with": (
            "from brokoli import Pipeline\nwith (  # x: y\n    Pipeline('p') as p,\n):\n    A = 1\n",
            "pass\nif True:\n    A = 1\n",
        ),
        "a with on one line": (
            "from brokoli import Pipeline\nwith Pipeline('p') as p: A = 1; p.x = 2\n",
            "pass\nif True: A = 1; pass\n",
        ),
        "other decorators stay": (
            "from brokoli import task\nimport functools\n@functools.cache\n@task\ndef f(): pass\nf()\n",
            "pass\nimport functools\n@functools.cache\ndef f(): pass\npass\n",
        ),
        "a parameter with the name of a step": (
            "from brokoli import source_db\nrows = source_db()\ndef f(rows): return rows\nA = f(1)\n",
            "pass\npass\ndef f(rows): return rows\nA = f(1)\n",
        ),
        "a value that the pipeline changed": (
            "from brokoli import source_db\nA = []\nA += [source_db()]\nB = 1\nB += len(A)\n",
            "pass\nA = []\npass\nB = 1\npass\n",
        ),
        "a class of the SDK": (
            "from brokoli import Param\nclass P(Param): pass\nclass Q:\n    a = P\n    def f(self): pass\n",
            "pass\npass\npass\n",
        ),
        "a default of the SDK": (
            "from brokoli import Param, task\n@task\ndef f(rows, a=Param('a')): pass\nA = 1\n",
            "pass\npass\nA = 1\n",
        ),
        "an else for the file itself": (
            "import brokoli\nif __name__ == '__main__':\n    A = 1\nelse:\n    A = 2\n",
            "pass\nif __name__ == '__main__':\n    A = 1\nelse:\n    A = 2\n",
        ),
    }.values(),
    ids=lambda v: v.split("\n")[1][:30],
)
def test_what_defines_the_pipeline_is_left_out(source, want):
    assert ServerSource(source).source == want


def test_a_function_may_use_the_sdk_where_the_server_has_it():
    source = "from brokoli import plugin as pl\nimport brokoli.ir\n\ndef build():\n    return pl, brokoli.ir\n"
    assert ServerSource(source).source == (
        "try:\n    from brokoli import plugin as pl\n    import brokoli.ir\n"
        "except ImportError:\n    pass\n\n\npass\npass\n\ndef build():\n    return pl, brokoli.ir\n"
    )


class Streamed:
    """What the server gives for a large input."""

    def __iter__(self):
        return iter([{"a": 1}, {"a": 2}])

    def __len__(self):
        return 2

    def __getitem__(self, i):
        return list(self)[i]


def test_a_task_result_takes_streamed_rows():
    rows = Streamed()
    assert TaskResult(data=rows).to_rows() is rows
    assert TaskResult(data=rows).row_count == 2


@pytest.mark.parametrize("data", ["ab", {"a": 1}, 3, (1, 2), iter([{"a": 1}])])
def test_a_task_result_refuses_what_is_not_rows(data):
    assert TaskResult(data=data).row_count == 0
    with pytest.raises(TypeError, match="must be list"):
        TaskResult(data=data).to_rows()

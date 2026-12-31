"""Task-bundle packaging, IR, feature gate, validation, and deploy upload
exercise for ``@task(package="bundle")`` (ADR-031).

The packaging half builds tiny projects on disk (tmp_path/.git keeps
``_find_project_root`` deterministic) and asserts on the archive's manifest
and tar contents; the deploy half runs against the in-process FakeBrokoli
server from conftest, asserting that archives are uploaded content-address
idempotently *before* the referencing pipeline is created.
"""

import gzip
import getpass
import hashlib
import io
import json
import os
import sys
import tarfile
import tempfile

import pytest

from brokoli import taskbundle
from brokoli.compatibility import required_execution_features
from brokoli.taskbundle import FORMAT, BundleError, digest_bytes, package_task_project
from brokoli.validation import validate_pipeline


# Every tmp_path fixture project lives under this prefix; cached modules
# pointing there are stale the moment their owning test ends.
_PYTEST_ROOT = os.path.join(tempfile.gettempdir(), f"pytest-of-{getpass.getuser()}")


def _load_module(name, root):
    """Import *name* from *root*, scoped to this call so the tmp_path
    layout of one test never shadows another project the suite created:
    evict any still-cached module whose source sits in a previous test's
    tmp dir (a stale ``import pkg``/``import mod`` would otherwise resolve
    from sys.modules against a deleted project)."""
    import importlib

    root = str(root)
    base = _PYTEST_ROOT + os.sep
    for key in list(sys.modules):
        source = getattr(sys.modules[key], "__file__", None)
        if source and os.path.realpath(source).startswith(base):
            del sys.modules[key]
    sys.path.insert(0, root)
    try:
        return importlib.import_module(name)
    finally:
        sys.path.remove(root)


def _build(module_name, *, project_root):
    mod = _load_module(module_name, project_root)
    return package_task_project(getattr(mod, "enrich"), "Enrich", project_root=project_root)


def _archive_tar(bundle):
    return tarfile.open(fileobj=io.BytesIO(gzip.decompress(bundle.archive)))


# ---------------------------------------------------------------------------
# Packaging
# ---------------------------------------------------------------------------


class TestPackageTaskProject:
    def test_bundles_relative_import_and_init_chain(self, tmp_path):
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mypkg").mkdir()
        (tmp_path / "mypkg" / "__init__.py").write_text("")
        (tmp_path / "mypkg" / "helpers.py").write_text("def double(x): return x * 2\n")
        (tmp_path / "mypkg" / "tasks.py").write_text(
            "from .helpers import double\n"
            "def enrich(rows):\n"
            "    return [{**r, 'v': r['v'] * double(2)} for r in rows]\n"
        )
        bundle = _build("mypkg.tasks", project_root=str(tmp_path))

        assert "entry.py" in bundle.files
        assert "mypkg/__init__.py" in bundle.files
        assert "mypkg/helpers.py" in bundle.files
        assert "mypkg/tasks.py" in bundle.files
        # stdlib is imported by the source but never shipped: the worker
        # already has it.
        assert not any(f.startswith(("json", "os")) for f in bundle.files)

    def test_absolute_submodule_import_pulled(self, tmp_path):
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "pkg").mkdir()
        (tmp_path / "pkg" / "__init__.py").write_text("")
        (tmp_path / "pkg" / "sub.py").write_text("VALUE = 7\n")
        (tmp_path / "mod.py").write_text(
            "from pkg import sub\n"
            "def enrich(rows):\n"
            "    return [{**r, 'v': r['v'] * sub.VALUE} for r in rows]\n"
        )
        bundle = _build("mod", project_root=str(tmp_path))
        assert "pkg/sub.py" in bundle.files

    def test_symbol_from_init_does_not_fail(self, tmp_path):
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "pkg").mkdir()
        (tmp_path / "pkg" / "__init__.py").write_text("DOUBLE = 2\n")
        (tmp_path / "mod.py").write_text(
            "from pkg import DOUBLE\n"
            "def enrich(rows):\n"
            "    return [{**r, 'v': r['v'] * DOUBLE} for r in rows]\n"
        )
        bundle = _build("mod", project_root=str(tmp_path))
        assert "mod.py" in bundle.files
        assert "pkg/sub.py" not in bundle.files

    def test_third_party_import_refused_by_name(self, tmp_path):
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text(
            "import pytest\n"
            "def enrich(rows):\n"
            "    return rows\n"
        )
        with pytest.raises(BundleError) as exc:
            _build("mod", project_root=str(tmp_path))
        assert "pytest" in str(exc.value)
        assert "third-party" in str(exc.value)

    def test_module_level_stdlib_import_excluded_on_all_supported_pythons(self, tmp_path):
        # sys.stdlib_module_names only exists from 3.10 -- the packager
        # must not depend on it being present (the project's floor is
        # 3.9). A module-level `import json` must never be mistaken for
        # a project file to ship.
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text(
            "import json\n"
            "def enrich(rows):\n"
            "    return [{**r, 'v': json.dumps(r)} for r in rows]\n"
        )
        bundle = _build("mod", project_root=str(tmp_path))
        assert "mod.py" in bundle.files
        assert not any(f.startswith("json") for f in bundle.files)

    def test_function_body_stdlib_import_excluded(self, tmp_path):
        # ast.parse(...).body only sees top-level statements; an import
        # written inside a function is invisible there and needs
        # ast.walk to be found at all. Prove the stdlib fallback path
        # also applies to it, not just to module-level imports.
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text(
            "def enrich(rows):\n"
            "    import os\n"
            "    return [{**r, 'host': os.environ.get('HOST', '')} for r in rows]\n"
        )
        bundle = _build("mod", project_root=str(tmp_path))
        assert "mod.py" in bundle.files
        assert not any(f.startswith("os") for f in bundle.files)

    def test_function_body_third_party_import_still_refused(self, tmp_path):
        # The same walk that finds a nested stdlib import must not
        # weaken the existing top-level safety net: a third-party
        # import hidden inside a function body is exactly the case
        # that would otherwise silently escape "refuse by name at
        # packaging time" and fail at run time instead.
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text(
            "def enrich(rows):\n"
            "    import brokoli\n"
            "    return rows\n"
        )
        with pytest.raises(BundleError) as exc:
            _build("mod", project_root=str(tmp_path))
        assert "brokoli" in str(exc.value)
        assert "third-party" in str(exc.value)

    def test_entry_imports_task_module_under_wrapper_contract(self, tmp_path):
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mypkg").mkdir()
        (tmp_path / "mypkg" / "__init__.py").write_text("")
        (tmp_path / "mypkg" / "tasks.py").write_text(
            "def enrich(rows):\n"
            "    return [{**r, 'v': r['v'] * 2} for r in rows]\n"
        )
        bundle = _build("mypkg.tasks", project_root=str(tmp_path))

        with _archive_tar(bundle) as tf:
            entry = tf.extractfile("entry.py").read().decode()
        assert "from mypkg.tasks import enrich" in entry
        assert bundle.digest == digest_bytes(bundle.archive)

    def test_digest_is_archive_sha256(self, tmp_path):
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text("def enrich(rows):\n    return rows\n")
        bundle = _build("mod", project_root=str(tmp_path))
        assert bundle.digest == "sha256:" + hashlib.sha256(bundle.archive).hexdigest()
        assert bundle.digest.startswith("sha256:") and len(bundle.digest) == 71

    def test_deterministic(self, tmp_path):
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text("def enrich(rows):\n    return rows\n")
        first = _build("mod", project_root=str(tmp_path))
        second = _build("mod", project_root=str(tmp_path))
        assert first.digest == second.digest
        assert first.archive == second.archive

    def test_manifest_contract_shape(self, tmp_path):
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text("def enrich(rows):\n    return rows\n")
        bundle = _build("mod", project_root=str(tmp_path))

        with _archive_tar(bundle) as tf:
            manifest = json.loads(tf.extractfile("manifest.json").read())
        assert manifest["format"] == FORMAT
        assert manifest["language"] == "python"
        assert manifest["language_runtime"].startswith(">=")
        assert manifest["entry"] == "entry.py"
        assert manifest["task_name"] == "Enrich"
        assert manifest["files"] == list(bundle.files)
        assert "archive_sha256" not in manifest  # self-referential; core refuses it

    def test_size_cap(self, tmp_path, monkeypatch):
        monkeypatch.setattr("brokoli.taskbundle.MAX_BYTES", 64)
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text(
            "def enrich(rows):\n    return rows\n# " + "#" * 8000
        )
        with pytest.raises(BundleError) as exc:
            _build("mod", project_root=str(tmp_path))
        assert "over the" in str(exc.value) and "-byte cap" in str(exc.value)


# ---------------------------------------------------------------------------
# Upload caps: refuse at build time what core refuses on upload (#131).
# Core enforces three caps in pkg/taskbundlev2 Extract -- the gzipped archive
# (MAX_BYTES, test_size_cap above), the files' total and the entry count.
# ---------------------------------------------------------------------------


class TestBundleCaps:
    CAP = 64 * 1024 * 1024

    def test_entry_count_matches_the_written_tar(self, tmp_path):
        # The cap formula (dirs + manifest + files) must equal the entries the
        # assembled tar actually holds, because that is what core counts with
        # tar.Next(). A nested package exercises the directory entries.
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mypkg").mkdir()
        (tmp_path / "mypkg" / "__init__.py").write_text("")
        (tmp_path / "mypkg" / "helpers.py").write_text("def double(x): return x * 2\n")
        (tmp_path / "mypkg" / "tasks.py").write_text(
            "from .helpers import double\n"
            "def enrich(rows):\n"
            "    return [{**r, 'v': r['v'] * double(2)} for r in rows]\n"
        )
        bundle = _build("mypkg.tasks", project_root=str(tmp_path))

        with _archive_tar(bundle) as tf:
            members = len(tf.getmembers())
        order = sorted(bundle.files)
        directories = taskbundle._empty_dir(order + ["manifest.json"])
        assert len(directories) + 1 + len(bundle.files) == members

    def test_entry_cap_refuses_one_over_naming_where_they_are(self):
        # entries = dirs(3) + manifest(1) + files(n). n=9996 -> 10000 (the cap);
        # n=9997 -> 10001 (one over). Empty-body files keep this cheap.
        def proto(n):
            return {f"com/example/proto/m{i}.py": "" for i in range(n)}

        taskbundle._require_within_caps(proto(9996), b"x" * 100)  # at the cap: no raise
        with pytest.raises(BundleError) as exc:
            taskbundle._require_within_caps(proto(9997), b"x" * 100)
        assert str(exc.value) == (
            "task bundle would have 10001 entries, over core's cap of 10000 "
            "(directories, manifest.json and files, as core counts them); the most are in "
            "com/example/proto/ (9997), the top level (2), com/ (1), com/example/ (1)"
        )

    def test_file_total_cap_refuses_one_over_naming_the_largest(self):
        manifest = b"x" * 100
        big = "b" * (self.CAP - 100 - 10)  # manifest + app.py + big == the cap
        at_cap = {"app.py": "a" * 10, "lib/big.py": big}
        over = {"app.py": "a" * 11, "lib/big.py": big}

        taskbundle._require_within_caps(at_cap, manifest)  # at the cap: no raise
        with pytest.raises(BundleError) as exc:
            taskbundle._require_within_caps(over, manifest)
        assert str(exc.value) == (
            "task bundle would hold 67108865 bytes of files (64.0 MiB), over core's cap of "
            "67108864 bytes (64 MiB); the largest are lib/big.py (67108754 bytes), "
            "manifest.json (100 bytes), app.py (11 bytes); leave out what the task does not need"
        )

    def test_package_task_project_enforces_the_entry_cap(self, tmp_path, monkeypatch):
        monkeypatch.setattr("brokoli.taskbundle.MAX_ENTRIES", 2)
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text("def enrich(rows):\n    return rows\n")
        with pytest.raises(BundleError) as exc:
            _build("mod", project_root=str(tmp_path))
        # mod.py + entry.py + manifest.json, no directories -> 3 entries.
        assert "would have 3 entries, over core's cap of 2" in str(exc.value)
        assert "the top level (3)" in str(exc.value)

    def test_package_task_project_enforces_the_file_total_cap(self, tmp_path, monkeypatch):
        monkeypatch.setattr("brokoli.taskbundle.MAX_TOTAL_BYTES", 50)
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text("def enrich(rows):\n    return rows\n")
        with pytest.raises(BundleError) as exc:
            _build("mod", project_root=str(tmp_path))
        assert "bytes of files" in str(exc.value)
        assert "over core's cap of 50 bytes" in str(exc.value)
        assert "the largest are" in str(exc.value)


# ---------------------------------------------------------------------------
# Pipeline wiring and IR
# ---------------------------------------------------------------------------


class TestPipelineWiring:
    def _pipeline(self, tmp_path):
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text(
            "def enrich(rows):\n"
            "    return [{**r, 'v': r.get('v', 1) * 2} for r in rows]\n"
        )
        mod = _load_module("mod", tmp_path)
        from brokoli import Pipeline, task

        with Pipeline("b", pipeline_id="b1") as pl:
            task("Enrich", package="bundle")(mod.enrich)()
        return pl

    def test_a_bundled_task_maps(self, tmp_path, monkeypatch):
        # The server runs each item of a mapped bundle code node through the
        # bundle (core #1019); it used to save one and fail every run, so
        # this SDK refused map= on a bundled task.
        monkeypatch.chdir(tmp_path)
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text("def enrich(rows):\n    return rows\n")
        mod = _load_module("mod", tmp_path)
        from brokoli import Map, Pipeline, source_db, task

        with Pipeline("b", pipeline_id="b2") as pl:
            customers = source_db("Customers", query="SELECT id FROM c", conn_id="shop")
            enriched = task("Enrich", package="bundle")(mod.enrich)(
                customers, map=Map(over=customers, key="id")
            )
        node = next(n for n in pl.to_json()["nodes"] if n["id"] == enriched.node_id)
        assert node["config"]["map"] == {"over": customers.node_id, "key": "id"}
        assert node["config"]["task_bundle"]["digest"].startswith("sha256:")
        assert "script" not in node["config"]

    def test_a_bundled_task_expands(self, tmp_path, monkeypatch):
        # #127: expand() ignored package="bundle" and always serialised an
        # inline script, losing the bundle, so a bundled task expanded over a
        # collection shipped the wrong code. It now builds the same bundle
        # node __call__ does, with the map block from the expansion.
        monkeypatch.chdir(tmp_path)
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text("def enrich(rows):\n    return rows\n")
        mod = _load_module("mod", tmp_path)
        from brokoli import Pipeline, source_db, task

        with Pipeline("b", pipeline_id="b3") as pl:
            customers = source_db("Customers", query="SELECT id FROM c", conn_id="shop")
            enriched = task("Enrich", package="bundle")(mod.enrich).expand(
                customer=customers, key="id"
            )
        node = next(n for n in pl.to_json()["nodes"] if n["id"] == enriched.node_id)
        assert node["config"]["map"] == {"over": {"customer": customers.node_id}, "key": "id"}
        assert node["config"]["task_bundle"]["digest"].startswith("sha256:")
        assert "script" not in node["config"]
        assert [b.digest for b in pl.task_bundles] == [node["config"]["task_bundle"]["digest"]]

    def test_bundle_via_task_decorator(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        pl = self._pipeline(tmp_path)
        node = pl.to_json()["nodes"][0]
        assert list(node["config"]) == ["language", "task_bundle"]
        tb = node["config"]["task_bundle"]
        assert tb["format"] == FORMAT
        assert tb["digest"].startswith("sha256:")
        assert [b.digest for b in pl.task_bundles] == [tb["digest"]]

    def test_ir_digest_accounts_for_bundle_digest(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        from brokoli import ir_digest

        pl = self._pipeline(tmp_path)
        original = pl.to_json()
        tampered = {**original, "nodes": [dict(n) for n in original["nodes"]]}
        tampered["nodes"][0]["config"] = dict(tampered["nodes"][0]["config"])
        tampered["nodes"][0]["config"]["task_bundle"] = dict(
            tampered["nodes"][0]["config"]["task_bundle"]
        )
        tampered["nodes"][0]["config"]["task_bundle"]["digest"] = "sha256:" + "0" * 64
        assert ir_digest(tampered) != ir_digest(original)

    def test_validate_accepts_bundle_node(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        result = validate_pipeline(self._pipeline(tmp_path))
        assert result.valid, [str(e) for e in result.errors]

    def test_feature_gate_reports_task_bundles(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        from brokoli import Pipeline, task

        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text(
            "def enrich(rows):\n"
            "    return [{**r, 'v': r.get('v', 1) * 2} for r in rows]\n"
        )
        mod = _load_module("mod", tmp_path)

        with Pipeline("a", pipeline_id="a1") as pl:
            task("Plain")(mod.enrich)()
        assert "task-bundles" not in required_execution_features(pl.to_json())

        bundle_pl = self._pipeline(tmp_path)
        assert "task-bundles" in required_execution_features(bundle_pl.to_json())

    def test_schema_parity_bundle_payload(self, tmp_path, monkeypatch):
        jsonschema = pytest.importorskip("jsonschema")
        import json as _json
        from pathlib import Path

        schema = _json.loads(
            (Path(__file__).parent / "fixtures" / "pipeline-ir-2.1.json").read_text()
        )
        monkeypatch.chdir(tmp_path)
        jsonschema.validate(self._pipeline(tmp_path).to_json(), schema)


def _upload_through_cli(server, auth, bundle):
    from brokoli import cli

    fake = type("_Deployable", (), {"name": "orders", "task_bundles": (bundle,)})()
    cli._upload_task_bundles(server, auth, [fake])


class _CorruptBundle:
    """A bundle with a valid digest but flipped archive bytes — what a
    truly adversarial or bit-rotted client would POST."""

    def __init__(self, bundle):
        self.digest = bundle.digest
        self.upload_path = bundle.upload_path
        corrupt = bytearray(bundle.archive)
        corrupt[len(corrupt) // 2] ^= 0xFF
        self.archive = bytes(corrupt)


# ---------------------------------------------------------------------------
# Deploy upload ordering (FakeBrokoli server fixture from conftest)
# ---------------------------------------------------------------------------


class TestDeployUpload:
    def _bundle_pipeline(self, tmp_path, name="orders", pid="orders"):
        (tmp_path / ".git").mkdir(exist_ok=True)
        (tmp_path / "mod.py").write_text(
            "def enrich(rows):\n"
            "    return [{**r, 'v': r.get('v', 1) * 2} for r in rows]\n"
        )
        mod = _load_module("mod", tmp_path)
        from brokoli import Pipeline, task

        with Pipeline(name, pipeline_id=pid) as pl:
            task("Enrich", package="bundle")(mod.enrich)()
        return pl

    def test_bundle_uploaded_before_create(self, server, monkeypatch, tmp_path):
        self._quiet_preflight(monkeypatch)
        monkeypatch.chdir(tmp_path)
        from brokoli.client import Client

        pl = self._bundle_pipeline(tmp_path)
        bundle = list(pl.task_bundles)[0]

        FakeBrokoli.tokens.add("static-key")
        client = Client(server, api_key="static-key")
        result = client.deploy(pl, validate=False)

        assert result["id"].startswith("created-")
        assert any(kind == "created" and digest == bundle.digest for kind, digest in FakeBrokoli.task_uploads)
        upload_i = FakeBrokoli.events.index(f"upload {bundle.digest}")
        create_i = FakeBrokoli.events.index("create")
        assert upload_i < create_i
        method, payload = FakeBrokoli.deployed[0]
        assert method == "POST"
        assert payload["nodes"][0]["config"]["task_bundle"]["digest"] == bundle.digest

    def test_same_digest_uploaded_once(self, server, monkeypatch, tmp_path):
        # The CLI deployer uploads across many pipelines in one shot,
        # deduplicated by digest: two pipelines from the same project must
        # POST the archive exactly once (the second is an unchanged 200).
        monkeypatch.chdir(tmp_path)
        from brokoli import cli

        pl = self._bundle_pipeline(tmp_path, name="a", pid="a1")
        pl2 = self._bundle_pipeline(tmp_path, name="b", pid="b1")
        digest = list(pl.task_bundles)[0].digest
        assert digest == list(pl2.task_bundles)[0].digest  # identical project

        FakeBrokoli.tokens.add("static-key")
        cli._upload_task_bundles(server, "Bearer static-key", [pl, pl2])
        assert [d for _, d in FakeBrokoli.task_uploads if d == digest] == [digest]
        assert FakeBrokoli.task_stored_digests == {digest}

    def test_upload_mismatched_bytes_refused(self, server, monkeypatch, tmp_path):
        # The server re-hashes the body: a bundle claiming a digest it does
        # not hash to is refused with a 400, exactly like the real handler.
        monkeypatch.chdir(tmp_path)
        FakeBrokoli.tokens.add("static-key")

        pl = self._bundle_pipeline(tmp_path)
        bundle = list(pl.task_bundles)[0]

        with pytest.raises(Exception) as exc:
            _upload_through_cli(server, "Bearer static-key", _CorruptBundle(bundle))
        assert "HTTP 400" in str(exc.value) or "digest mismatch" in str(exc.value)

    @staticmethod
    def _quiet_preflight(monkeypatch):
        import brokoli.compatibility as compatibility

        monkeypatch.setattr(compatibility, "preflight_server_compatibility", lambda *a, **k: None)


from conftest import FakeBrokoli  # noqa: E402
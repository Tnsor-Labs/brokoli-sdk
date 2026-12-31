"""Task-bundle packaging (ADR-031): the deterministic, content-addressed
project archive a ``@task(package="bundle")`` compiles to.

The archive is the ADR-016 shareable style of envelope the server already
ships: a gzipped tar of ``manifest.json`` plus the task's project files,
addressed by the SHA-256 of its own bytes (``sha256:<64 hex>``). The
digest is computed here, once, locally -- the server never builds, it only
re-verifies: an uploaded archive must hash to the digest it claims, and
what it mounts must match the manifest's own self-description.

v1 scope is project files only (ADR-031 scope note): the packager walks
the entry module's import graph and bundles exactly those files -- the
entry module, same-repo helper modules, relative imports. A task whose
module imports a third-party dependency fails packaging with a clear,
named error rather than silently succeeding and failing at run time.

Manifest shape is the server's contract (pkg/taskbundle in the core repo):
``{format, language, entry, files, task_name, source_digest, build_digest,
language_runtime}``. ``files`` is authoritative. ``archive_sha256`` is
deliberately NOT written: it is self-referential (the digest of bytes that
contain the field naming it), so core's ``ParseArchive`` refuses a
non-empty value that does not match -- matching is infeasible for any
real archive.``
"""

from __future__ import annotations

import ast
import gzip
import hashlib
import importlib.util
import io
import json
import os
import sys
import sysconfig
import tarfile
import warnings
from dataclasses import dataclass
from typing import Any, Callable, Iterable

from brokoli.interface_inference import infer_task_interface
from brokoli.server_source import ServerSource
from brokoli.typed_values import typed_arguments_source

# Format value the task_bundle IR reference must equal (core taskbundle.Format).
FORMAT = "task-bundle/1"

# Mirror of core taskbundle.MaxArchiveBytes; uploads larger are refused
# server-side, so fail here -- before the network round-trip -- with the same cap.
MAX_BYTES = 64 * 1024 * 1024  # 64 MiB

# Core refuses an uploaded bundle on three caps, not one (pkg/taskbundlev2
# Extract -> pkg/archiveextract): the gzipped archive (MAX_BYTES above), the
# regular files' sizes added up, and the number of tar entries. The archive
# cap alone is not enough here: a Python bundle is source text, which gzips
# well, so its archive can sit far under MAX_BYTES while the files' total or
# the entry count is over -- passing this packager and failing only on upload,
# with a core message that names neither the total nor what took the space.
#
# MAX_TOTAL_BYTES mirrors core's taskbundle.MaxArchiveBytes used as
# archiveextract's MaxTotalBytes (the regular-file bodies summed: manifest.json
# and the project files, uncompressed, directories counting zero).
MAX_TOTAL_BYTES = 64 * 1024 * 1024  # 64 MiB
# MAX_ENTRIES mirrors core's taskbundle.MaxArchiveEntries: the tar entries
# Extract walks -- directories, manifest.json and the files. Core refuses an
# archive with more than this (directories included).
MAX_ENTRIES = 10_000

_MIB = 1024 * 1024
# How many of the largest files / busiest directories a cap message names.
_LISTED = 5
_TOP_LEVEL = "the top level"

# The generated entry module every task bundle carries; its source imports
# the author module and runs the task function with the wrapper contract's
# rows/output_data globals.
ENTRY = "entry.py"

_DIGEST_PREFIX = "sha256:"

# Unexecutable top-level roots: stdlib modules are not bundled (the worker
# has them); everything else that cannot be resolved inside the project is
# refused by name instead of deployed to fail remotely.
#
# sys.stdlib_module_names was added in Python 3.10. On 3.9 -- this SDK's
# own documented minimum (requires-python = ">=3.9") -- it does not
# exist, and getattr(..., ()) silently degraded to an empty set: EVERY
# stdlib import (json, os, re, ...) was then refused as third-party,
# making package="bundle" unusable for any real task on 3.9. Verified
# live: `import json` at module scope on a 3.9 interpreter raised
# BundleError before this fix. _is_stdlib() below is version-portable:
# the frozenset is the fast path where it exists, and the fallback
# resolves the module and checks whether its file lives under the
# interpreter's own stdlib directory rather than site-packages, which
# works identically on every supported version.
_STDLIB_NAMES = frozenset(getattr(sys, "stdlib_module_names", ()))


def _stdlib_dirs() -> "frozenset[str]":
    dirs = set()
    for key in ("stdlib", "platstdlib"):
        path = sysconfig.get_path(key)
        if path:
            dirs.add(os.path.realpath(path))
    return frozenset(dirs)


_STDLIB_DIRS = _stdlib_dirs()


def _is_stdlib(name: str) -> bool:
    """Whether top-level module *name* is part of the interpreter's own
    standard library -- imported at run time but never bundled."""
    if name in _STDLIB_NAMES or name in sys.builtin_module_names:
        return True
    if _STDLIB_NAMES:
        return False  # Python 3.10+: the frozenset is authoritative.
    # Python 3.9 fallback: resolve the module and check where it actually
    # lives. A module that fails to resolve at all is not stdlib -- it
    # falls through to the ordinary "not part of this project" refusal.
    try:
        spec = importlib.util.find_spec(name)
    except (ImportError, ValueError, ModuleNotFoundError):
        return False
    if spec is None or not spec.origin:
        return False
    origin = os.path.realpath(spec.origin)
    # What is installed lives in a folder inside the standard library's.
    if {"site-packages", "dist-packages"} & set(origin.split(os.sep)):
        return False
    return any(origin == d or origin.startswith(d + os.sep) for d in _STDLIB_DIRS)


class BundleError(Exception):
    """Packaging failed; nothing was deployed. The message names exactly
    what could not be packaged and why."""


def digest_bytes(data: bytes) -> str:
    """Content address of *data* (``sha256:<hex>``) -- what a bundle's
    IR reference must equal."""
    return _DIGEST_PREFIX + hashlib.sha256(data).hexdigest()


def _json_manifest(manifest: dict[str, Any]) -> bytes:
    # Sorted keys, no whitespace: deterministic, and the ordering the ADR
    # requires for content addressing to mean anything.
    return json.dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )


def _empty_dir(names: Iterable[str]) -> list[str]:
    """Every parent directory of the given slash paths, outermost-first,
    deduplicated -- the tar entries a strict reader expects to precede
    their files."""
    dirs: set[str] = set()
    for name in names:
        parts = name.split("/")
        for i in range(1, len(parts)):
            dirs.add("/".join(parts[:i]))
    return sorted(dirs)


def _tar_entry(name: str, body: bytes, *, is_dir: bool = False) -> tarfile.TarInfo:
    info = tarfile.TarInfo(name=name)
    info.type = tarfile.DIRTYPE if is_dir else tarfile.REGTYPE
    info.mode = 0o755 if is_dir else 0o644
    info.size = 0 if is_dir else len(body)
    info.mtime = 0  # zeroed timestamps: identical input -> identical archive
    info.uid = 0
    info.gid = 0
    return info


def assemble(files: dict[str, str], manifest: dict[str, Any]) -> bytes:
    """Deterministically tar+gzip *files* (sorted, zeroed timestamps) with
    *manifest* as manifest.json. The digest of the returned bytes is the
    bundle's content address."""
    order = sorted(files)
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0, filename="") as gz:
        with tarfile.open(fileobj=gz, mode="w", format=tarfile.USTAR_FORMAT) as tf:
            for d in _empty_dir(order + ["manifest.json"]):
                tf.addfile(_tar_entry(d, b"", is_dir=True))
            manifest_bytes = _json_manifest(manifest)
            tf.addfile(_tar_entry("manifest.json", manifest_bytes), io.BytesIO(manifest_bytes))
            for p in order:
                body = files[p].encode("utf-8")
                tf.addfile(_tar_entry(p, body), io.BytesIO(body))
    return buf.getvalue()


# ---------------------------------------------------------------------------
# Upload caps (core pkg/taskbundlev2 Extract): refuse here what core would
# refuse on upload, so the failure shows at build time naming what took the
# space, not after the archive is sent. The entry count and the file total
# are computed from the same structure assemble() writes.
# ---------------------------------------------------------------------------


def _mib(count: int) -> str:
    return f"{count // _MIB} MiB" if count % _MIB == 0 else f"{count / _MIB:.1f} MiB"


def _bytes(count: int) -> str:
    return f"{count} bytes ({_mib(count)})"


def _parent(path: str) -> str:
    """The directory a tar entry sits in, named as the message shows it: the
    directory with a trailing slash, or ``the top level`` for a root entry.
    Directory entries have no trailing slash (as :func:`_empty_dir` returns
    them), so their parent is one level up."""
    slash = path.rfind("/")
    return path[: slash + 1] if slash >= 0 else _TOP_LEVEL


def _sized(files: dict[str, str], manifest_bytes: bytes) -> list[tuple[str, int]]:
    """Every regular file in the archive with its byte size, as core sums them
    for the total cap: manifest.json plus each project file, UTF-8 encoded."""
    sized = [("manifest.json", len(manifest_bytes))]
    sized += [(p, len(files[p].encode("utf-8"))) for p in sorted(files)]
    return sized


def _largest(sized: list[tuple[str, int]]) -> str:
    top = sorted(sized, key=lambda s: (-s[1], s[0]))[:_LISTED]
    return ", ".join(f"{path} ({size} bytes)" for path, size in top)


def _most_entries(order: list[str], directories: list[str]) -> str:
    counts: dict[str, int] = {}
    for entry in ["manifest.json", *order, *directories]:
        parent = _parent(entry)
        counts[parent] = counts.get(parent, 0) + 1
    top = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:_LISTED]
    return ", ".join(f"{name} ({count})" for name, count in top)


def _require_within_caps(files: dict[str, str], manifest_bytes: bytes) -> None:
    """Refuse *files* (plus the manifest) if the bundle would be over core's
    entry or file-total cap. Called before assembling the archive, so a bundle
    core would reject on upload fails at build time instead. The archive-byte
    cap is checked separately, once the archive's compressed size is known."""
    order = sorted(files)
    directories = _empty_dir(order + ["manifest.json"])
    entries = len(directories) + 1 + len(files)  # dirs + manifest.json + files
    if entries > MAX_ENTRIES:
        raise BundleError(
            f"task bundle would have {entries} entries, over core's cap of {MAX_ENTRIES} "
            "(directories, manifest.json and files, as core counts them); the most are in "
            f"{_most_entries(order, directories)}"
        )
    sized = _sized(files, manifest_bytes)
    total = sum(size for _, size in sized)
    if total > MAX_TOTAL_BYTES:
        raise BundleError(
            f"task bundle would hold {total} bytes of files ({_mib(total)}), over core's "
            f"cap of {_bytes(MAX_TOTAL_BYTES)}; the largest are {_largest(sized)}; leave out "
            "what the task does not need"
        )


@dataclass(frozen=True)
class TaskBundle:
    """One packaged task project: the deterministic archive plus its
    self-description. ``digest`` is the value the node's
    ``task_bundle.digest`` must carry."""

    digest: str
    archive: bytes
    files: tuple[str, ...]
    entry: str
    task_name: str
    manifest: dict[str, Any]

    def __post_init__(self) -> None:
        if self.digest != digest_bytes(self.archive):
            raise BundleError("internal: bundle digest does not match its archive bytes")

    @property
    def upload_path(self) -> str:
        """Where the server takes it: each format has a store of its own."""
        store = "task-bundles" if self.manifest["format"] == FORMAT else "task-bundles-v2"
        return f"/api/{store}/{self.digest}"


def build_digest(bundle_format: str) -> str:
    """Name the build tool + its version so identical source rebuilt by a
    different builder is distinguishable (ADR-031 source_digest/build_digest)."""
    version = "unknown"
    try:
        import brokoli  # noqa: PLC0415

        version = brokoli.__version__
    except Exception:  # pragma: no cover - exotic environment
        pass
    return f"brokoli-python/{version};{bundle_format}"


def _rel_parts(abs_path: str, root: str) -> str | None:
    rel = os.path.relpath(abs_path, root)
    rel = rel.replace(os.sep, "/")
    if rel.startswith("../") or rel == ".." or os.path.isabs(rel):
        return None
    return rel


# ---------------------------------------------------------------------------
# Import-graph walker (ADR-031 Python packaging: entry module, relative
# imports, same-repo helper modules; third-party is refused by name).
# ---------------------------------------------------------------------------


def _module_default(rel: str) -> str:
    """Dotted import name for a bundle-relative module path, e.g.
    ``my_pkg/tasks.py`` -> ``my_pkg.tasks`` (dropping ``/__init__``)."""
    parts = [p for p in rel.split("/") if p not in ("", ".")]
    if parts and parts[-1] == "__init__":  # package itself, no module part
        parts = parts[:-1]
    elif parts and parts[-1].endswith(".py"):
        parts[-1] = parts[-1][:-3]
    return ".".join(parts)


def _file_candidates(rel: str, root: str) -> list[str]:
    """Absolute module-file candidates for a dotted import name resolved
    against the project root: ``a.b`` -> ``root/a/b.py`` or
    ``root/a/b/__init__.py`` (also namespace packages under PEP 420)."""
    path = "/".join(rel.split("."))
    out: list[str] = []
    for suffix in (".py", "/__init__.py"):
        cand = os.path.join(root, path + suffix)
        if os.path.isfile(cand):
            out.append(cand)
    # Namespace package dir: a/b/__init__ absent but a/b/mod.py present.
    dir_cand = os.path.join(root, path)
    if os.path.isdir(dir_cand):
        out.append(dir_cand)
    return out


def _resolve_under_root(rel_module: str, root: str) -> str | None:
    """Resolve dotted *rel_module* to a concrete **absolute** importable
    path under *root*, longest (most specific) first. Handles module files,
    packages (``__init__.py``), and PEP 420 namespace directories. ``None``
    means nothing inside the project."""
    parts = rel_module.split(".")
    for i in range(len(parts), 0, -1):
        base = "/".join(parts[:i])
        for cand in (base + ".py", base + "/__init__.py"):
            abs_path = os.path.join(root, cand)
            if os.path.isfile(abs_path):
                return abs_path
        abs_dir = os.path.join(root, base)
        if os.path.isdir(abs_dir):
            init = os.path.join(abs_dir, "__init__.py")
            if os.path.isfile(init):
                return init
            return abs_dir  # namespace package (PEP 420): no file to carry
    return None


def _refuse(name: str, reason: str) -> None:
    raise BundleError(
        f"cannot package {name}: {reason} (task bundles cover the project's own "
        "files only -- see ADR-031 v1 scope)"
    )


def _classify_unresolved(top_root: str) -> None:
    if _is_stdlib(top_root):
        return  # stdlib: present in the worker, never bundled
    _refuse(
        top_root,
        f"{top_root!r} is not part of this project and is not in the standard "
        "library (third-party dependencies are not packaged in v1)",
    )


def _package_import(
    files: dict[str, str],
    root: str,
    current_rel: str,
    node: ast.Import | ast.ImportFrom,
) -> None:
    """Resolve one import statement of the module at *current_rel*, adding
    every same-project module file it can reach to *files* and refusing
    anything outside the project scope."""
    if isinstance(node, ast.Import):
        for alias in node.names:
            _package_dotted(files, root, alias.name.split(".")[0], alias.name)
        return

    # ast.ImportFrom
    if node.level == 0:
        if node.module:
            _package_dotted(files, root, node.module.split(".")[0], node.module)
            # ``from <pkg> import <name>`` may be importing a *submodule*
            # of that package (from pkg import sub == import pkg.sub). A
            # symbol defined inside pkg's own __init__ is skipped: an
            # unresolved name is a plain attribute, not a file.
            for alias in node.names:
                target = f"{node.module}.{alias.name}"
                resolved = _resolve_under_root(target, root)
                if resolved is not None:
                    _package_module(files, root, target)
        return

    # Relative import: climb toward the current module's package, then down.
    current_dir = os.path.dirname(current_rel).replace(os.sep, "/")
    parts = [p for p in current_dir.split("/") if p]
    depth = node.level
    if depth > len(parts):
        _refuse(_module_default(current_rel), "relative import climbs above the project root")
    base_parts = parts[: len(parts) - depth + 1] if depth > 1 else parts
    pkg_rel = "/".join(base_parts) if base_parts else ""
    base_dotted = ".".join(p for p in base_parts if p)
    if node.module:
        target = f"{base_dotted}.{node.module}" if base_dotted else node.module
        _package_module(files, root, target)
    # ``from . import name``: a sibling submodule under the package, if it
    # exists; otherwise the name is a symbol re-exported by __init__ (already
    # or about to be included), which needs no extra file.
    for alias in node.names:
        cand = os.path.join(pkg_rel, alias.name) if pkg_rel else alias.name
        cand_abs = os.path.join(root, cand)
        if os.path.isfile(cand_abs + ".py") or os.path.isfile(
            os.path.join(cand_abs, "__init__.py")
        ):
            _package_module(files, root, cand)


def _package_module(files: dict[str, str], root: str, rel_module: str) -> None:
    """Include module *rel_module* (dotted, relative to *root*) and its
    project-file dependencies in *files*."""
    # Resolve inside the project, prefer exact dotted path.
    resolved = _resolve_under_root(rel_module, root)
    if resolved is None:
        top = rel_module.split(".")[0]
        if _is_stdlib(top):
            return
        _refuse(
            top,
            f"import {rel_module!r} cannot be resolved inside this project; "
            "third-party and undeclared dependencies are not packaged",
        )
        return
    _add_module_file(files, root, resolved)


def _package_dotted(files: dict[str, str], root: str, top: str, dotted: str) -> None:
    # Chopping a deep import like a.b.c.d: the deepest resolvable module
    # under the root is included; ancestors get their __init__ too via
    # _ensure_package_chain.
    parts = dotted.split(".")
    for i in range(len(parts), 0, -1):
        prefix = ".".join(parts[:i])
        resolved = _resolve_under_root(prefix, root)
        if resolved is not None:
            _add_module_file(files, root, resolved)
            return
    # Nothing under the project: stdlib is fine, everything else refuses.
    _classify_unresolved(top)


def _add_module_file(files: dict[str, str], root: str, abs_path: str) -> None:
    """Add *abs_path* (a file under *root*) to the bundle, ensure parent
    packages' ``__init__.py`` files are present, then continue the walk
    from its own imports."""
    rel = _rel_parts(abs_path, root)
    if rel is None or not os.path.isfile(abs_path):
        return
    if rel in files:
        return
    try:
        with open(abs_path, "r", encoding="utf-8") as f:
            content = f.read()
    except (OSError, UnicodeError) as exc:
        _refuse(rel, f"could not read source file for packaging: {exc}")
    try:
        content = ServerSource(content).source
        tree = ast.parse(content, filename=rel)
    except SyntaxError as exc:
        _refuse(rel, f"source does not parse: {exc}")
    files[rel] = content
    _ensure_package_chain(files, root, rel)

    # ast.walk, not tree.body: an import statement inside a function body
    # (a lazy import, one guarded by try/except for an optional
    # dependency, one inside an if-block) is invisible to a top-level-only
    # scan. That is worse than merely missing a file -- it means the
    # "refuse third-party imports at packaging time" promise silently did
    # not apply to them: a third-party import used only inside a function
    # deployed successfully and would have failed at RUN time, exactly
    # the failure mode this v1 scope exists to convert into a packaging
    # error. Relative-import resolution only depends on the importing
    # module's own path (`rel`), never on the statement's lexical nesting,
    # so walking the whole tree is a strict correctness fix with no
    # change to how any resolved import is handled.
    for stmt in ast.walk(tree):
        if isinstance(stmt, (ast.Import, ast.ImportFrom)):
            _package_import(files, root, rel, stmt)


def _ensure_package_chain(files: dict[str, str], root: str, rel: str) -> None:
    """Make sure every ancestor package ``__init__.py`` that exists on disk
    is included (an import needs the package, not the leaf, to resolve)."""
    parts = [p for p in rel.split("/") if p]
    for i in range(1, len(parts)):
        pkg_init = os.path.join(root, "/".join(parts[:i]), "__init__.py")
        if os.path.isfile(pkg_init):
            _add_module_file(files, root, pkg_init)


def _entry_source(import_line: str, func_name: str, typed_arguments: str, rows: bool) -> str:
    """The generated entry module: import the author's function, then run
    it under the exact wrapper contract (rows in, ``output_data`` out) a
    bare code node's script obeys -- the same template, with the import
    substituted for an inline function source."""
    from brokoli.pipeline import task_wrapper

    return task_wrapper(f"from {import_line} import {func_name}", func_name, typed_arguments, rows)


# ---------------------------------------------------------------------------
# Public builder
# ---------------------------------------------------------------------------


def project_files(func: Callable, project_root: str | None = None) -> tuple[dict[str, str], str]:
    """The files of *func*'s project that it needs, and the name to import its
    module by.

    The entry module is *func*'s containing module, resolved together with
    its whole project-file import graph (relative imports and same-repo
    helpers bundled; stdlib imported but not shipped; anything else refused
    by name).
    """
    import inspect

    module = inspect.getmodule(func)
    if module is None:
        raise BundleError(
            f"cannot package {getattr(func, '__qualname__', '<task>')!r}: no containing module"
        )
    raw_file = getattr(module, "__file__", None)
    if raw_file is None:
        raise BundleError(
            f"cannot package {getattr(func, '__qualname__', '<task>')!r}: "
            "its containing module has no source file (defined dynamically, "
            "e.g. via exec()/interactive) -- task bundles need a real project "
            "on disk"
        )
    module_file = os.path.realpath(raw_file)

    root = project_root
    if root is None:
        root = _find_project_root(os.path.dirname(module_file))
    root = os.path.realpath(root)

    entry_rel = _rel_parts(module_file, root)
    if entry_rel is None:
        raise BundleError(
            f"task module {module_file!r} is outside project root {root!r}; "
            "pass project_root= to package its project"
        )

    missing = ServerSource(inspect.getsource(module)).missing(func.__name__)
    if missing:
        raise BundleError(
            f"cannot package {func.__qualname__!r}: it uses {', '.join(sorted(missing))}, which "
            "is part of the definition of the pipeline and does not exist when the task runs"
        )

    files: dict[str, str] = {}
    _add_module_file(files, root, module_file)
    return files, _module_default(entry_rel)


def package_task_project(
    func: Callable,
    task_name: str,
    *,
    project_root: str | None = None,
    rows: bool = True,
) -> TaskBundle:
    """Package *func*'s project (see :func:`project_files`) as a task bundle
    (ADR-031 Python), called with its *rows* or without. Returns a deterministic
    :class:`TaskBundle`."""
    files, dotted = project_files(func, project_root)
    with warnings.catch_warnings():
        # The task's own inference warns about a type it cannot map.
        warnings.simplefilter("ignore")
        parameters = infer_task_interface(func, None if rows else ()).parameters
    files[ENTRY] = _entry_source(dotted, func.__name__, typed_arguments_source(parameters), rows)

    manifest = {
        "format": FORMAT,
        "language": "python",
        "entry": ENTRY,
        "files": sorted(files),
        "task_name": task_name,
        "source_digest": source_digest(files),
        "build_digest": build_digest(FORMAT),
        "language_runtime": f">={sys.version_info.major}.{sys.version_info.minor}",
    }
    return seal(files, ENTRY, task_name, manifest)


def source_digest(files: dict[str, str]) -> str:
    return digest_bytes(b"\x00".join(f"{p}\x00{files[p]}".encode("utf-8") for p in sorted(files)))


def seal(files: dict[str, str], entry: str, task_name: str, manifest: dict[str, Any]) -> TaskBundle:
    """The bundle of *files* and *manifest*, if the server would take it."""
    manifest_bytes = _json_manifest(manifest)
    _require_within_caps(files, manifest_bytes)
    archive_bytes = assemble(files, manifest)
    total = len(archive_bytes)
    if total > MAX_BYTES:
        raise BundleError(
            f"task bundle would be {total} bytes ({_mib(total)}) compressed, over the "
            f"{MAX_BYTES}-byte cap ({_mib(MAX_BYTES)}); the largest files are "
            f"{_largest(_sized(files, manifest_bytes))} (ADR-031 Decision 6)"
        )
    return TaskBundle(
        digest=digest_bytes(archive_bytes),
        archive=archive_bytes,
        files=tuple(sorted(files)),
        entry=entry,
        task_name=task_name,
        manifest=manifest,
    )


def _find_project_root(start: str) -> str:
    """The project root for a task module: nearest ancestor with a ``.git``
    directory (a repo), falling back to the module file's own directory."""
    from pathlib import Path

    current = Path(start).resolve()
    while True:
        if (current / ".git").exists():
            return str(current)
        parent = current.parent
        if parent == current:
            return str(Path(start).resolve())
        current = parent

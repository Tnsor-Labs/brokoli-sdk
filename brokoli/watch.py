"""``brokoli deploy --watch``: deploy again whenever a file is saved."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path

#: What a pipeline is written in, and the files it usually reads.
WATCHED_SUFFIXES = frozenset({".py", ".sql", ".yaml", ".yml"})

#: How often the files are looked at, in seconds.
POLL_SECONDS = 0.5

#: Runs this command line again, whatever started it. ``-c`` puts the working
#: directory on the import path, which the ``brokoli`` command does not. ``-B``
#: writes no bytecode: Python takes it for current if a module was saved again
#: within the same second at the same size, and would deploy the old helper.
_DEPLOY = (
    sys.executable,
    "-B",
    "-c",
    "import sys; sys.path = [p for p in sys.path if p]; from brokoli.cli import main; main()",
    "deploy",
)

Snapshot = dict[Path, tuple[int, int]]


def snapshot(root: Path) -> Snapshot:
    """The watched files below ``root``, each with what a save changes of it.

    Hidden directories, virtual environments and ``node_modules`` are left out.
    """
    found: Snapshot = {}
    for directory, names, files in os.walk(root):
        names[:] = [
            name
            for name in names
            if not name.startswith(".")
            and name not in ("__pycache__", "node_modules")
            and not os.path.exists(os.path.join(directory, name, "pyvenv.cfg"))
        ]
        for name in files:
            path = Path(directory, name)
            if path.suffix not in WATCHED_SUFFIXES:
                continue
            try:
                stat = path.stat()
            except FileNotFoundError:
                continue  # An editor replaces a file by renaming another over it.
            found[path] = (stat.st_mtime_ns, stat.st_size)
    return found


def files_to_deploy(target: Path, before: Snapshot, after: Snapshot) -> list[Path]:
    """What to deploy after a change: only the pipeline files that were saved,
    or the whole target if a file that they may import or read was."""
    changed = {path for path in before.keys() | after.keys() if before.get(path) != after.get(path)}
    if not changed:
        return []
    if target.is_dir() and all(p.parent == target and p.suffix == ".py" for p in changed):
        return sorted(changed & after.keys())
    return [target]


def watch(
    target: Path,
    options: Sequence[str],
    *,
    run: Callable[[Sequence[str]], object] = subprocess.call,
    sleep: Callable[[float], object] = time.sleep,
) -> None:
    """Deploy ``target``, and again after every change, until interrupted.

    Each deploy is a process of its own: Python keeps the modules it imported,
    so in this one a changed helper would still be the old one. It also means
    that a file that does not compile, or that the server refuses, prints its
    error and does not end the watch.
    """
    root = target if target.is_dir() else target.parent
    seen = snapshot(root)
    run([*_DEPLOY, str(target), *options])
    print(f"Watching {root.resolve()} (Ctrl+C to stop)", flush=True)
    pause = POLL_SECONDS
    while True:
        sleep(pause)
        started = time.monotonic()
        now = snapshot(root)
        # Looking takes at most a tenth of the time, however large the tree is.
        pause = max(POLL_SECONDS, 10 * (time.monotonic() - started))
        for path in files_to_deploy(target, seen, now):
            run([*_DEPLOY, str(path), *options])
        seen = now

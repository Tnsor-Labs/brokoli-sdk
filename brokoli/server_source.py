"""The part of a module that runs on the server.

A file that defines a pipeline has two kinds of code: the tasks, with what they
use, and the calls of this SDK that build the pipeline. The server runs the
first kind and does not have the SDK. :class:`ServerSource` takes the second
kind out, so that a whole module can be deployed with a task.

The text is edited and not generated from the syntax tree again: what
``ast.unparse`` writes depends on the Python version, and the digest of a
pipeline must not.
"""

from __future__ import annotations

import ast
import inspect
import re
import textwrap
from typing import Iterator, Optional, Union

from brokoli.result import TaskResult

_SDK = "brokoli"

_Function = (ast.FunctionDef, ast.AsyncFunctionDef)
_END_OF_WITH = re.compile(rb"(?:[\s,)]|#[^\n]*\n)*:")


def task_result_source(names: "set[str]") -> str:
    """The definition of :class:`TaskResult` for a script, under *names*."""
    source = (
        "from dataclasses import dataclass, field\n"
        "from typing import Any\n\n\n" + textwrap.dedent(inspect.getsource(TaskResult))
    )
    aliases = "".join(f"{name} = TaskResult\n" for name in sorted(names - {"TaskResult"}))
    return source + ("\n\n" + aliases if aliases else "")


def _sdk_names(node: ast.AST) -> "dict[str, str]":
    """The names an import binds to something of the SDK, with what it is."""
    if isinstance(node, ast.Import):
        return {
            alias.asname or _SDK: alias.name
            for alias in node.names
            if alias.name.split(".")[0] == _SDK
        }
    if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
        if node.module.split(".")[0] == _SDK:
            return {alias.asname or alias.name: alias.name for alias in node.names}
    return {}


def _loaded(*nodes: Optional[ast.AST]) -> "set[str]":
    """The names that are read in *nodes* and not bound there."""
    loaded: "set[str]" = set()
    bound: "set[str]" = set()
    for root in nodes:
        for node in ast.walk(root) if root is not None else ():
            if isinstance(node, ast.Name):
                (loaded if isinstance(node.ctx, ast.Load) else bound).add(node.id)
            elif isinstance(node, ast.arg):
                bound.add(node.arg)
    return loaded - bound


def _arguments(function: "Union[ast.FunctionDef, ast.AsyncFunctionDef]") -> "set[str]":
    return {node.arg for node in ast.walk(function.args) if isinstance(node, ast.arg)}


def _read_when_run(node: ast.stmt) -> "set[str]":
    """The names that the statement itself reads, without its blocks."""
    names: "set[str]" = set()
    for _, value in ast.iter_fields(node):
        for child in value if isinstance(value, list) else [value]:
            if isinstance(child, (ast.stmt, ast.excepthandler)) or not isinstance(child, ast.AST):
                continue
            if child.__class__.__name__ == "match_case":
                continue
            names |= _loaded(child)
    # `x += 1` and `x[0] = 1` change what x was.
    if isinstance(node, ast.AugAssign):
        names |= {n.id for n in ast.walk(node.target) if isinstance(n, ast.Name)}
    return names


def _blocks(node: ast.AST) -> "Iterator[list[ast.stmt]]":
    for _, value in ast.iter_fields(node):
        if not isinstance(value, list) or not value:
            continue
        if isinstance(value[0], ast.stmt):
            yield value
        elif not isinstance(value[0], ast.expr):  # except and case
            for part in value:
                yield from _blocks(part)


def _binds(node: ast.AST) -> "set[str]":
    names: "set[str]" = set()
    for child in ast.walk(node):
        if isinstance(child, ast.Name) and not isinstance(child.ctx, ast.Load):
            names.add(child.id)
        elif isinstance(child, (*_Function, ast.ClassDef)):
            names.add(child.name)
    return names


def _runs_the_file(node: ast.stmt) -> bool:
    return isinstance(node, ast.If) and "__name__" in _loaded(node.test) and not node.orelse


class ServerSource:
    """The source of a module without the statements that define a pipeline.

    Left out are the imports of this SDK, its decorators, ``with Pipeline(...)``
    around the tasks, a block for running the file itself, and every statement
    at module level that uses one of them or what came of it. Functions stay,
    whatever they use. ``TaskResult`` is defined in place of its import. The
    text of a module that does not import the SDK is unchanged.
    """

    def __init__(self, source: str) -> None:
        self.text = source.encode("utf-8")
        self.lines = [0]
        for line in self.text.split(b"\n"):
            self.lines.append(self.lines[-1] + len(line) + 1)
        self.edits: "list[tuple[int, int, bytes]]" = []
        self.sdk: "dict[str, str]" = {}  # what the names of the SDK stand for
        # The names that a statement at module level cannot use: what is of the
        # SDK, what was left out, and the functions that need either.
        self.pipeline: "set[str]" = set()
        self.kept: "set[str]" = set()  # the names that what stays reads
        self.types: "set[str]" = set()  # and those in its signatures
        self.left_out: "set[str]" = set()
        self.reads: "dict[str, set[str]]" = {}  # by function or class
        tree = ast.parse(source)
        if any(_sdk_names(node) for node in ast.walk(tree)):
            source = self.run(tree)
        self.source = source

    def missing(self, name: str) -> "set[str]":
        """What the function *name* needs, itself or through others, and does
        not have on the server because it is part of the pipeline."""
        seen, found, todo = set(), set(), [name]
        while todo:
            name = todo.pop()
            if name in seen:
                continue
            seen.add(name)
            if name in self.left_out:
                found.add(name)
            todo.extend(self.reads.get(name, ()))
        return found

    def run(self, tree: ast.Module) -> str:
        self.block(tree.body)
        results = {name for name, what in self.sdk.items() if what == "TaskResult"} & (
            self.kept | self.types
        )
        head = []
        typed = results or self.types & (set(self.sdk) | self.pipeline)
        if typed and not self.has_future(tree):
            # The types in a signature are not looked up then.
            head.append("from __future__ import annotations\n")
        if results:
            head.append(task_result_source(results) + "\n\n")
        needed = {n for n in self.kept & set(self.sdk) if self.sdk[n] != "TaskResult"}
        if needed:
            head.append(self.guarded_imports(tree, needed))
        if head:
            at = self.after_docstring(tree)
            self.edits.append((at, at, "".join(head).encode("utf-8")))
        for start, end, text in sorted(self.edits, reverse=True):
            self.text = self.text[:start] + text + self.text[end:]
        return self.text.decode("utf-8")

    def block(self, body: "list[ast.stmt]") -> None:
        for node in body:
            self.statement(node)

    def statement(self, node: ast.stmt) -> None:
        bound = _sdk_names(node)
        if bound:
            self.sdk.update(bound)
            self.pipeline |= {name for name, what in bound.items() if what != "TaskResult"}
            others = (
                []
                if isinstance(node, ast.ImportFrom)
                else [
                    alias
                    for alias in node.names
                    if alias.name.split(".")[0] != _SDK  # type: ignore[attr-defined]
                ]
            )
            names = ", ".join(a.name + (f" as {a.asname}" if a.asname else "") for a in others)
            self.replace(node, f"import {names}" if names else "pass")
        elif isinstance(node, _Function):
            self.function(node)
        elif isinstance(node, ast.ClassDef):
            self.definition(node, [n for n in ast.walk(node) if isinstance(n, _Function)])
        elif _runs_the_file(node):
            self.leave_out(node)
        elif isinstance(node, (ast.With, ast.AsyncWith)) and self.uses(node):
            self.open_block(node)
            self.block(node.body)
        elif self.uses(node):
            self.leave_out(node)
        else:
            self.kept |= _read_when_run(node)
            for body in _blocks(node):
                self.block(body)

    def uses(self, node: ast.stmt) -> bool:
        return bool(_read_when_run(node) & self.pipeline)

    def function(self, node: "Union[ast.FunctionDef, ast.AsyncFunctionDef]") -> None:
        decorated = False
        for decorator in node.decorator_list:
            if _loaded(decorator) & self.pipeline:
                decorated = True
                last = decorator.end_lineno or decorator.lineno
                self.edits.append((self.lines[decorator.lineno - 1], self.lines[last], b""))
            else:
                self.kept |= _loaded(decorator)
        self.definition(node, [node])
        if decorated:  # a name of a step now, for what follows
            self.pipeline.add(node.name)

    def definition(
        self,
        node: "Union[ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef]",
        functions: "list[Union[ast.FunctionDef, ast.AsyncFunctionDef]]",
    ) -> None:
        """A function or a class: only what runs where it stands can stop it
        from staying."""
        later: "set[str]" = set()
        for function in functions:
            later |= _loaded(*function.body) - _arguments(function)
            for child in ast.walk(function):
                if isinstance(child, ast.arg):
                    self.types |= _loaded(child.annotation)
                elif isinstance(child, _Function):
                    self.types |= _loaded(child.returns)
        if isinstance(node, ast.ClassDef):
            now = _loaded(*node.bases, *node.keywords, *node.decorator_list)
            for part in node.body:
                now |= set() if isinstance(part, _Function) else _loaded(part)
        else:
            defaults = [*node.args.defaults, *node.args.kw_defaults]
            now = set().union(*(_loaded(d) for d in defaults)) if defaults else set()
        if now & self.pipeline:
            self.leave_out(node)
            return
        self.kept |= now | later
        self.reads[node.name] = now | later
        if later & self.pipeline:
            self.pipeline.add(node.name)

    def leave_out(self, node: ast.stmt) -> None:
        self.left_out |= _binds(node)
        self.pipeline |= _binds(node)
        self.replace(node, "pass")

    def open_block(self, node: "Union[ast.With, ast.AsyncWith]") -> None:
        for item in node.items:
            if item.optional_vars is not None:
                self.left_out |= _binds(item.optional_vars)
                self.pipeline |= _binds(item.optional_vars)
        last = node.items[-1].optional_vars or node.items[-1].context_expr
        end = _END_OF_WITH.match(self.text, self.end(last))
        assert end is not None  # it parsed
        self.edits.append((self.start(node), end.end(), b"if True:"))

    def replace(self, node: ast.stmt, text: str) -> None:
        start = self.start(node)
        decorators = getattr(node, "decorator_list", [])
        if decorators:
            line = self.lines[decorators[0].lineno - 1]
            start = line + node.col_offset
            # Some of them may have been taken out already.
            self.edits = [e for e in self.edits if not line <= e[0] < self.end(node)]
        self.edits.append((start, self.end(node), text.encode("utf-8")))

    def start(self, node: "Union[ast.stmt, ast.expr]") -> int:
        return self.lines[node.lineno - 1] + node.col_offset

    def end(self, node: "Union[ast.stmt, ast.expr]") -> int:
        return self.lines[(node.end_lineno or 1) - 1] + (node.end_col_offset or 0)

    @staticmethod
    def has_future(tree: ast.Module) -> bool:
        return any(
            isinstance(n, ast.ImportFrom)
            and n.module == "__future__"
            and any(a.name == "annotations" for a in n.names)
            for n in tree.body
        )

    def after_docstring(self, tree: ast.Module) -> int:
        for i, node in enumerate(tree.body):
            docstring = i == 0 and ast.get_docstring(tree, clean=False) is not None
            if not docstring and not (
                isinstance(node, ast.ImportFrom) and node.module == "__future__"
            ):
                first = min([node.lineno, *(d.lineno for d in getattr(node, "decorator_list", []))])
                return self.lines[first - 1]
        return len(self.text)

    def guarded_imports(self, tree: ast.Module, names: "set[str]") -> str:
        """A function that stays may still use the SDK. Where the server has it,
        it can; elsewhere only that function fails, if it is ever called."""
        lines = []
        for node in ast.walk(tree):
            for name, what in _sdk_names(node).items():
                if name not in names:
                    continue
                if isinstance(node, ast.ImportFrom):
                    alias = "" if name == what else f" as {name}"
                    lines.append(f"    from {node.module} import {what}{alias}\n")
                else:
                    lines.append(f"    import {what}" + (f" as {name}\n" if name != _SDK else "\n"))
        return "try:\n" + "".join(sorted(set(lines))) + "except ImportError:\n    pass\n\n\n"

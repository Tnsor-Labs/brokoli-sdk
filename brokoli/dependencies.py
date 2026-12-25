"""What a pipeline waits for, or is started by: other pipelines."""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Union

from brokoli.exceptions import PipelineError

if TYPE_CHECKING:
    from brokoli.pipeline import Pipeline

_STATES = ("succeeded", "completed", "failed")


@dataclass(frozen=True)
class Dependency:
    """Another pipeline that this one depends on, and how.

    ``pipeline`` is its ``pipeline_id``, or the :class:`Pipeline` itself. It
    must be in the same workspace.

    A dependency holds this pipeline back: a run is ``blocked`` unless the
    other's most recent run ended in ``state``, which is ``"succeeded"``,
    ``"completed"`` (however it ended) or ``"failed"``. ``within``, a
    ``datetime.timedelta`` or a number of seconds, is how long ago that run may
    have finished.

    With ``trigger=True`` it starts this pipeline instead, each time a run of
    the other ends in ``state``. It does not hold back a run that is started in
    another way, such as by hand or by the schedule. A pipeline that is not
    enabled is started only with ``when_paused=True``.

    Example::

        Pipeline("Report", depends_on=[
            "customers",
            Dependency("orders", trigger=True),
            Dependency("rates", within=timedelta(hours=24)),
        ])
    """

    pipeline: "Union[str, Pipeline]"
    state: str = "succeeded"
    within: "Union[datetime.timedelta, int, None]" = None
    trigger: bool = False
    when_paused: bool = False

    def __post_init__(self) -> None:
        if self.state not in _STATES:
            raise PipelineError(f"Dependency(state={self.state!r}) must be one of {_STATES}.")
        if self.when_paused and not self.trigger:
            raise PipelineError(
                "Dependency(when_paused=True) needs trigger=True: only a trigger starts a pipeline."
            )
        if self._within_seconds() < 0:
            raise PipelineError("Dependency(within=...) must not be negative.")
        if self.trigger and self._within_seconds():
            raise PipelineError(
                "Dependency(within=...) has no effect with trigger=True: a trigger starts the "
                "pipeline as soon as the other one's run ends, and never holds a run back."
            )

    def _within_seconds(self) -> int:
        if isinstance(self.within, datetime.timedelta):
            return int(self.within.total_seconds())
        return self.within or 0

    def to_rule(self) -> dict[str, Any]:
        """The entry of ``dependency_rules`` that this compiles to."""
        rule: dict[str, Any] = {
            "pipeline_id": pipeline_reference(self.pipeline),
            "state": self.state,
            "mode": "trigger" if self.trigger else "gate",
        }
        if self._within_seconds():
            rule["within_seconds"] = self._within_seconds()
        if self.when_paused:
            rule["when_paused"] = True
        return rule


def pipeline_reference(pipeline: "Union[str, Pipeline]") -> str:
    """The name by which the server finds ``pipeline``."""
    reference = pipeline if isinstance(pipeline, str) else getattr(pipeline, "pipeline_id", None)
    if not isinstance(reference, str) or not reference:
        raise PipelineError(
            f"a dependency is a pipeline_id or a Pipeline, not {type(pipeline).__name__}"
        )
    return reference


def compile_dependencies(
    pipeline: str, depends_on: "list[str | Pipeline | Dependency] | None"
) -> tuple[list[str], list[dict[str, Any]]]:
    """``depends_on`` and ``dependency_rules``, the two fields of the document.

    A plain name is a gate on success. Anything else is a rule. The server uses
    one of the entries that name the same pipeline and ignores the rest, so a
    gate and a trigger on one pipeline would be only one of them.
    """
    names: list[str] = []
    rules: list[dict[str, Any]] = []
    seen: set[str] = set()
    for upstream in depends_on or []:
        if isinstance(upstream, Dependency):
            rules.append(upstream.to_rule())
            reference = rules[-1]["pipeline_id"]
        else:
            reference = pipeline_reference(upstream)
            names.append(reference)
        if reference in seen:
            raise PipelineError(
                f"Pipeline {pipeline!r} depends on {reference!r} more than once. The server uses "
                "only one of the entries, so keep the one you mean."
            )
        seen.add(reference)
    return names, rules

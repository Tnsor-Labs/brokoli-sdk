"""Mapping a node over an upstream collection (ADR-050 phase 1).

``map=Map(...)`` on ``code()``, ``source_db()``, ``source_api()``, a sink or
a ``@task`` call runs that node once per row of an upstream node, each row
its own instance with its own status, instead of once over the whole
input. It compiles to the node's ``map`` block::

    customers = source_db("Customers", query="SELECT id FROM customers", conn_id="shop")
    orders = source_db(
        "Orders",
        query="SELECT * FROM orders WHERE customer_id = ${item.id}",
        conn_id="shop",
        map=Map(over=customers, key="id", max_parallel=8),
    )

A sink writes one part of its input per item. ``group_by`` names the
columns to split it by, here one file per region::

    sink_file(
        "Per region",
        input=orders,
        path="orders/${item.region}.csv",
        map=Map(over=orders, group_by="region"),
    )

Not to be confused with the ``@map`` decorator, which applies a function
to every row inside one node: ``Map`` runs the whole node once per row.

The server decides the limits (``max_items`` and ``max_parallel`` have
operator-set defaults and ceilings) and refuses a block it cannot honour
when the pipeline is saved. A server from before mapping would ignore the
block, so deploy refuses a pipeline that maps unless the server advertises
``node-map``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Mapping, Optional, Sequence, Union

from brokoli.exceptions import PipelineError

if TYPE_CHECKING:
    from brokoli.pipeline import NodeRef

ON_ITEM_FAILURE = ("fail", "continue", "skip")

# The mappable node types whose items are parts of their input.
MAPPABLE_SINKS = frozenset({"sink_file", "sink_db", "sink_api"})


def _positive_int(name: str, value: Any) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise PipelineError(f"Map({name}=...) must be a whole number of at least 1, got {value!r}")
    return value


@dataclass(frozen=True)
class Map:
    """Run a node once per item of an upstream collection.

    Args:
        over: The node whose output rows are the items. To zip several
            collections item by item, a dict of name to node: each item is
            that position's row from each, merged, and every collection
            must have the same number of rows.
        key: The item column whose value identifies the item, so a retry
            reruns the same items and the run shows them by name. Values
            must be present and unique. Without it, items are identified
            by position.
        max_items: The most items the node may fan out into; more fail the
            node. Server default 1000.
        max_parallel: How many items run at once. Server default 4.
        on_item_failure: ``"fail"`` (the default) stops at the first failed
            item, ``"continue"`` runs every item and then fails if any did,
            ``"skip"`` leaves failed items out of the output (and still
            fails when none succeeded).
        group_by: For sinks only: the column, or columns, whose values
            split the input into items, each of which writes all of its
            rows. Without it every row is an item. Not with ``key``: the
            values are the key.
    """

    over: Union["NodeRef", Mapping[str, "NodeRef"]]
    key: Optional[str] = None
    max_items: Optional[int] = None
    max_parallel: Optional[int] = None
    on_item_failure: Optional[str] = None
    group_by: Union[str, Sequence[str], None] = None

    def __post_init__(self) -> None:
        from brokoli.pipeline import NodeRef

        over = self.over
        if isinstance(over, NodeRef):
            pass
        elif isinstance(over, Mapping):
            if not over:
                raise PipelineError("Map(over={}) needs at least one collection")
            for name, ref in over.items():
                if not isinstance(name, str) or not name:
                    raise PipelineError(
                        f"Map(over=...) collection names must be non-empty strings, got {name!r}"
                    )
                if not isinstance(ref, NodeRef):
                    raise PipelineError(
                        f"Map(over={{{name!r}: ...}}) must name an upstream node, got {type(ref).__name__}"
                    )
            object.__setattr__(self, "over", dict(over))
        else:
            raise PipelineError(
                f"Map(over=...) must be an upstream node or a dict of name to node, got {type(over).__name__}"
            )
        if self.key is not None and (not isinstance(self.key, str) or not self.key.strip()):
            raise PipelineError(f"Map(key=...) must be a column name, got {self.key!r}")
        _positive_int("max_items", self.max_items)
        _positive_int("max_parallel", self.max_parallel)
        if self.on_item_failure is not None and self.on_item_failure not in ON_ITEM_FAILURE:
            raise PipelineError(
                f"Map(on_item_failure=...) must be one of {', '.join(ON_ITEM_FAILURE)}, got {self.on_item_failure!r}"
            )
        if self.group_by is not None:
            columns = [self.group_by] if isinstance(self.group_by, str) else self.group_by
            if (
                not isinstance(columns, (list, tuple))
                or not columns
                or any(not isinstance(c, str) or not c.strip() for c in columns)
                or len(set(columns)) != len(columns)
            ):
                raise PipelineError(
                    f"Map(group_by=...) must be a column name or a list of them, each once, got {self.group_by!r}"
                )
            if self.key is not None:
                raise PipelineError(
                    "Map(...) takes key or group_by, not both: the group_by values are the key"
                )
            if not isinstance(self.group_by, str):
                object.__setattr__(self, "group_by", tuple(columns))

    def refs(self) -> list["NodeRef"]:
        """The upstream nodes the items come from, each needing an edge."""
        from brokoli.pipeline import NodeRef

        if isinstance(self.over, NodeRef):
            return [self.over]
        return list(self.over.values())  # type: ignore[union-attr]

    def to_config(self) -> dict[str, Any]:
        """The node's ``map`` block, as the IR spells it."""
        from brokoli.pipeline import NodeRef

        if isinstance(self.over, NodeRef):
            over: Any = self.over.node_id
        else:
            over = {name: ref.node_id for name, ref in self.over.items()}  # type: ignore[union-attr]
        block: dict[str, Any] = {"over": over}
        if self.key is not None:
            block["key"] = self.key
        if self.group_by is not None:
            block["group_by"] = (
                self.group_by if isinstance(self.group_by, str) else list(self.group_by)
            )
        if self.max_items is not None:
            block["max_items"] = self.max_items
        if self.max_parallel is not None:
            block["max_parallel"] = self.max_parallel
        if self.on_item_failure is not None:
            block["on_item_failure"] = self.on_item_failure
        return block


def prepare_map(
    pipeline: Any,
    config: dict[str, Any],
    spec: Optional[Map],
    node_type: str = "",
    inputs: Sequence["NodeRef"] = (),
) -> list["NodeRef"]:
    """Check ``spec`` against the pipeline and put its ``map`` block in
    ``config``, before the node is registered, and return the upstream
    nodes that need an edge to it (the server requires one from each).
    No spec, no change."""
    if spec is None:
        return []
    if not isinstance(spec, Map):
        raise PipelineError(f"map=... must be a brokoli.Map, got {type(spec).__name__}")
    if "expansion" in config:
        raise PipelineError("A node may have map or expansion, not both")
    refs = spec.refs()
    pipeline._validate_refs(refs)
    if node_type in MAPPABLE_SINKS:
        if len(refs) != 1:
            raise PipelineError(f"A sink maps over one upstream node, got {len(refs)}")
        # The server writes only the rows of the node the map is over.
        if any(ref.node_id != refs[0].node_id for ref in inputs):
            raise PipelineError(
                "A mapped sink writes the rows of Map(over=...): give the same node as its input"
            )
    elif spec.group_by is not None:
        raise PipelineError("Map(group_by=...) is for sinks; other nodes map over rows")
    config["map"] = spec.to_config()
    return refs

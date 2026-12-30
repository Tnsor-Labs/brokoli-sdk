<p align="center">
  <img src="https://raw.githubusercontent.com/Tnsor-Labs/brokoli/main/ui/public/favicon.svg" width="56" height="56" alt="Brokoli" />
</p>

<h1 align="center">Brokoli Python SDK</h1>

<p align="center">
  Define data pipelines in Python, run them visually.
</p>

<p align="center">
  <a href="https://pypi.org/project/brokoli/">
    <img src="https://img.shields.io/pypi/v/brokoli?color=10B866&labelColor=0B1114" alt="PyPI" />
  </a>
  <a href="https://github.com/Tnsor-Labs/brokoli-sdk/blob/main/LICENSE">
    <img src="https://img.shields.io/badge/license-Apache%202.0-10B866?labelColor=0B1114" alt="Apache 2.0" />
  </a>
</p>

---

See the [developer-experience roadmap](docs/developer-experience-roadmap.md)
for the current support boundaries and planned SDK/backend work.

```bash
pip install brokoli
```

## Quick Start

```python
from brokoli import Pipeline, task, source_api, quality_check, sink_file

with Pipeline("my_pipeline", schedule="0 6 * * *") as p:

    data = source_api("Fetch Data", url="https://api.example.com/data", retries=3)

    @task("Transform")
    def clean(raw):
        return [r for r in raw if r.get("status") == "active"]

    cleaned = clean(data)

    quality_check("Validate", cleaned, rules=["not_null(id)", "unique(id)", "row_count(min=1)"])

    cleaned >> sink_file("Save", path="/tmp/output.csv")
```

```bash
# Check the pipeline without deploying it
brokoli compile my_pipeline.py --check

# Deploy to Brokoli server (validates first)
brokoli deploy my_pipeline.py --server http://localhost:9900

# Pipeline appears in the visual editor instantly
```

## Core Concepts

### Pipeline

Context manager that collects nodes and edges into a DAG.

```python
with Pipeline(
    "name",
    description="...",
    schedule="0 6 * * *",          # cron expression
    sla="07:30 America/New_York",  # must finish by this time
    depends_on=["other-pipeline"], # runs only after its last run succeeded
    params={"region": "emea"},     # defaults of ${param.region}
    tags=["etl", "production"],
    catch_up=True,                 # backfill missed runs
    webhook=True,                  # enable HTTP trigger
    on_success="https://ops.example.com/hook",  # URLs the server calls
    on_failure="https://ops.example.com/hook",
    on_node_failure="https://ops.example.com/hook",
) as p:
    ...
```

`depends_on` takes the `pipeline_id` of another pipeline, or the `Pipeline`
itself. A `Dependency` says more, such as to start this pipeline when the other
one finishes:

```python
from datetime import timedelta
from brokoli import Dependency, Pipeline

Pipeline("Report", depends_on=[
    Dependency("orders", trigger=True),
    Dependency("rates", within=timedelta(hours=24)),
])
```

A dependency holds a run back until the other pipeline has succeeded. With
`trigger=True` it starts the pipeline instead, and holds nothing back. Name each
pipeline once.

A server before 0.32.0 finds an upstream only by the id it gave it, which is in
the pipeline's URL.

### Nodes

```python
# Sources
source_db("Name", query="SELECT ...", conn_id="pg", retries=3)
source_api("Name", url="https://...", headers={...}, retries=3, timeout=30)
source_file("Name", path="/data/input.csv", format="csv")
source_file("Name", path="inbound/orders_*.csv", pick="newest", after_read={"move_to": "archive/"})

# Processing
transform("Name", input, rules=["drop_null(id)", "deduplicate(email)"])
project("Name", input, {"total": add(column("amount"), column("tax"))})
filter_rows("Name", input, eq(column("status"), literal("ready")))
aggregate("Name", input, group_by=["status"], aggregations=[{"column": "total", "function": "sum", "alias": "revenue"}])
join("Name", left, right, on="id=customer_id", how="left")
quality_check("Name", input, rules=["not_null(id)", "unique(id)", "min(amount, 0)"])
contract_gate("Name", input, contract=orders_contract)
code("Name", input, script="...")
bash("Name", input, command='./refresh.sh "$DAY"', env={"DAY": "${param.day}"})

# Outputs
sink_db("Name", input, table="output", mode="append", conn_id="pg")
sink_file("Name", input, path="/tmp/out.csv", format="csv")
sink_file("Name", input, path="/tmp/out.sql", format="sql", table="t", dialect="postgres")
sink_api("Name", input, url="https://hooks.slack.com/...", method="POST")

# Integrations and flow control
migrate("Name", source_conn_id="oltp", target_conn_id="dwh", query="...", table="t")
dbt("Name", command="build", select="marts", conn_id="dwh")
notify("Name", input, notify_type="slack", webhook_url="https://hooks.slack.com/...")
wait("Name", condition="file_exists", path="/data/landing/*.csv")
condition_node("Name", expression="row_count > 0")
apply_pipelines("Name", definitions, apply="review")
call("Name", "other-pipeline", params={"day": "${run.date}"})

# Run a node that a plugin on the server provides
plugin("Name", "source_acme", stream="orders", config={"region": "emea"})
plugin("Name", "acme_refresh", kind="action", config={"conn_id": "acme"})
```

`brokoli validate` and `brokoli deploy` have the server ask the plugin about its
steps, if the plugin offers that. A step that cannot work, for example because the job
that it names does not exist, is then found before the first run. It needs server 0.36.0.

#### Reading the newest file, and moving it aside

`pick="newest"` makes the file name in `path` a pattern and reads the most
recently modified match. `after_read={"move_to": "archive/"}` moves the file to
that directory once every node of the run has succeeded, so the next run does
not read it again. Both work on the server's data directories, over SFTP and in
S3, Google Cloud Storage and Azure Blob Storage, and need server 0.29.0.

```python
source_file("Partner orders", path="inbound/orders_*.csv", conn_id="partner-sftp",
            pick="newest", after_read={"move_to": "archive/"})
```

#### Waiting without holding a slot

`wait()` parks the run until its condition holds. While parked, the run
frees its concurrency slot; the server re-checks every `poll_interval`
(default 30s) and fails the node once `timeout` (default 6h) passes. Any
input flows through unchanged.

```python
rows = source_file("Read export", path="/data/exports/orders.csv")
approved = wait("Approval landed", rows, condition="file_exists",
                path="/data/approvals/${run.date}.ok", poll_interval="5m", timeout="4h")
approved >> sink_db("Publish", table="orders", conn_id="dwh")

wait("API ready", condition="http", url="https://api.example.com/health", expect_status=200)
wait("Slice closed", condition="interval_elapsed", offset="15m")
wait("Upstream done", condition="pipeline", pipeline_id="nightly-load")
```

Durations take a Go duration string (`"90s"`, `"2h30m"`), a number of
seconds, or a `datetime.timedelta`.

#### Pipelines that make pipelines

`apply_pipelines()` creates, updates and retires pipelines to match the rows it
is given: one pipeline per customer, table or site. Each row has a `key` that
names the pipeline from one run to the next, and its definition in `pipeline`.

```python
from brokoli import Pipeline, apply_pipelines, source_db, task

with Pipeline("Shop loads", schedule="0 5 * * *") as p:
    @task
    def define(rows):
        return [
            {
                "key": shop["id"],
                "pipeline": {
                    "name": f"Load {shop['name']}",
                    "enabled": True,
                    "schedule": "0 * * * *",
                    "nodes": [
                        {"id": "get", "type": "source_api", "name": "Orders",
                         "config": {"url": shop["api_url"] + "/orders"}},
                        {"id": "put", "type": "sink_db", "name": "Save",
                         "config": {"conn_id": "warehouse", "table": f"orders_{shop['id']}"}},
                    ],
                    "edges": [{"from": "get", "to": "put"}],
                },
            }
            for shop in rows
        ]

    shops = source_db("Shops", query="SELECT id, name, api_url FROM shops", conn_id="crm")
    apply_pipelines("Apply", define(shops), apply="auto")
```

The definitions are made where the task runs. If this SDK is installed there,
the task can build each one with `Pipeline` and return its `to_json()`.

With `apply="review"`, the default, new pipelines start paused and later changes
wait as change requests. With `run_on_input_change=True`, the generator also
runs after another pipeline writes a file or table it reads. A run acts with the permissions of whoever last saved
the generator. The server's
[generators guide](https://github.com/Tnsor-Labs/brokoli/blob/main/docs/generators.md)
has the rules. Deploying needs a server that advertises `pipeline-generators`.

#### Data contracts

`contract_gate()` enforces an [actually-fine](https://github.com/Tnsor-Labs/actually-fine)
contract: cleared records flow on, quarantined records are dropped, and a
breach of a `reject` or `halt` rule fails the node after its evidence is
recorded. Pass the contract IR as a dict, or an `actually_fine.Contract`:

```python
from actually_fine import Contract, Predicate, Rule

orders_contract = Contract("orders", "1", [
    Rule("email-valid", "$.email", Predicate("format", format="email"), "quarantine"),
])
clean = contract_gate("Orders contract", input=orders, contract=orders_contract)
```

#### Shell commands

`bash()` runs a trusted command as the worker's OS user; it is not a
sandbox. Platform references such as `${param.day}` are refused inside
`command`, because a substituted value would run as shell code: put them in
`env` and quote the variable in the command, as above. The server can turn
bash nodes off (`BROKOLI_DISABLED_NODE_TYPES`), and `deploy` then refuses the
pipeline before saving it.

#### Connection pools and resource limits

Every node that reads or writes data takes `pool=`: nodes in the same pool
share that pool's concurrency limit on the server. Without it a node joins
the pool of its `conn_id`. `code()` and `bash()` take `max_memory_mb` and
`max_cpu_seconds` to cap the process.

#### Partitioned migrations

`migrate(partition=...)` splits a copy into ranges of one column that run
in parallel and retry independently:

```python
migrate("Copy events", source_conn_id="oltp", target_conn_id="dwh",
        query="SELECT * FROM events", table="events",
        mode="upsert", key_columns=["id"],
        partition={"column": "id", "strategy": "numeric",
                   "boundaries": [0, 1_000_000, 2_000_000, 3_000_000],
                   "max_parallel": 4})
```

A partitioned copy must be an upsert whose `key_columns` include the
partition column, into a table that already exists, so a retried range
cannot duplicate rows. `strategy="date"` takes RFC3339 boundaries or
timezone-aware `datetime`s.

#### Copying only what changed

`cursor_column` makes a copy incremental: after the first full copy, each run
reads the rows at or past the largest value it has seen in that column.

```python
migrate("New orders", source_conn_id="crm", target_conn_id="warehouse",
        query="SELECT * FROM orders", table="orders",
        mode="upsert", key_columns=["id"], create_table=True,
        cursor_column="updated_at")
```

It does not see deleted rows. `cdc=True` does: it follows a PostgreSQL table
through its change log. The source needs `wal_level=logical`.

```python
migrate("Follow orders", source_conn_id="shop", target_conn_id="warehouse",
        cdc=True, source_table="public.orders", table="orders",
        key_columns=["id"], create_table=True)
```

| Option | Values | What it does |
|---|---|---|
| `cursor_null_policy` | `"stop"`, `"warn"` | What to do when rows have no value in `cursor_column`. A later run never reads them |
| `drift_policy` | `"add"` (default), `"fail"`, `"ignore"` | What to do with a column that the source gained, with `create_table` |
| `delete_policy` | `"soft_delete"` | Keeps rows that left the source and marks them in `__brokoli_deleted_at` |
| `route_rejects` | `True` | Writes the rows that the target refuses to `<table>_rejects` and goes on |
| `cdc_max_batch` | a number, 10000 by default | How many changes one run applies |

These options need server 0.29.0.

When several rows of the input have the same `key_columns`, an upsert writes the last one.
`dedup_policy="first"` takes the first instead, and `"fail"` stops the run before anything
is written. It is an option of `sink_db` too, and needs server 0.34.2.

Every node-producing API accepts `node_key=` for explicit logical identity:

```python
orders = source_db("Daily Orders", query="SELECT ...", node_key="orders-source")
```

Keys are used exactly as IDs and must match
`^[a-z][a-z0-9_-]{0,63}$`; invalid or duplicate keys fail pipeline
construction. Without a key, IDs are deterministic within each pipeline:
the canonical display-name base plus a per-base counter, such as
`daily_orders_1` and `daily_orders_2`. Adding another node with the same
canonical name can therefore renumber later same-name nodes; use explicit
keys where identity must survive reordering or display-name changes.

**Migration:** releases before deterministic identity generated random node
IDs. The first deployment after upgrading will replace those old IDs once;
assign `node_key` to important nodes before that deployment if downstream
history or references need a deliberate stable identity.

### @task — Python Functions as Nodes

Real Python functions with full IDE support. Source code is extracted at deploy time.

```python
@task("Compute Features", retries=2, timeout=120)
def compute(df):
    import pandas as pd
    df = pd.DataFrame(df)
    df["score"] = df["revenue"] * 0.3 + df["usage"] * 0.7
    return df.to_dict("records")

result = compute(input_data)
```

- Functions receive `rows` (list of dicts) from upstream node
- Return a list of dicts (rows), a DataFrame of pandas or polars, or a `pyarrow.Table`
- Imports inside functions are fine — only needed on the server, not at deploy time
- Full pytest support — test functions locally before deploying

#### Tables: a whole input at once

With `pyarrow.Table` as the annotation of its first parameter, a task gets its
input as one table. A task that computes with whole columns is many times faster
on one, and uses much less memory:

```python
import pyarrow as pa
import pyarrow.compute as pc

@task
def totals(orders: pa.Table) -> pa.Table:
    total = pc.multiply(orders["amount"], orders["quantity"])
    return orders.append_column("total", total)
```

- `pyarrow` has to be installed where the task runs. To deploy, it does not:
  `import pyarrow as pa` may be under `if TYPE_CHECKING:`.
- `pl.from_arrow(orders)` and `orders.to_pandas()` make a data frame of it, and
  the task may return that data frame.
- It needs a server that advertises the `task-tables-v1` execution feature. A
  deploy to an older one is refused.
- `package="bundle"` cannot take a table, since only the standard library can be
  imported in a bundle.

#### Several inputs and outputs

A task may return more than one result. Name the outputs, and return a dict with
a value for each. Every output is then a step of its own to connect:

```python
from brokoli import Pipeline, sink_db, source_db, task

with Pipeline("Payments") as p:
    payments = source_db("Payments", query="SELECT * FROM payments", conn_id="shop")

    @task(outputs=["orders", "refunds"])
    def split(rows):
        return {
            "orders": [r for r in rows if r["amount"] >= 0],
            "refunds": [r for r in rows if r["amount"] < 0],
        }

    @task
    def report(paid, returned):
        return [{"paid": len(paid), "returned": len(returned)}]

    parts = split(payments)
    parts["refunds"] >> sink_db("Refunds", conn_id="warehouse", table="refunds")
    report(paid=parts["orders"], returned=parts["refunds"]) >> sink_db(
        "Report", conn_id="warehouse", table="daily_report"
    )
```

- `orders, refunds = split(payments)` does the same as `parts["orders"]`.
- A task with several inputs takes one for each argument, in their order or by
  name: `report(orders, returned=refunds)`. A task with one argument gets the
  rows of one step only, also when you call it with two.
- `outputs` may be a dict with a type for each name. The server checks what the
  task returns against it, and the run fails with the name of the output and of
  the field that is wrong:

  ```python
  @task(outputs={"orders": list[Order], "count": int, "archive": bytes, "rejected": Optional[list]})
  ```

  `list` or `list[Row]` is for rows, where `Row` is a dataclass or a
  `TypedDict`; `bytes` for a file; and `int`, `str`, `float`, `bool` and the
  like for one value. A value goes into an argument of another task,
  which gets it as it is: `check(parts["count"])`. So does a file, as a dict that
  says where the file is. A step such as a sink takes rows only.
- The task has to return every output. It may leave out one whose type is
  `Optional[...]`, or return `None` for it, and what follows gets no rows, or
  `None` for a value.
- A mapped task, and a task in a `group`, has one result.
- It needs a server that advertises the `task-ports-v1` execution feature. A
  deploy to an older one is refused.

A task with named outputs, or with several inputs, is deployed as a `task` node
rather than a `code` node: a bundle that runs in a process of its own.
`@task(node="task")` does that for a task with one input and one output too, and
needs only `task-runtime-v1` and `task-bundle-v2`. The rows are the same either
way. What a `code` node has and a `task` node does not are the names that the
server gives to a script, such as `emit`.

#### Module context — constants, helpers, and imports

By default (`package="auto"`), a task's deployed source isn't just its
isolated function body — any module-level constant or same-module helper
function it references is auto-detected (by inspecting the function's
bytecode) and included, and any module-level import it needs is re-emitted
too:

```python
API_BASE = "https://api.example.com"   # module-level constant

def _normalize(row, base):             # module-level helper
    row["base"] = base
    return row

@task
def clean(rows):
    return [_normalize(r, API_BASE) for r in rows]
```

`clean`'s deployed package includes `API_BASE`, `_normalize`, and `clean`
itself. If a task references something that can't be safely auto-included
this way — an imported class instance, a bound method, or any other object
that isn't JSON-serializable data, a same-module function, or an imported
name — pipeline construction fails **locally**, naming exactly what's
missing, instead of deploying something that only breaks once it runs
remotely.

For cases auto-detection can't handle, such as a task that uses an object
made at module level, pass `package="module"` to skip auto-detection and
deploy the task's entire containing module instead. This is broader and
heavier than the default, because unrelated top-level code ships too, so treat
it as an escape hatch and not as the default choice:

```python
import re

from brokoli import Pipeline, source_db, task

CODE = re.compile(r"[A-Z]{2}-\d+")

with Pipeline("Orders") as p:
    orders = source_db("Orders", query="SELECT * FROM orders", conn_id="shop")

    @task(package="module")
    def clean(rows):
        return [r for r in rows if CODE.fullmatch(r["code"])]

    clean(orders)
```

The server does not have the `brokoli` package and does not need it. What
defines the pipeline is left out of the module: the imports of `brokoli`, its
decorators, `with Pipeline(...)` around the tasks, every top-level statement
that uses one of them, and a block under `if __name__ == "__main__":`. A task
that needs one of these when it runs is refused when the pipeline is built. The
same goes for `package="bundle"`. `TaskResult` is carried along with any task
that uses it.

> Deploying a task with a custom Python `runtime=`/`requirements=` or a
> container `image=` isn't supported yet — both need backend runtime/image
> dispatch that doesn't exist yet.

### Conditional branching

Use a runtime-supported condition expression and label each outgoing branch
explicitly. Conditional pipelines emit IR 2.1; ordinary pipelines remain on
IR 2.0.

```python
gate = condition_node("Has rows?", expression="row_count > 100", input=data)
gate.when(sink_db("Production", table="output", conn_id="prod"))
gate.otherwise(sink_file("Quarantine", path="/tmp/quarantine.csv"))
```

`@condition` predicates are rejected until the runtime IR can distinguish a
predicate result from the unchanged branch payload. Nested conditional routing
is also rejected instead of compiling an ambiguous graph.

### Operators — Chaining & Fan-out

```python
# Sequential
a >> b >> c

# Fan-out (one source, multiple destinations)
source >> [sink_db(...), sink_file(...), sink_api(...)]

# Fan-in (multiple sources converge)
a = source_db("A", ...)
b = source_db("B", ...)
joined = join("Merge", a, b, on="id")

# Fan-out then fan-in
source >> [branch_a, branch_b] >> merge >> output
```

### Typed References & Dynamic Expansion

> **What runs today:** `map=Map(...)`, `.expand()` and `union()` run on
> the server. `DatasetRef.map()` / `.filter()` are IR only, with no backend
> support yet (see the table at the end of this section).

Node-building functions return one of five typed references (all are
`NodeRef` subclasses, so `>>`, fan-out/fan-in, and everything else above
keeps working unchanged):

- **`DatasetRef`** — a tabular dataset (rows). Returned by `source_db`,
  `source_file`, `source_api(..., response="dataset")` (the default),
  `transform`, `join`, `migrate`, `dbt`.
- **`ScalarRef`** — a single value. Returned by
  `source_api(..., response="scalar")`.
- **`ArtifactRef`** — an opaque file/binary blob. Returned by
  `source_api(..., response="artifact")`.
- **`CollectionRef`** — a dynamic collection of items whose size isn't
  known until the pipeline runs (e.g. one entry per file/page). Not
  returned by any built-in source yet — only produced by
  `@task.expand()` below.
- **`ConditionRef`** — a condition node with `.when()` and `.otherwise()`
  methods for explicit true/false routing.

Sinks, `quality_check`, `code`, and `notify` keep returning a plain
`NodeRef` — their output shape is either a
side-effect/gate or genuinely ambiguous (a `code` node can produce
anything), so they aren't force-fit into one of the typed kinds.

#### `map=Map(...)` — run a node once per item

`code()`, `source_db()`, `source_api()`, the sinks and a `@task` call take
`map=Map(over=...)`. The node then runs once per row of `over` instead of
once over its whole input: each row is its own item, with its own status,
items run in parallel, and the node's output is every item's output
combined. It compiles to the node's `map` block (ADR-050).

```python
from brokoli import Map, Pipeline, source_db, task

with Pipeline("Orders per customer") as p:
    customers = source_db("Customers", query="SELECT id, region FROM customers", conn_id="shop")

    # One query per customer; ${item.id} is bound as a query parameter.
    orders = source_db(
        "Orders",
        query="SELECT * FROM orders WHERE customer_id = ${item.id}",
        conn_id="shop",
        map=Map(over=customers, key="id", max_parallel=8),
    )

    @task("Score")
    def score(rows):
        customer = rows[0]  # one item per run
        return [{"id": customer["id"], "score": len(customer["region"])}]

    scored = score(customers, map=Map(over=customers, key="id", on_item_failure="continue"))
```

| `Map(...)` | Meaning |
|---|---|
| `over` | The node whose rows are the items. A dict of name to node zips several collections item by item: `Map(over={"file": files, "schema": schemas})`. |
| `key` | The column that identifies each item, so retries and the run's item list use it. Values must be present and unique. Without it, items are numbered by position. |
| `max_items` | The most items the node may fan out into; more fail the node. Server default 1000. |
| `max_parallel` | How many items run at once. Server default 4. |
| `group_by` | For sinks: the column, or list of columns, whose values split the input into items. Not with `key`. |
| `on_item_failure` | `"fail"` (default) stops at the first failed item; `"continue"` runs all, then fails if any failed; `"skip"` leaves failed items out of the output. |

In a mapped `code()` node or `@task`, `rows` holds exactly one row, the
item. In a mapped `source_db()` query or `source_api()` request,
`${item.column}` is replaced by the item's value: in SQL as a bound
parameter, never pasted into the SQL text.

A mapped sink writes its input in parts, one per value of `group_by`, or one
per row without it. `over` is the sink's own input:

```python
    sink_file(
        "Per region",
        input=orders,
        path="orders/${item.region}.csv",
        map=Map(over=orders, group_by="region"),
    )
```

`sink_file` needs an item value in `path`. `sink_api` takes them in the URL,
header values and the body. `sink_db` takes none, and must be an upsert without
`create_table` or `truncate`. Mapped sinks need server 0.29.0.

Not to be confused with `@map`, which applies a function to each row
inside one node: `Map` runs the whole node once per row, as its own
instance. A `@task(package="bundle")` maps too, on servers that advertise
`node-map`.

`brokoli deploy` refuses a pipeline that maps unless the server lists
`node-map` in `/api/capabilities`, and refuses a `map` on a node type the
server's `map_node_types` does not include: a server from before mapping
would ignore the block and run the node once over everything.

#### `.expand()` — dynamic fan-out

`parse.expand(file=files)` is shorthand for calling the task with
`map=Map(over={"file": files})`: one item per row of `files`, several
keyword collections zipped item by item. It takes the same settings,
`key="column"`, `max_items`, `max_parallel` and `on_item_failure`, and
returns a `CollectionRef` of the combined per-item outputs.

```python
@task("Parse File")
def parse(rows):
    ...

parsed = parse.expand(file=files, key="path", max_parallel=8, node_key="parse-files")
```

`key=` names an item column; `node_key=` is the logical node's identity in
the compiled graph. Until this release `.expand()` compiled to an
`expansion` block, which servers still run as they did: one item at a
time on the local server, by position, stopping at the first failure. It
now compiles to `map`, so items run in parallel (the server's default,
unless `max_parallel` says otherwise) and the server must advertise
`node-map`. A `key=` callable, which no server ever ran, is ignored with a
`DeprecationWarning`.

For backward compatibility, a task parameter literally named `node_key`
still works: `parse.expand(node_key=files, other=metadata)` treats a
`CollectionRef` value as an expansion input and uses the decorator/default
logical identity.

#### `union()` / `.collect(mode="union")` — combine into one dataset

Both compile to the same `union` IR node (capabilities `compute`,
`dataset-output`) — a dedicated dataset-manifest-combination node, not a
chain of individual merge edges:

```python
from brokoli import union

# Explicit refs known at authoring time
combined = union("Combine Pages", page_a, page_b, page_c)

# Equivalent, for a single upstream dynamic collection:
combined = parsed.collect(mode="union")
```

#### `DatasetRef.map()` / `.filter()` vs. `@map` / `@filter`

Two similar-looking styles exist on purpose, for different jobs — pick
based on whether you want something that actually runs today:

| | `@map` / `@filter` decorators | `DatasetRef.map()` / `.filter()` |
|---|---|---|
| Executes today? | **Yes** — generates a runnable script, registers a `code` node | **No** — IR only; the function is recorded as a name reference |
| Operates on | The whole node output at once (a list of row dicts) | Conceptually, one partition at a time (RFC §12.1) |
| Node type | `code` | `dataset_map` / `dataset_filter` |

```python
@map("Enrich")            # runs today, whole-output
def enrich(row): ...

data.map(enrich_partition)  # IR-only, per-partition (no backend support yet)
```

Use `@map`/`@filter` for anything you need to actually run right now. Use
`DatasetRef.map()`/`.filter()` only when you're deliberately describing a
future per-partition transform ahead of backend support.

### Quality Rules

String-based quality rules — no boilerplate:

```python
quality_check("Validate", data, rules=[
    "not_null(email)",              # column must not have nulls
    "unique(id)",                   # all values unique
    "min(amount, 0)",               # minimum value
    "max(amount, 1000000)",         # maximum value
    "range(score, 0, 100)",         # value range
    "row_count(min=100)",           # minimum row count
    "row_count(min=1, max=10000)",  # row count range
    "regex(email, .*@.*\\..*)",     # regex pattern match
    "freshness(updated_at, max_hours=24)", # data freshness
])
```

## Projects

A repository with many pipelines, across workspaces, is a project: a
`brokoli.yaml` with `version: 1` and one folder per pipeline.

```bash
brokoli init acme --workspace analytics      # layout, brokoli.yaml, CI workflow
brokoli new pipeline orders-daily            # workspaces/analytics/pipelines/orders-daily/pipeline.py
brokoli validate                             # every pipeline in the project
brokoli compile --project --out build        # IR, task bundles, manifest of digests
brokoli plan --env prod                      # what a deploy would add or change, per workspace
```

See [docs/projects.md](docs/projects.md) for the layout rules, the
`brokoli.yaml` reference and CI.

## CLI

```bash
# Deploy pipeline to server (validates before pushing)
brokoli deploy pipeline.py --server http://localhost:9900 --api-key $API_KEY

# Deploy all pipelines in a directory
brokoli deploy pipelines/ --server http://localhost:9900

# Deploy again whenever a file is saved
brokoli deploy pipeline.py --server http://localhost:9900 --watch

# Validate without deploying
brokoli validate pipeline.py --server http://localhost:9900

# Export pipeline as JSON (no server needed)
brokoli export pipeline.py -o pipeline.json

# Write a canonical normalized JSON comparison snapshot
brokoli compile pipeline.py --normalized > pipeline.snapshot.json

# Validate and normalize locally without printing IR or calling the server
brokoli compile pipeline.py --check

# Compare local pipeline semantics with deployed definitions
brokoli diff pipeline.py --server http://localhost:9900 --api-key $API_KEY

# Skip validation (not recommended)
brokoli deploy pipeline.py --skip-validation

# Trusted legacy servers without GET /api/capabilities only
brokoli deploy pipeline.py --allow-legacy-server
```

`--watch` looks at the `.py`, `.sql`, `.yaml` and `.yml` files next to the
pipeline and below, so saving a helper that it imports deploys it again too. In
a directory, only the pipeline files that you saved are deployed. A file with an
error prints it, and the watch goes on.

`deploy` and `validate` verify the target server's supported pipeline IR
versions before ordinary validation or persistence. Compatibility failures
block by default, including when `--skip-validation` is used. The
`--allow-legacy-server` escape hatch only permits a trusted server whose
capability endpoint is unavailable; it cannot override a version mismatch
reported by a reachable server.

Normalized snapshots are stable comparison artifacts, not deployment payloads.
They omit server metadata and layout and normalize only semantically unordered
values or equivalent defaults. Node, capability, tag, and `depends_on` order is
normalized; edge order is preserved because it can define input order.
`--normalized` always emits JSON and overrides the compile format; multiple
pipelines are emitted as one JSON array. Use the
ordinary deploy/export paths for wire output. Assign explicit `node_key` values
to important nodes for durable snapshots, especially where same-name node
insertion could renumber generated IDs.

`compile`, `diff`, and other file-based commands import pipeline modules.
Imports still execute module top-level code and its side effects.

### Validation

The SDK validates before deploying:

- Missing required fields (query, url, path, table, conn_id)
- Empty code nodes
- Missing quality check rules
- Missing join keys
- Disconnected nodes
- Referenced connections that don't exist on the server

```
$ brokoli deploy pipeline.py
  Validating Revenue Pipeline...
  ✗ [ERROR] Write to DWH: Connection 'dwh_postgres' does not exist on the server
  Deploy BLOCKED — fix 1 error(s) above
```

### Authentication

```bash
# Via CLI flag
brokoli deploy pipeline.py --api-key eyJhbG...

# Via environment variable
export BROKOLI_TOKEN=eyJhbG...
brokoli deploy pipeline.py
```

### Workspaces

On a server with more than one workspace, every command and client call
can target one. Without it, the server uses your default workspace.

```bash
brokoli deploy pipeline.py --workspace analytics
export BROKOLI_WORKSPACE=analytics      # or set it for every command
```

A named environment in `brokoli.yaml` can carry one too:

```yaml
environments:
  prod: { server: https://brokoli.example, token_env: BROKOLI_PROD_TOKEN, workspace: analytics }
```

`--workspace` wins over `BROKOLI_WORKSPACE`, which wins over the
environment's `workspace`. It is sent as `X-Workspace-ID`; a single-tenant
server ignores it.

### AI agents (MCP)

A Brokoli server serves the [Model Context Protocol](https://modelcontextprotocol.io)
at `/api/mcp`, so an AI agent can read pipelines, runs, logs and lineage,
explain a failed run, validate a definition, and propose changes that a
person applies. A client that connects to remote MCP servers points at
`https://<server>/api/mcp` with a bearer token. A client that only starts
local processes runs `brokoli mcp`, which relays the server's endpoint on
stdio with the same credentials as every other command:

```bash
brokoli auth --server https://brokoli.example     # once, in the browser
```

```json
{
  "mcpServers": {
    "brokoli": { "command": "brokoli", "args": ["mcp", "--server", "https://brokoli.example"] }
  }
}
```

`brokoli mcp` says on standard error whom it acts as (`serving
https://brokoli.example as ada`); standard output carries only the
protocol. The tools, and every check on what the caller may do, are the
server's: give an agent a token of its own (an agent identity) rather than
yours where the server has them.

## Programmatic client

`Client` does from Python what the CLI does from a shell:

```python
from brokoli import Client

client = Client.from_env("https://brokoli.example")   # BROKOLI_TOKEN, BROKOLI_WORKSPACE
client.deploy(pipeline)

run = client.run("orders", params={"day": "2026-10-14"})   # what ${param.day} reads
run = client.run("orders", parameters={"days": 7})         # what the pipeline declares
detail = run.wait(timeout=600)                         # raises RunFailed with raise_on_failure=True

if detail["status"] == "failed":
    retry = run.resume()                               # a new run, from the first failed node
    retry = run.resume(from_node="load")               # or from a chosen node onward

client.dry_run("orders")                               # up to 10 rows per node, no run recorded
client.backfill("orders", "2026-10-01", "2026-10-07")  # one run per scheduled interval
```

A `dry_run` runs the nodes that read or compute, against their real
connections, and holds back those that write. `backfill` takes bare dates as whole days (end inclusive) or
timezone-aware `datetime`s / RFC3339 strings as exact instants; the server
refuses a backfill whose pipeline never references the interval, since
every run would do the same work, unless you pass `force=True`.

### Connections and variables

A script can create what your pipelines use, so a new environment does not
start with clicking:

```python
import os

client.save_connection(                                # creates or replaces
    "warehouse", "postgres",
    host="db.example.com", port=5432, schema="analytics",
    login="etl", password=os.environ["WAREHOUSE_PASSWORD"],
    extra={"sslmode": "require"}, max_concurrent=4,
)
client.test_connection("warehouse")                    # {"success": True, "message": ...}

client.set_variable("region", "emea")                  # what ${var.region} reads
client.set_variable("api_key", os.environ["API_KEY"], type="secret")
```

`extra` holds the settings of the connection's type. Replacing a connection
without `password` keeps the stored one.

## References

The server replaces a `${...}` reference in a node's config when the node runs:

```python
source_db("Extract", conn_id="shop",
          query="SELECT * FROM orders WHERE day = '${interval.start|date:YYYY-MM-DD}'")
source_api("Fetch", url="https://api.example.com/data?since=${param.since}",
           headers={"Authorization": "Bearer ${secret.api_key}"})
sink_file("Save", path="/data/output_${run.date}.csv")
```

| Reference | Value |
|----------|-------------|
| `${param.key}` | A parameter of the run |
| `${var.key}` | A variable of the workspace |
| `${secret.key}` | The server's environment variable `BROKOLI_SECRET_KEY` |
| `${env.NAME}` | Another environment variable, if the server allows it |
| `${run.date}` | The day the run started, `YYYY-MM-DD` |
| `${run.id}`, `${run.started_at}` | The run's id, and when it started |
| `${interval.start}`, `${interval.end}` | The interval that a scheduled run or a backfill covers |

## Examples

See [`examples/`](examples/) for runnable and architecture-reference pipelines:

| Example | Use Case |
|---------|----------|
| [Hello World](examples/01_hello_world.py) | Public API enrichment and CSV export |
| [API to Database](examples/02_api_to_database.py) | REST ingestion, validation, and warehouse load |
| [Join and Quality](examples/03_join_and_quality.py) | Multi-source join, quality gate, and fan-out |
| [dbt with Alerts](examples/04_dbt_with_alerts.py) | dbt orchestration with conditional notifications |
| [Custom Sensor Pipeline](examples/05_sensor_custom_pipeline.py) | Decorator-only ingestion with a file sensor |

## How It Works

1. You write Python pipelines using the SDK
2. `brokoli deploy` extracts function source code via `inspect.getsource()`
3. The SDK generates Brokoli pipeline JSON with auto-computed visual layout
4. Validates all nodes, edges, and server connections
5. Pushes to the Brokoli server via API
6. Pipeline appears in the visual editor — editable in both code and UI

```
Python SDK          Brokoli Server          Visual Editor
┌──────────┐       ┌──────────────┐       ┌──────────────┐
│ @task    │       │              │       │              │
│ condition │──────▶│  Pipeline    │──────▶│  Drag & Drop │
│ >>       │deploy │  Engine      │render │  Canvas      │
│ quality_ │       │  + Profiling │       │  + Preview   │
│ check()  │       │  + Alerts    │       │  + Profiling │
└──────────┘       └──────────────┘       └──────────────┘
```

## Requirements

- Python 3.9+
- Brokoli server running (for deploy)
- Runtime dependency: `pyyaml` (only required for YAML output)

### Backend contract tests

The opt-in integration suite runs against the real backend process rather than
a Python test double:

```bash
BROKOLI_BACKEND_COMMAND='./broked serve --db /tmp/brokoli.db' \
BROKOLI_BACKEND_URL=http://127.0.0.1:8080 \
pytest -q tests/integration
```

The command must start a backend exposing `GET /health`. CI builds and runs a
pinned core backend for this suite on every change.

## License

Apache 2.0

## Code of Conduct

Please read our [Code of Conduct](CODE_OF_CONDUCT.md), which describes our
community standards and how to report a concern.

## Security

Please do not report security vulnerabilities through public issues. See [SECURITY.md](SECURITY.md) for how to report one privately.



# Changelog

All notable changes to the Brokoli Python SDK are documented here. The
format is loosely [Keep a Changelog](https://keepachangelog.com/); the
project is pre-1.0, so a breaking change can land in a minor release —
those are called out explicitly.

## Unreleased

## 0.16.0 - 2026-12-31

### Added

- **`Pipeline(overlap=...)`** says what a new run does while another one of the
  same pipeline has not ended: start as well (`"allow"`, the default), `"wait"`
  for it, or `"skip"` the new run. A deploy to a server that does not know the
  setting is refused, because the runs would overlap there. `brokoli propose`
  writes a change of it into the pipeline file.
- **A task can have several outputs and several inputs.** `@task(outputs=["orders", "refunds"])`
  returns a dict with a value for each, and `parts["refunds"]` connects one of them. `outputs` may
  also give a type for each name: rows, a file, or one value. `report(paid=..., returned=...)`
  gives each input to the argument of that name. Needs server 0.37.0;
  a deploy to an older one is refused.
- **`@task(node="task")`** deploys a task as a `task` node, which runs in a process of its own and
  whose interface the server checks, on servers that advertise `task-bundle-v2`. Tasks that use
  none of this compile as before.
- **`call(..., retries=2)`** runs the other pipeline again when its run fails, with `retry_backoff` and
  `retry_delay` as on the other steps. Needs server 0.37.0: an older one looks at the failed run again.

### Fixed

- **A task that takes no rows runs.** `@task def fetch(): ...` deployed, and failed at its first run with
  "takes 0 positional arguments but 1 was given". `@task def fetch(day: str = "2026-01-01")` with no input got
  an empty list as `day`; it is a parameter of the run now. A task that is given an input gets it as before,
  and the script of every task that ran stays the same.
- **No warning for `list[dict]`** as the type of a second input. It says as little as `dict` or `list`, which
  never gave one.
- **`BackendProcess` no longer stops the backend it tests.** Nobody read what the backend printed, so
  one that printed more than a pipe holds stood still, and the tests with it.

### Changed

- **Steps that stand alone.** A `bash()` or `dbt()` step and a plugin step of the
  kind `action` need no edge when a pipeline has other steps, so two jobs that
  have nothing to do with each other can share a schedule. Needs server 0.37.0; an
  older one refuses the deploy. A step that does need an edge is reported once,
  as an error, and no longer a second time as a warning.
- **`interface=` has to fit the type hints.** An interface written by hand replaces what the hints say.
  When both describe the same rows and disagree, such as `id` as text next to `id: int`, the task is
  refused with the field that differs. An interface may leave out `contract`, `inputs` or `outputs`,
  which then come from the function.

## 0.15.0 - 2026-12-29

### Added

- **`sink_file(part_size_mb=...)`** sets the size of the parts in which a file goes
  up to S3 or Azure, for a file of more than 156 GiB on S3 or 781 GiB on Azure.
  Needs server 0.34.2.
- **`dedup_policy` for `sink_db` and `migrate`** says which row an upsert writes when several
  rows of the input have the same key: the `"latest"` (default), the `"first"`, or `"fail"`
  to stop the run. Needs server 0.34.2.
- **`plugin(kind="action")`** for a node type of a plugin that does something, with or
  without an input, so a pipeline can start with one. Needs server 0.34.2.
- **A task can take its rows as one table.** With `pyarrow.Table` as the annotation of its first
  parameter, a `@task` gets a table instead of a list of dicts, which is about 15 times faster for one
  that computes with columns. It may return a table of pyarrow, polars or pandas. A returned
  `pyarrow.Table` or polars frame also works on an older server, as rows. Taking one needs server
  0.36.0.
- **A step of a plugin is validated before it runs.** `brokoli validate`, `brokoli deploy` and
  `Client.deploy` have the server validate a pipeline that uses a plugin. From 0.36.0 on, the
  server asks the plugin, which may know that a job does not exist or that an argument is wrong.
  A deploy stops then, unless it has `--skip-validation`.

## 0.14.0 - 2026-12-26

### Added

- **`brokoli deploy --watch`** stays running and deploys again whenever a file is
  saved, also a helper module or an SQL file that the pipeline uses. An error is
  printed and does not end the watch. It takes the place of the server's own
  `brokoli dev`, which never sent a change to the server.
- **A task in the pipeline file can be deployed with its whole module.**
  `@task(package="module")` failed at run time there, because the module started
  with an import of `brokoli`, which the server does not have, and
  `package="bundle"` was refused for the same reason. What defines the pipeline
  is now left out of the deployed module. A task that needs a part of it when it
  runs is refused when the pipeline is built.

### Changed

- **Naming a pipeline twice in `depends_on` is refused**, also once by its name
  and once in a `Dependency`. The server uses only one of the entries, so
  `["orders", Dependency("orders", trigger=True)]` started the pipeline after
  `orders` and did not hold it back.
- **`Dependency(trigger=True, within=...)` is refused.** The server reads the time
  limit of a gate only. The description of `trigger` said that it "also" starts
  the pipeline, but a trigger never holds a run back.

### Fixed

- **A task that returns a `TaskResult` runs.** It needed the `brokoli` package on
  the server, and nothing said so before the run failed. The class is deployed
  with the task now. It also takes the rows a task was given when there are
  10,000 of them or more, which it refused as "not a list".
- **On Python 3.9, `package="bundle"` refuses a module that is not part of the
  project**, as on every later version. An installed package was taken for a part
  of the standard library, and the task failed on the server.
- **A group can start with a condition that routes branches.** It was refused as a
  condition without an input. The first node of a group reads the item, and the
  server runs such a group. #164.

## 0.13.0 - 2026-12-24

### Added

- **`migrate` copies only what changed.** `cursor_column` makes a copy
  incremental, and `cdc=True` follows a PostgreSQL table through its change log,
  deletes included. `drift_policy`, `delete_policy`, `cursor_null_policy`,
  `route_rejects` and `cdc_max_batch` are parameters too. They could only be set
  by editing the pipeline document. Combinations that the server cannot run are
  refused before the deploy, and so is a server older than 0.29.0.
- **`run` sends the parameters a pipeline declares**: `client.run("orders",
  parameters={"days": 7})` and `brokoli run orders --parameter days=7`. Only
  the text `params` of `${param.name}` could be sent, so a pipeline that
  declares a parameter without a default could not be started from the SDK.
- **`call()` runs another pipeline as a step** and continues when it has
  succeeded: `call("Load orders", "load-orders", params={"day": "${run.date}"})`.
  With server 0.32, calls can follow one another: `call(...) >> call(...)`.
- **Connections and variables on the client.** `save_connection()` creates or
  replaces one, `test_connection()` connects with it from the server, and
  `set_variable()` sets what `${var.name}` reads. Each has its list and delete,
  and its twin on `AsyncClient`.
- **Dependencies with rules.** `depends_on` also takes a `Pipeline`, and a
  `Dependency`, which can start the pipeline (`trigger=True`, and
  `when_paused=True` for one that is not enabled), wait for a run that failed, or
  limit how old the run may be (`within=`). Naming an upstream by its
  `pipeline_id` needs server 0.32.0.
- **`Pipeline(params=...)`** sets the defaults of `${param.name}`, and
  `Pipeline(enabled=False)` deploys a pipeline paused.
- **`plugin()` uses a node type that a plugin provides.** The deploy check refused
  such types as unknown to the server.
- **`Client.enable_pipeline()`, `disable_pipeline()` and `request()`**, the last one
  for the API calls without a method of their own.
- **`Pipeline(on_node_failure=...)`** calls a URL each time a node fails.
- **`sink_file(format="sql")` takes `table`, `dialect`, `create_table` and
  `batch_size`.** The server read them, and the SDK had no parameter for them.
- **A warning when a file's extension and `format` disagree.**
  `sink_file("Out", path="out.json")` writes CSV, because `format` is `"csv"`
  unless you set it.

- **Parameters can be dates, decimals and large numbers.** `client.run("orders",
  parameters={"since": date(2026, 12, 1), "limit": Decimal("9.99")})` sends a
  `date`, `datetime`, `timedelta`, `Decimal`, `bytes` or a whole number past 2^53
  as the server expects it. The same types work as the default of a `@task`
  argument, and the task receives them as Python values, not as text or as the
  object they travel in.

### Fixed

- **Transform rules are checked before the deploy.** `brokoli validate` accepted
  a rule that the server does not have, such as `select_columns` or a rule given
  as a string, and a rule without what it needs. The server refused the pipeline.
- **A `@task` with types in its signature runs.** `def clean(rows: list[Order])`
  was deployed and then failed with `name 'Order' is not defined`, unless the
  server had Python 3.14. The same was true of a default that uses a name of the
  module, such as `limit=MAX_ROWS`: that name is now part of the task, or the
  pipeline is refused with the reason when it cannot be.

- **The README's examples work.** It taught `{{ ds }}` references, which the
  server does not replace (`${run.date}` is the one it does), functions as
  hooks, which the SDK refuses, and a `wait` in front of a source.

- **The checks before a deploy agree with the server.** `dbt` accepts `ls`, and refuses
  `debug` and `clean`, which the server does not run. A `timeout` of zero on a
  task is refused. A `${...}` reference is accepted for a connection and for
  options such as `format`. The connections of `migrate` and of the steps in a
  group are looked up too. The warning about a pipeline without a source says
  what to do.

- **The command line reads `BROKOLI_SERVER`**, as `Client.from_env()` always
  has. Without `--server` or `--env` it went to the hosted platform and sent
  the token there, whatever the variable said. An `--env` whose configuration
  names no server is now an error for the same reason.

- **A `@task` may return its input again.** `return rows` failed in 0.12.0 with
  `task returned _LazyRows, which is not rows` when the input was large enough
  to be read from disk, which is the case after `source_db`, a CSV
  `source_file` and `transform`. So did `{"columns": ..., "rows": rows}`. Both
  work, without loading the rows into memory, and a column added in a loop over
  `rows` is in the output. Deploy the pipeline again to pick up the fix.

- **`group(...)` can be deployed.** Deploy refused it with `this server does not
  know the group node type`, whatever the server's version: servers announce
  groups as a feature, not as a node type. The types of the nodes inside a group
  are now checked too.

## 0.12.0 - 2026-12-23

### Added

- **Pipelines that make pipelines.** `apply_pipelines("Apply", rows)` creates,
  updates and retires pipelines to match the definitions in its input, one row
  per pipeline with a stable `key`. Deploy refuses a server that does not
  advertise `pipeline-generators`, which is new in 0.30.0. With
  `run_on_input_change=True` the generator also runs after another pipeline
  writes a file or table it reads.

- **Deploys no longer race.** Against a server that advertises
  `pipeline_upsert`, `Client.deploy` creates or replaces the pipeline with one
  request instead of listing every pipeline first, and `brokoli deploy` creates
  through the same endpoint, so a pipeline somebody else deployed in the meantime
  is replaced instead of failing. The command still looks first, because it
  refuses a name that belongs to another `pipeline_id`. Older servers are
  deployed to as before.

- **Read the newest file, and move it aside.** `source_file` takes
  `pick="newest"`, which makes the file name in `path` a pattern, and
  `after_read={"move_to": "archive/"}`, which moves the file once the whole run
  has succeeded. Deploy refuses a server older than 0.29.0, which would ignore
  both.

- **Map a sink.** `sink_file`, `sink_api` and `sink_db` take `map=Map(...)`, and
  `Map` takes `group_by`: each distinct value writes its own rows, such as one
  file per region with `path="orders/${item.region}.csv"`. Validation refuses
  what the server would, such as a path that is the same for every item or a
  mapped `sink_db` that is not an upsert. Needs server 0.29.0.

- **`group(...)`: map a whole subgraph over a collection.** A new context
  manager builds a named subgraph that runs once per item of the collection
  its `map` ranges over (ADR-050 phase 2, IR 2.3). Nodes created in its body
  are the group's subgraph; the reference the `with` binds is an ordinary
  node downstream:

  ```python
  with group("Per table", map=Map(over=tables, key="table_name"),
             collect="union") as per_table:
      read = code("Read one table", script="...")
      transform("Shape", input=read, rules=[])
  sink_db("Write all", input=per_table, table="all_tables", conn_id="warehouse")
  ```

  `collect` says how the per-item outputs combine: `"union"` (one dataset,
  the default), `"none"` (discard them, for a group run for its sinks) or
  `"list"` (one row per item, so a later group can map over the result).
  Groups nest, and a `condition_node(...)` inside a group routes each item on
  its own. The subgraph must have exactly one entry node (its per-item input)
  and one terminal (its output); the SDK refuses a malformed group — no inner
  nodes, two entries or terminals, an inner non-group carrying its own `map`,
  or an edge wired across the group boundary — with a message naming the
  fault, before deploy. A pipeline that opens a group compiles to IR 2.3, and
  deploy refuses a server that does not advertise the `mapped-groups`
  execution feature (a server without the group executor would ignore the
  subgraph and run a wrong pipeline).

- **`map=Map(...)`: run a node once per item.** `code()`, `source_db()`,
  `source_api()` and a `@task` call take `map=Map(over=..., key=...,
  max_items=..., max_parallel=..., on_item_failure=...)`, compiled to the
  node's `map` block (ADR-050): the node runs once per row of `over`, in
  parallel, each row its own item with its own status. `over` may be a
  dict of collections to zip. The edge from each collection is added for
  you. Bad settings are refused when the `Map` is written. Deploy refuses
  a pipeline that maps unless the server advertises `node-map`, and
  refuses a `map` on a type outside the server's `map_node_types`: a
  server from before mapping ignores the block and runs the node once over
  everything. A `@task(package="bundle")` maps too: each item runs through
  the bundle.

### Changed

- **`.expand()` compiles to a `map` block.** It is now shorthand for
  `map=Map(over={...})`, and takes `key="column"`, `max_items`,
  `max_parallel` and `on_item_failure`. Two things change for an existing
  `.expand()`: its items run in parallel on the local server (the server's
  default, 4, unless `max_parallel` says otherwise) where the `expansion`
  block ran them one at a time, and deploying it needs a server that
  advertises `node-map` instead of `dynamic-expansion`. A `key=` callable
  is ignored with a `DeprecationWarning`: the server only ever logged it
  and identified items by position. Pipelines already deployed keep their
  `expansion` block and run as before.

- **`brokoli propose` changes a value built from a constant where the
  constant is defined.** A URL written as `f"{SHOP_API}/products"`, asked
  to become `https://dummyjson.com/products`, used to be overwritten with
  the literal URL in `pipeline.py`, leaving the wrong `SHOP_API` in place
  for everything else that reads it. It now sets `SHOP_API`, in
  `pipeline.py` or in the project module it is imported from, when the new
  value keeps the expression's fixed text and the pipeline compiles to
  exactly that change; otherwise the value is written in `pipeline.py` as
  before. The applied change says which constant it set, in which file,
  and which other files import it. The JSON result gains `files`, every
  file the proposal changes; `--write` writes each of them.

### Fixed

- **`task.expand()` no longer loses a task's bundle, and accepts any
  upstream node.** A `package="bundle"` task expanded over a collection used
  to serialise an inline wrapper script and drop the bundle, so the server
  ran the wrong code; `expand()` now builds the same `task_bundle` node that
  calling the task with `map=Map(...)` builds. It also required each keyword
  to be a `CollectionRef`, which no built-in source returns, so the natural
  `parse.expand(file=source_db(...))` raised `TypeError`; it now accepts any
  `NodeRef` (for example a `DatasetRef`), matching `Map`. (Tnsor-Labs/brokoli-sdk#127)

- **Docstrings corrected to match the server.** Four statements no longer
  matched the engine: `Client.dry_run` said "a sink still writes" (since core
  v0.19.0 a preview holds back sinks, `notify`, `migrate`, `bash`, `dbt`,
  tasks and waits, and everything downstream, and writes nothing outside
  Brokoli); `Client.backfill(force=True)` said it "re-runs intervals that
  already succeeded" (a backfill re-runs every interval regardless; `force`
  instead skips the server's check that the pipeline references an interval
  at all); the `@task` note on `on_failure="skip"` now says the server acts
  on `on_failure` only for `quality_check` nodes, so it is a no-op on a task;
  and the `sink_file` docstring no longer shows a Parquet example (the server
  writes CSV, JSON or SQL). Documentation only. (Tnsor-Labs/brokoli-sdk#130)

- **`@task(on_success=...)` and a callable `@task(on_failure=...)` are now
  refused at decoration time instead of being silently dropped.** Neither had
  a server-side mechanism (the engine cannot run a Python callable after a
  node), so a pipeline written with `@task(on_success=notify)` deployed and
  then never called `notify`. Both now raise a `PipelineError` naming the
  pipeline lifecycle hooks that do fire server-side,
  `Pipeline(on_start=..., on_success=..., on_failure=...)`, which take a
  webhook URL. `on_failure="skip"` still reaches the node config unchanged.
  (Tnsor-Labs/brokoli-sdk#126)

- **A `@task` whose return value the wrapper cannot turn into rows now fails
  the node instead of silently emitting its input.** The generated task
  wrapper recognised a list of dicts, a `TaskResult`, a DataFrame and `None`
  (passthrough); every other return, a plain `dict` or an `int` for example,
  fell through to a branch that output the node's *input* rows, so a task that
  built the wrong shape ran green and quietly dropped its real output. The
  wrapper now raises a `TypeError` naming the type it got and the shapes it
  accepts, and additionally accepts a `{"columns", "rows"}` dict as the code
  node's own output. `None` still means passthrough, as documented.
  (Tnsor-Labs/brokoli-sdk#122)

- **`validate_pipeline` refuses an edge the server refuses: into a source,
  out of a sink.** A source-capable node (`source_*`, `dbt`, `migrate`, or a
  `@source`-decorated node) produces data from scratch, so it cannot receive
  an incoming edge; a `sink_*`, `notify` or `migrate` node is terminal, so it
  cannot have an outgoing edge. Core rejects both during pipeline validation,
  but the SDK compiled them without complaint, so `dbt(input=...)` or
  `sink_db(...) >> notify(...)` passed `validate_pipeline` and failed only at
  deploy. The check now mirrors core's `validateEdgeSemantics` and reports
  with the server's message, allowing the one incoming edge a source may
  have: the `map.over` edge that feeds a mapped node its items. The `dbt` and
  `wait` docstring examples, which wired an edge into a source, are corrected.
  (Tnsor-Labs/brokoli-sdk#129)

- **`validate_pipeline` refuses a `sink_api` `body` that never references
  `{{rows}}`.** A body template with no `{{rows}}` placeholder drops every
  row of each batch, so core rejects it during pipeline validation. The SDK
  did not, so `validate_pipeline` gave a false pass and the problem surfaced
  only at save or run time. The check now mirrors core's
  `templateReferencesRows`: an absent or null `body` is valid (the rows
  array is the whole request body), the placeholder counts anywhere inside
  an object value or array element but not as an object key, and any other
  body is refused with the server's message.
  (Tnsor-Labs/brokoli-sdk#134)

- **A task bundle over core's file-total or entry cap is refused at build
  time, not on upload.** The packager checked only the gzipped archive size
  (64 MiB), but core refuses an upload on two more caps its `taskbundlev2`
  extractor applies: the regular files' sizes added up (64 MiB,
  uncompressed) and the number of tar entries (10000, directories and
  `manifest.json` included). A bundle is source text, which gzips well, so
  its archive could sit under the archive cap while the files' total or the
  entry count was over — passing `package_task_project` and failing only on
  upload, with a core message that named neither the total nor what took the
  space. All three caps are now checked where the bundle is built, and the
  message names the cap, the bundle's size or entry count, and the five
  largest files or the five directories with the most entries.
  (Tnsor-Labs/brokoli-sdk#131)

- **The IR digest of a pipeline with a float matches the TypeScript SDK's.**
  `canonical_json` used `json.dumps`, which writes some floats differently
  from JavaScript and Go: `1e-05` for `0.00001`, `1.2345678901234568e+20`
  for `123456789012345680000`, `5.0` for `5`. The same pipeline got a
  different `brokoli digest` here than in the TypeScript SDK. Numbers are
  now written as core's IR canonicalization spec requires (RFC 8785), and
  the output is checked against core's cross-SDK rendering vectors.
  **Digests change** for pipelines whose IR holds such a float, including
  a whole-valued float, which is now written `5`. Everything else renders
  exactly as before. (Tnsor-Labs/brokoli#982)

- **`brokoli propose` compiled against stale project modules.** Each
  recompile reused the project modules the first compile had imported
  (`shared.endpoints`, say), and the same name from another project loaded
  earlier in the process. The project's own modules are now imported
  afresh for every compile.

## 0.11.0 - 2026-10-20

### Added

- **`brokoli mcp`** relays a Brokoli server's MCP endpoint (`/api/mcp`) on
  stdio, for agent clients that only start local processes. Each JSON-RPC
  message goes to the server with the command's usual credentials
  (`BROKOLI_TOKEN`, `--api-key`, a project environment, or `brokoli auth`);
  a failed request is answered with a JSON-RPC error saying why (not
  signed in, not permitted, unreachable). The tools are the server's.

- **`brokoli propose`** writes changes to a pipeline's definition, in the
  IR's terms, into its `pipeline.py` and keeps the rest of the file as
  written: the pipeline's name, description, schedule, timezone and tags;
  a node's name and settings; nodes added and removed; connections made
  and dropped. Every change is checked by compiling the file again and
  kept only when it compiles to exactly that change; anything else is
  skipped with the reason. Needs `pip install 'brokoli[propose]'`. See
  `docs/projects.md`.

- **Projects.** A repository of pipelines with a `brokoli.yaml` that
  declares `version: 1`: one folder per workspace, one folder per
  pipeline (`workspaces/<workspace>/pipelines/<pipeline_id>/pipeline.py`),
  and a `shared/` package every pipeline can import. The folder name is
  the pipeline's `pipeline_id`, each `pipeline.py` defines one pipeline,
  and only `main` may be a production branch. A `brokoli.yaml` without
  `version` keeps working for `--env` as before. See `docs/projects.md`.
- `brokoli init`: creates a project, with an example pipeline and a GitHub
  Actions workflow that validates it. Writes nothing if any file exists.
- `brokoli new pipeline <id>`: adds a pipeline folder from a template
  (`basic` or `python`).
- `brokoli validate` without a file validates the whole project, offline
  unless given a server.
- `brokoli compile --project [--out build]`: writes every pipeline's
  normalized IR, its task bundles, and a manifest. The build is
  deterministic, and each IR file's sha256 is its manifest digest.
- `brokoli plan`: compares the project with a server, each workspace with
  its own server workspace: added, changed, unchanged, and pipelines on
  the server that the folder does not have. `--diff`, `--json`,
  `--detailed-exitcode`.

## 0.10.0 - 2026-10-15

Catches the SDK up with core v0.12 to v0.18. Each feature that needs a
newer server names the version below; the SDK checks the node types a
server offers before deploying, so an unsupported node fails at deploy
with its name rather than at run time. The vendored schemas and the
backend contract tests now track core v0.18.12.

### Fixed

- **`dbt(vars=...)` given a dict was silently dropped.** The server reads
  `vars` as a string, so a dict never reached dbt's `--vars`. A dict is
  now sent as JSON; a string is sent as written.
- **Device login no longer gives up on a rate-limited poll.** HTTP 429,
  502, 503 and 504 from the poll endpoint now widen the polling interval
  and keep going until the code expires, instead of aborting a login
  that may be being approved in the browser at that moment.

### Added

- **Dataset schemas** (core v0.12.0): `dataset_schema(...)` builds a
  portable `brokoli.dataset-schema/v1` descriptor (ordered columns,
  scalar and decimal types with precision and scale, nullability, enum,
  array, map and record types, `additional_columns` open or closed).
  Sources take `schema=`; declared schemas propagate through joins,
  `project` and `aggregate`, and the server enforces them at run time, so
  a source that stops returning a column fails instead of producing a
  narrower dataset.
- **Join collision policy**: `join(..., collision_policy="prefix" |
  "error" | "alias", right_alias=...)` states what happens when both sides
  carry the same column name (`prefix` is what the engine always did).
- **Native relational operators**: `project()`, `filter_rows()` and
  `aggregate()`, with the expression builders (`column`, `literal`,
  `add`, `subtract`, `multiply`, `divide`, `concat`, `coalesce`, `eq`,
  `neq`, `lt`, `lte`, `gt`, `gte`, `is_null`, `logical_not`, `all_of`,
  `any_of`, `case_when`). Output types are inferred from declared input
  types. Needs core v0.12.0.
- **API execution profiles**: `source_api(execution_profile=...)` with
  `public_api_safe()`, `high_throughput()` and `strict()`, which expand to
  the full explicit policy core requires.
- **S3 connections on file nodes**: `source_file`/`sink_file` take
  `conn_id=` naming an S3 connection (core v0.12.0).
- **`wait()`**: park a run until a condition holds (`file_exists`,
  `http`, `interval_elapsed`, `pipeline`) without holding a concurrency
  slot. Durations take a Go duration string, seconds, or a `timedelta`.
  Needs a server on v0.10.79 or newer.
- **`contract_gate()`**: enforce an actually-fine data contract on a
  dataset. Takes the contract IR as a dict, or an `actually_fine.Contract`.
  Needs a server on v0.13.0 or newer.
- **`bash()`**: run a trusted Bash command with dynamic values passed
  through `env`. Platform references in `command` are refused locally, as
  the server refuses them. Needs a server on v0.15.0 or newer that has not
  disabled bash nodes.
- **`dbt()` options `conn_id`, `target_schema` and `output_model`**: build
  the dbt profile from a Brokoli connection, set its schema, and pick the
  model whose table the node hands downstream.
- **Partitioned `migrate()`**: `partition={"column", "strategy",
  "boundaries", "max_parallel"}` copies ranges in parallel, each retried on
  its own (core v0.17.0). Validated locally the way the server does it: an
  upsert whose `key_columns` include the partition column, into an existing
  table. `datetime` boundaries are sent as RFC3339.
- **`pool=`** on every node that reads or writes data, to share a
  concurrency limit across nodes on the server.
- **`code()` options `max_memory_mb`, `max_cpu_seconds` and `node_path`**;
  **`sink_db()` options `create_table` and `table_engine`** (ClickHouse);
  **`source_api(source_type=...)`**.
- **Workspaces.** `Client(workspace=...)`, `BROKOLI_WORKSPACE`, the CLI's
  `--workspace` and a named environment's `workspace` send `X-Workspace-ID`
  on every request, including validation's connection check. Without one,
  the server uses your default workspace.
- **`Client.dry_run()`, `Client.backfill()` and `Run.resume()`** (also
  `Client.resume(run_id)`). `resume` returns the new run, and takes
  `from_node` to re-run from a chosen node onward. `backfill` takes dates
  as whole days or `datetime`s/RFC3339 strings as instants.
- **Validation refuses `${param.x}` in a code script**, as the server has
  since v0.15.0; read `params["x"]` instead.
- **The vendored IR schemas are refreshed from core v0.18.12**, and
  `pipeline-ir-2.2.json` (with `task-interface-v1.json`) is now vendored,
  so pipelines with task interfaces are schema-checked too.
- **Deploy checks the node types.** `GET /api/capabilities` lists the node
  types a server knows and the ones its operator disabled
  (`disabled_node_types`); deploy now refuses a pipeline that uses either,
  naming the type, before anything is saved. Servers that predate the list
  are not checked.

## 0.9.0 - 2026-09-08

Requires a Brokoli server on **v0.11.6 or newer** for pipelines that
declare typed parameters; see the first entry for why that is enforced
rather than advisory.

### Fixed

- **A task now actually receives the parameters it declares** (core
  issue #487). The generated wrapper called your function as
  `func(rows)` -- no keyword arguments -- so a declared parameter could
  never arrive. Combined with the server side, which validated a
  submitted value, recorded it on the run row, and then ran the task
  with its default, this meant:

  ```python
  @task("Score")
  def score(rows, threshold: float = 0.5):   # declares a parameter
      ...
  ```

  triggering a run with `threshold=0.9` computed with `0.5`. **A green
  run and a wrong answer**, with nothing reporting a problem.

  The call now forwards the names your function actually accepts, and
  only when the run supplied them, so anything unsupplied still falls
  back to your own default rather than arriving as `None`. **If you have
  a pipeline with declared parameters, re-check any result that depended
  on one.**

### Added

- **Deploy preflight gates three more server capabilities**, each
  closing a "deploys clean, then misbehaves" path:
  - `task-parameters-v1` for a pipeline declaring typed parameters.
    `task-interface-v1` only ever meant the server *accepts* the
    declaration; it never meant the values would be honoured. Those are
    different questions and now have different names, so a declaring
    pipeline is refused on a server that would silently ignore what you
    submit.
  - `code-typescript` for `code(language="typescript")` nodes. The
    server advertises this only when a Node runtime resolved at startup,
    so a TypeScript node used to deploy cleanly against a server with no
    Node and fail at run time.
  - `task-runtime-v1`/`task-bundle-v2` for ADR-033 `task` nodes, and
    `task-ports-v1` for edges naming `from_port`/`to_port`. No authoring
    API emits either shape yet, so these cover hand-assembled or
    round-tripped IR today and go live unchanged when authoring lands.
    Note `task-bundles` (ADR-031, `task-bundle/1`) is a different mount
    mechanism and is deliberately not accepted in its place.


### Added

- **`@task` infers a portable node interface and typed pipeline
  parameters from type hints** (Brokoli core ADR-032 rollout step 3,
  core issue #439). A `TypedDict`/dataclass-annotated `rows` parameter
  and return value compile to a BPTD record interface (IR 2.2); any
  other annotated keyword parameter becomes a typed pipeline parameter
  -- optional with its default if it has one, required otherwise.
  Unannotated or unrecognized types stay honestly unknown rather than a
  guessed shape, and a plain, fully untyped `@task` compiles exactly as
  before (no interface/parameters keys, IR stays at 2.0/2.1). Pass
  `interface={...}` to `@task` to declare the row schema explicitly
  instead of relying on inference. Requires a server advertising the
  `task-interface-v1` execution feature; deploy preflight refuses older
  servers the same way every other execution-feature gate already does.
- **Deploy preflight gates `emit()` scripts on server support** (#84).
  Core servers now advertise the `code-streaming-emit` execution
  feature (ADR-029); a code-node script using `emit(`/`begin_emit(`
  requires it, so deploying to a server whose wrapper predates the
  streaming idiom is refused at deploy time with a feature-naming error
  instead of failing (or silently passthrough-ing) at run time. Servers
  that don't advertise features at all are, as ever, waved through
  unless `allow_legacy_server=False`.

## 0.8.0 - 2026-08-29

One fix, minor bump: it is a behavior break called out below, and under
this project's pre-1.0 rules breaks ride minor versions.

### Fixed

- **`when()`/`otherwise()` refuse `>>` chains instead of silently
  misrouting them** (#81). `gate.when(transform(...) >> sink(...))`
  routed the branch edge to the *sink* -- `>>` returns its right-hand
  node -- and left the transform with no input at all. The pipeline
  deployed and ran without a single error; the sink just received the
  gate's rows untransformed. Both methods now raise a `PipelineError`
  when the branch target already has incoming edges, naming the feeding
  nodes and showing the explicit form (`shaped = transform(...);
  gate.when(shaped); shaped >> sink(...)`). This also refuses targets
  fed from elsewhere in the graph, where skip propagation was never
  well defined. Converging branches downstream of the decision is
  unaffected. Pre-1.0 breaking note: code that relied on the silent
  misroute was already producing a wrong graph -- it now fails loudly
  at authoring time instead.

## 0.7.1 - 2026-08-29

All three found by walking the new tutorial live against a fresh
install, which is the release note and the moral.

### Fixed

- **`brokoli --version` tells the truth** (#78). Every release since
  0.4.0 reported 0.4.0: the version string was hand-maintained and
  never bumped again. Now single-sourced from the installed
  distribution, with an ownership check so a source-tree import next to
  some other installed brokoli does not borrow its number.
- **`brokoli backfill` speaks the interval-native API** (#79). RFC3339
  bounds went into the legacy date-only fields and the server refused
  them; bounds now route by shape (bare dates keep their inclusive-day
  meaning, timestamps use start/end), the plan response is rendered,
  and legacy servers still get the old fields.
- **`brokoli auth` output flushes before the wait** (#79). The code and
  link printed, then the process polled for minutes; piped or
  redirected stdout showed nothing until exit, which read as a hang.

## 0.7.0 - 2026-08-29

### Added

- **`brokoli auth`: browser-confirmed login** (#76, closes #75). The
  terminal requests a short code, opens the server's confirm page, and
  receives a revocable `brk_` API token once you approve in a browser
  that is already logged in -- no password ever touches the shell, its
  history, or a CI log. The token lands in a per-user credentials file
  (0600, keyed by server URL, `BROKOLI_CREDENTIALS` override) that
  every CLI verb and `Client` picks up as the LAST auth fallback:
  `BROKOLI_TOKEN`, `--api-key`, and a project environment's
  `token_env` all win over stored credentials. `--no-browser` prints
  the link instead of opening it.
- **`Client(device_auth=True)`** runs the same grant from a library or
  notebook, or reuses the stored token. It excludes the other auth
  styles, and an expired token surfaces the 401 with "run brokoli auth
  again" rather than re-prompting mid-request.
- Servers without the grant (any open-source server, or an enterprise
  server from before the feature) are refused up front naming the
  alternatives -- the same capability-honesty rule as deploy
  preflight.

## 0.6.0 - 2026-08-29

### Changed

- **`Pipeline(catch_up=...)` is real now** (#71). It joined the
  serialize-or-reject refusal list when the server had no field for it;
  the server grew per-interval catch-up (Brokoli core ADR-028, shipped
  in v0.10.78), so the honest state changed: `catch_up=True` compiles to
  the pipeline-level `catchup` field (omitted unless set -- older
  fail-closed decoders 400 on unknown fields), requires a `schedule` at
  construction, and deploy preflight requires the server to advertise
  the `data_intervals` execution feature -- servers that advertise
  features but not this one refuse with a message naming it, before
  their strict decoder could 400 opaquely. `max_retries` and
  `concurrency` stay refused. Code that previously CAUGHT the
  `catch_up` refusal will no longer see it against any server; that
  behavior change is this release's minor bump.

### Fixed

- **`Run.wait()` no longer treats the first-poll 404 as fatal** (#73,
  fixes #72). A server that dispatches runs asynchronously can answer
  the trigger with the run id a moment before the run row is readable,
  and the deliberately fast 50ms first poll won that race. For
  `visibility_grace` seconds (default 2) a 404 from the status poll
  means "not visible yet"; after the window it raises exactly as
  before. The async client's `watch()` had the same race and gets the
  same treatment. Found live against a running server.

### Added

- **`sink_db(truncate=True)`** clears an `overwrite` with `TRUNCATE`
  instead of `DELETE`. A DELETE leaves one dead row per row removed, so a
  table replaced on every run sits at a multiple of its real size and each
  clear scans the leftovers. Ten overwrite cycles of a 50,000-row table on
  Postgres 16: `DELETE` 7013ms / 500,000 dead rows / 137 MB against
  `TRUNCATE` 2591ms / 0 dead rows / 13 MB.

  Off by default, and not a free win: TRUNCATE takes a lock that blocks
  anything *reading* the table for the whole load, where DELETE lets
  readers keep seeing the previous contents until the write commits. Turn
  it on for a table nothing queries mid-load; leave it off for one backing
  a dashboard. Ignored on SQLite, which has no TRUNCATE and already
  optimises a whole-table DELETE into the same thing.

  Requires a server with the matching support.

### Changed

- **`server` now defaults to the hosted platform** (`https://in-brokoli.orkestri.site`)
  everywhere it was previously required or defaulted to a local address:
  `Client()`/`AsyncClient()` (previously `server` was a required positional
  arg), `Client.from_env()`/`AsyncClient.from_env()` (previously fell back
  to an empty string, erroring, when `BROKOLI_SERVER` was unset), and every
  CLI command (previously only `deploy`/`validate` defaulted to
  `http://localhost:8080`; the other seven required `--server`/`--env`
  outright). Self-hosted users are unaffected as long as they already pass
  `server`/`--server`/`--env`/`BROKOLI_SERVER` -- this only changes what
  happens when none of those are given. *(Breaking: code that relied on
  `Client()` raising without a server, or a CLI command raising without
  `--server`/`--env`, now silently targets the hosted platform instead.)*

## 0.5.0 — 2026-08-19

First release actually published to PyPI (`pip install brokoli` now works — prior
tags were GitHub-only, no publish pipeline existed).

### Added

- **Observability reads** (#57 item 7). `client.dlq(pipeline, include_resolved=, limit=)`
  and `Run.node_preview(node_id)` — the dead-letter queue and per-node
  output sample the CLI already exposes, now importable. Cancel/retry
  verification scripts assert DLQ emptiness and spot-check row values
  without exporting through a sink first.

- **Async run-ops client** (#57 item 8, `brokoli.AsyncClient`/`AsyncRun`).
  A parallel async counterpart to `Client`/`Run` -- not a background-
  thread wrapper around them. Every REST method delegates to a plain
  `Client` via `asyncio.to_thread` (one tested HTTP implementation, not
  two); `AsyncRun.watch()`/`.wait()` are genuinely async-native, backed
  by a real WebSocket subscription against the server's SODP endpoint
  for near-instant run-completion notice instead of a fixed poll
  interval.
  - `AsyncClient(server, api_key=...)` / `.from_env(...)` -- same
    construction as `Client`.
  - `client.run(pipeline, params=...) -> AsyncRun`;
    `AsyncRun.watch(poll_interval=...)` (an async generator yielding the
    run's detail on every status change) and `.wait(timeout,
    poll_interval, raise_on_failure=...)`, `.status()`, `.node_runs()`,
    `.cancel()`, `.logs(...)`.
  - The SODP subscription is a signal to refetch, not the value
    returned -- every yield is a real REST `detail()` call, since the
    pushed state is a narrower rollup than the full run object. A REST
    poll runs alongside the subscription regardless, because a `blocked`
    run (failed cross-pipeline dependency check) never emits an event at
    all and would otherwise wait forever.
  - The push path requires the new `watch` extra: `pip install
    "brokoli[watch]"` (installs `sodp-client`). Without it, or if the
    connection doesn't complete within a bounded timeout, `watch()`/
    `wait()` still work correctly -- they fall back to plain polling,
    exactly like the sync `Run.wait()`. Every other `AsyncClient` method
    needs no extra dependency either way.

- **Live-test fixture** (#57 item 9, `brokoli.testing.live_pipeline`).
  Formalizes what every verification script under #57 reimplemented by
  hand: deploy a pipeline under a unique id (dodging the server's slug
  uniqueness index on concurrent or repeated runs), yield a handle to
  fire real runs against it, and delete it from the server on exit --
  whether the test passed, failed, or raised.
  - `with live_pipeline(client, pipeline) as lp: lp.run().wait(...)`.
    `cleanup=False` skips the delete, for inspecting a failing live test
    afterward.
  - New `Client.delete_pipeline(pipeline)` (and the `AsyncClient`
    equivalent) backing the fixture's teardown -- the SDK had every
    other pipeline CRUD operation already, this was the missing one.

### Fixed

- **`Client.deploy()` on a fresh credentialed client.** `preflight_server_compatibility`
  and `validate_pipeline` read the auth header directly instead of going
  through `_request`, so a `username`/`password` client whose first-ever
  call was `deploy()` sent those two requests unauthenticated and failed
  with a misleading "verify your token" error despite valid credentials.
  Lazy login now triggers before either call.

## 0.4.0 — 2026-08-15

### Added

- **Programmatic run-ops client** (#57 items 1–6, `brokoli.Client`). The
  operational surface the CLI already had, as a library: fire runs, wait
  on them, cancel them, read their logs, and deploy pipelines in-process.
  Written to replace the raw-urllib scripts the platform's own
  production-readiness verification had to hand-roll.
  - `Client(server, api_key=...)` or `Client(server, username=...,
    password=...)` — credentialed clients log in lazily and renegotiate
    exactly once per request on 401, so long-lived harnesses survive
    token expiry. Thread-safe; stdlib-only.
  - `client.run(pipeline, params=...) -> Run`; `Run.wait(timeout,
    poll_interval, raise_on_failure=...)`, `.status()`, `.node_runs()`,
    `.cancel()`, `.logs(level=..., node=...)`.
  - `client.pipelines()` / `client.pipeline(id_or_pipeline_id_or_name)`
    with the CLI's resolution precedence, cursor pagination, and every
    historical response shape absorbed in one place — including the
    trigger response's `run_id`/`id`/nested variants that scripts kept
    re-parsing wrong.
  - `client.deploy(pipeline)` with the same fail-closed matching as
    `brokoli deploy` (pipeline_id first, never a guess across
    duplicates), minus the printing.
  - Exceptions: `APIError` (status/url/body attached), `AuthError`,
    `RunFailed` (final run object attached for assertions).

## 0.3.0 — 2026-08-11

The maturation release: the SDK becomes deterministic, testable,
operationally complete from the CLI, and honest about what the target
server can actually run. First tagged release.

### Added

- **Operational CLI.** `run`, `status`, `logs`, `cancel`, `retry`, and
  `backfill` drive the backend run APIs, so routine run/observe/retry work
  no longer means leaving the terminal for the console. `run`/`backfill`
  accept a pipeline's logical id, name, or internal id.
- **Named deployment environments.** Define `environments` in a
  `brokoli.yaml` (or point `BROKOLI_CONFIG` at one) and target them with
  `--env prod` instead of repeating `--server`/`--api-key`. Tokens are read
  from a named env var (`token_env`), so no secret lives in the file.
- **Auditable IR digests.** `deploy` prints a stable `sha256:` digest of
  exactly what it deployed — identical across create/update and cosmetic
  churn, so a no-op redeploy is visible. `compile --digest` emits the same
  digest with no server, for CI to capture and diff.
- **Typed resource references** (`brokoli.resources`): `Connection` (a
  typed, validated `conn_id`) and `Secret`/`Variable`/`Param`/`EnvVar`,
  which compile to the engine's `${namespace.name}` interpolation and are
  resolved in node configs at run time. Kept deliberately distinct — in
  type and documentation — from the authoring-time data refs (`DatasetRef`
  et al.).
- **A local test harness** (`brokoli.testing`): `graph()` to assert node
  and edge shape, `run_task()` to unit-test a task's Python logic,
  `ir_snapshot()`/`assert_stable_ir()` for golden-file and determinism
  tests — all without deploying, and without emulating the engine.
- **`py.typed`** and a supported type-check configuration, so consumers'
  type checkers see the SDK's annotations.
- **Per-feature examples** and a support matrix (`examples/README.md`),
  each example gated in CI by `compile --check`.
- **CI**: a test matrix across Python 3.9–3.13, a build/package job that
  verifies `py.typed` and the test harness ship in the wheel, and an
  examples-compile gate.

### Changed

- The `with Pipeline(...)` authoring context is now nesting-, thread-, and
  async-safe (backed by `contextvars` instead of a class global).
- Pipeline **discovery is separated from run-time side effects**: files
  import under their own module name (never `__main__`), and
  `BROKOLI_DISCOVERY` is set during import so module-level code can skip
  run-time-only setup.
- **Deterministic compilation**: stable node ids, a normalized IR
  snapshot/diff, and validation that the same source compiles to the same
  semantic diff.
- Deploy negotiates the server's supported **IR versions** and
  **execution features** before persisting, refusing — with a named
  reason — anything the target server can't run.
- Every decorator (`@source`/`@sink`/`@map`/…) now shares `@task`'s
  automatic packaging (helpers, constants, imports, closures), and package
  metadata declares third-party requirements.

### Fixed / hardened

- Local validation catches cycles, enum typos, fan-in truncation, and
  unsupported/compile-only features before deploy, and validates every
  emitted payload against core's canonical schema.
- Unsupported `Pipeline(...)` options (`catch_up`, `max_retries`,
  `concurrency`) are **rejected at construction** rather than silently
  dropped; hooks (`on_failure=…`) are real, persisted webhook hooks.
  *(Breaking: these previously no-op'd.)*
- Auth/network errors during the deploy upsert lookup surface as errors
  instead of being swallowed into a spurious create.

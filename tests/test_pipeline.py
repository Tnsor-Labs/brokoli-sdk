"""Tests for the Brokoli Python SDK."""

import json
import pytest
from brokoli import Pipeline, task, condition, parallel
from brokoli import source_db, source_api, source_file
from brokoli import transform, join, quality_check
from brokoli import sink_db, sink_file, sink_api
from brokoli import dbt, notify, migrate, condition_node
from brokoli import code as code_node
from brokoli import bash, contract_gate, wait
from brokoli import Connection
from brokoli.exceptions import PipelineError


class TestPipelineBasic:
    def test_create_pipeline(self):
        with Pipeline("test_basic", schedule="0 6 * * *") as p:
            src = source_db("Source", query="SELECT 1")
            snk = sink_db("Sink", src, table="output")

        data = p.to_json()
        assert data["name"] == "test_basic"
        assert data["schedule"] == "0 6 * * *"
        assert len(data["nodes"]) == 2
        assert len(data["edges"]) == 1
        assert data["edges"][0]["from"] == src.node_id
        assert data["edges"][0]["to"] == snk.node_id

    def test_pipeline_metadata(self):
        with Pipeline(
            "test_meta",
            description="Test pipeline",
            schedule="0 2 * * *",
            schedule_timezone="America/New_York",
            sla="07:30 America/New_York",
            tags=["test", "production"],
            depends_on=["upstream"],
            webhook=True,
        ) as p:
            source_db("S", query="SELECT 1")

        data = p.to_json()
        assert data["description"] == "Test pipeline"
        assert data["schedule_timezone"] == "America/New_York"
        assert data["sla_deadline"] == "07:30"
        assert data["sla_timezone"] == "America/New_York"
        assert data["tags"] == ["test", "production"]
        assert data["depends_on"] == ["upstream"]
        assert data["enabled"] is True

    def test_pipeline_sla_utc_default(self):
        with Pipeline("test_sla", sla="08:00") as p:
            source_db("S", query="SELECT 1")

        data = p.to_json()
        assert data["sla_deadline"] == "08:00"
        assert data["sla_timezone"] == "UTC"

    def test_pipeline_schedule_timezone_omitted_by_default(self):
        with Pipeline("test_no_tz", schedule="0 6 * * *") as p:
            source_db("S", query="SELECT 1")

        data = p.to_json()
        assert "schedule_timezone" not in data


class TestBashNode:
    def test_serializes_security_relevant_config_and_edge(self):
        with Pipeline("bash") as p:
            source = source_file("Input", path="/data/in.csv")
            command = bash(
                "Refresh",
                input=source,
                command='./refresh.sh --since "$SINCE"',
                working_dir="/data/jobs",
                env={"SINCE": "${param.since}"},
                timeout=600,
                retries=2,
                retry_delay=30000,
                max_memory_mb=512,
                max_cpu_seconds=300,
                node_key="refresh-export",
            )

        node = next(n for n in p.to_json()["nodes"] if n["id"] == command.node_id)
        assert node["type"] == "bash"
        assert node["capabilities"] == ["compute"]
        assert node["config"] == {
            "command": './refresh.sh --since "$SINCE"',
            "working_dir": "/data/jobs",
            "env": {"SINCE": "${param.since}"},
            "timeout": 600,
            "max_retries": 2,
            "retry_backoff": "exponential",
            "retry_delay": 30000,
            "max_memory_mb": 512,
            "max_cpu_seconds": 300,
        }
        assert (source.node_id, command.node_id) in {(e["from"], e["to"]) for e in p.to_json()["edges"]}

    def test_omits_unset_options(self):
        with Pipeline("bash") as p:
            bash("No options", command="true")
        assert p.to_json()["nodes"][0]["config"] == {"command": "true"}


class TestWaitNode:
    def test_serializes_condition_and_durations(self):
        import datetime

        with Pipeline("wait") as p:
            ready = wait(
                "Export landed",
                condition="file_exists",
                path="/data/in/*.csv",
                poll_interval=300,
                timeout=datetime.timedelta(hours=4),
                offset="15m",
            )
            ready >> source_file("Read", path="/data/in/a.csv")
        data = p.to_json()
        node = next(n for n in data["nodes"] if n["type"] == "wait")
        assert node["config"] == {
            "condition": "file_exists",
            "path": "/data/in/*.csv",
            "poll_interval": "300s",
            "timeout": "14400s",
            "offset": "15m",
        }
        assert node["capabilities"] == ["compute", "dataset-output"]

    def test_input_passes_through(self):
        with Pipeline("wait") as p:
            src = source_file("Read", path="/data/in.csv")
            gate = wait("Upstream done", input=src, condition="pipeline", pipeline_id="nightly")
        edges = {(e["from"], e["to"]) for e in p.to_json()["edges"]}
        assert (src.node_id, gate.node_id) in edges

    def test_fractional_seconds_become_milliseconds(self):
        with Pipeline("wait") as p:
            wait("Poll", condition="http", url="https://x.example/ready", poll_interval=0.5)
        assert p.to_json()["nodes"][0]["config"]["poll_interval"] == "500ms"


class TestContractGateNode:
    CONTRACT = {
        "ir_version": "1.0",
        "contract": {"id": "orders", "version": "1"},
        "input": {"kind": "record-stream"},
        "rules": [],
    }

    def test_serializes_the_contract_ir(self):
        with Pipeline("gate") as p:
            src = source_file("Read", path="/data/in.csv")
            gate = contract_gate("Orders contract", input=src, contract=self.CONTRACT)
        node = next(n for n in p.to_json()["nodes"] if n["type"] == "contract_gate")
        assert node["config"] == {"contract": self.CONTRACT}
        assert (src.node_id, gate.node_id) in {(e["from"], e["to"]) for e in p.to_json()["edges"]}

    def test_accepts_an_object_with_to_ir(self):
        class Contract:
            def to_ir(self):
                return dict(TestContractGateNode.CONTRACT)

        with Pipeline("gate") as p:
            contract_gate("Orders contract", contract=Contract())
        assert p.to_json()["nodes"][0]["config"]["contract"] == self.CONTRACT

    def test_caller_mutation_after_authoring_does_not_leak(self):
        contract = {**self.CONTRACT, "rules": []}
        with Pipeline("gate") as p:
            contract_gate("Orders contract", contract=contract)
        contract["rules"].append({"id": "late"})
        assert p.to_json()["nodes"][0]["config"]["contract"]["rules"] == []


class TestDbtOptions:
    def test_vars_dict_is_sent_as_the_json_string_the_server_reads(self):
        # The server reads config["vars"] as a string; a dict was dropped.
        with Pipeline("dbt") as p:
            dbt("Build", command="build", vars={"run_date": "2026-10-14", "full": True})
        assert p.to_json()["nodes"][0]["config"]["vars"] == '{"full":true,"run_date":"2026-10-14"}'

    def test_vars_string_passes_through(self):
        with Pipeline("dbt") as p:
            dbt("Build", vars="{run_date: '2026-10-14'}")
        assert p.to_json()["nodes"][0]["config"]["vars"] == "{run_date: '2026-10-14'}"

    def test_connection_profile_options(self):
        with Pipeline("dbt") as p:
            dbt("Build", conn_id="warehouse", target_schema="analytics", output_model="orders")
        config = p.to_json()["nodes"][0]["config"]
        assert config["conn_id"] == "warehouse"
        assert config["target_schema"] == "analytics"
        assert config["output_model"] == "orders"


class TestCoreConfigKeys:
    @pytest.mark.parametrize(
        "build",
        [
            lambda: source_db("N", query="SELECT 1", conn_id="w", pool="warehouse"),
            lambda: source_api("N", url="https://x.example", pool="warehouse"),
            lambda: source_file("N", path="/d/x.csv", pool="warehouse"),
            lambda: sink_db("N", table="t", conn_id="w", pool="warehouse"),
            lambda: sink_file("N", path="/d/y.csv", pool="warehouse"),
            lambda: sink_api("N", url="https://x.example", pool="warehouse"),
            lambda: migrate("N", source_conn_id="a", target_conn_id="b", table="t", pool="warehouse"),
            lambda: dbt("N", pool="warehouse"),
            lambda: code_node("N", script="pass", pool="warehouse"),
            lambda: bash("N", command="true", pool="warehouse"),
        ],
    )
    def test_pool_on_every_io_node(self, build):
        with Pipeline("pool") as p:
            build()
        assert p.to_json()["nodes"][0]["config"]["pool"] == "warehouse"

    def test_pool_is_omitted_when_unset(self):
        with Pipeline("pool") as p:
            source_db("N", query="SELECT 1", conn_id="w")
        assert "pool" not in p.to_json()["nodes"][0]["config"]

    def test_sink_db_create_table_and_clickhouse_engine(self):
        with Pipeline("ch") as p:
            sink_db("Load", table="events", conn_id="ch", create_table=True, table_engine="ReplacingMergeTree")
        config = p.to_json()["nodes"][0]["config"]
        assert config["create_table"] is True
        assert config["table_engine"] == "ReplacingMergeTree"

    def test_source_api_source_type(self):
        with Pipeline("gql") as p:
            source_api("Fetch", url="https://x.example/graphql", source_type="graphql")
        assert p.to_json()["nodes"][0]["config"]["source_type"] == "graphql"

    def test_code_limits_and_node_path(self):
        with Pipeline("code") as p:
            code_node(
                "Run",
                language="typescript",
                script="export default () => {}",
                node_path="/usr/bin/node",
                max_memory_mb=256,
                max_cpu_seconds=30,
            )
        config = p.to_json()["nodes"][0]["config"]
        assert (config["node_path"], config["max_memory_mb"], config["max_cpu_seconds"]) == (
            "/usr/bin/node",
            256,
            30,
        )

    def test_migrate_partition_copies_and_converts_datetimes(self):
        import datetime

        utc = datetime.timezone.utc
        spec = {
            "column": "updated_at",
            "strategy": "date",
            "boundaries": [datetime.datetime(2026, 1, 1, tzinfo=utc), "2026-02-01T00:00:00Z"],
        }
        with Pipeline("part") as p:
            migrate(
                "Copy",
                source_conn_id="a",
                target_conn_id="b",
                query="SELECT * FROM events",
                table="events",
                mode="upsert",
                key_columns=["id", "updated_at"],
                partition=spec,
            )
        spec["boundaries"].append("2026-03-01T00:00:00Z")
        assert p.to_json()["nodes"][0]["config"]["partition"] == {
            "column": "updated_at",
            "strategy": "date",
            "boundaries": ["2026-01-01T00:00:00+00:00", "2026-02-01T00:00:00Z"],
        }


class TestChaining:
    def test_sequential_rshift(self):
        with Pipeline("test_seq") as p:
            a = source_db("A", query="SELECT 1")
            b = transform("B", a)
            c = sink_db("C", b, table="out")

        data = p.to_json()
        edges = [(e["from"], e["to"]) for e in data["edges"]]
        assert (a.node_id, b.node_id) in edges
        assert (b.node_id, c.node_id) in edges

    def test_rshift_operator(self):
        with Pipeline("test_op") as p:
            a = source_db("A", query="SELECT 1")
            b = transform("B")
            c = sink_db("C", table="out")
            a >> b >> c

        data = p.to_json()
        assert len(data["edges"]) == 2

    def test_fanout_list(self):
        with Pipeline("test_fanout") as p:
            src = source_db("Source", query="SELECT 1")
            s1 = sink_db("DB", table="t1")
            s2 = sink_file("File", path="/tmp/out.csv")
            src >> [s1, s2]

        data = p.to_json()
        edges = [(e["from"], e["to"]) for e in data["edges"]]
        assert (src.node_id, s1.node_id) in edges
        assert (src.node_id, s2.node_id) in edges

    def test_fanin_list(self):
        with Pipeline("test_fanin") as p:
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            j = join("Join", a, b, on="id", how="left")

        data = p.to_json()
        edges = [(e["from"], e["to"]) for e in data["edges"]]
        assert (a.node_id, j.node_id) in edges
        assert (b.node_id, j.node_id) in edges

    def test_fanout_fanin(self):
        """a >> [b, c] >> d — fan out then fan in."""
        with Pipeline("test_fof") as p:
            a = source_db("A", query="SELECT 1")
            b = transform("B")
            c = transform("C")
            d = sink_db("D", table="out")
            a >> [b, c] >> d

        data = p.to_json()
        edges = [(e["from"], e["to"]) for e in data["edges"]]
        assert (a.node_id, b.node_id) in edges
        assert (a.node_id, c.node_id) in edges
        assert (b.node_id, d.node_id) in edges
        assert (c.node_id, d.node_id) in edges


class TestNodeTypes:
    def test_source_db(self):
        with Pipeline("test") as p:
            n = source_db("DB", query="SELECT * FROM t", conn_id="pg", retries=3)

        node = p._nodes[n.node_id]
        assert node["type"] == "source_db"
        assert node["config"]["query"] == "SELECT * FROM t"
        assert node["config"]["conn_id"] == "pg"
        assert node["config"]["max_retries"] == 3

    def test_source_api(self):
        with Pipeline("test") as p:
            n = source_api("API", url="https://api.example.com", retries=5, timeout=30)

        node = p._nodes[n.node_id]
        assert node["type"] == "source_api"
        assert node["config"]["url"] == "https://api.example.com"
        assert node["config"]["max_retries"] == 5

    def test_source_file(self):
        with Pipeline("test") as p:
            n = source_file("CSV", path="/data/input.csv")

        node = p._nodes[n.node_id]
        assert node["type"] == "source_file"
        assert node["config"]["path"] == "/data/input.csv"

    def test_transform(self):
        with Pipeline("test") as p:
            n = transform("Clean", rules=["drop_null(id)"])

        node = p._nodes[n.node_id]
        assert node["type"] == "transform"
        assert len(node["config"]["rules"]) == 1

    def test_native_project_and_aggregate(self):
        from brokoli import add, aggregate, column, literal, project

        with Pipeline("Native") as p:
            source = source_file("Input", path="input.json")
            shaped = project("Project", source, {"score": add(column("amount"), literal(1))})
            aggregate("Totals", shaped, group_by=["status"], aggregations=[{"column": "score", "function": "count_distinct", "alias": "scores"}])

        project_node = p._nodes[shaped.node_id]
        assert project_node["type"] == "project"
        assert project_node["config"] == {
            "expression_version": 1,
            "projections": [{"name": "score", "expr": {"op": "add", "left": {"op": "column", "path": ["amount"]}, "right": {"op": "literal", "value": 1}}}],
        }
        aggregate_node = p._nodes["totals_1"]
        assert aggregate_node["type"] == "aggregate"
        assert aggregate_node["config"]["expression_version"] == 1
        assert aggregate_node["config"]["agg_fields"][0]["function"] == "count_distinct"

    def test_native_filter_predicate_and_code_output_schema(self):
        from brokoli import code, dataset_schema, eq, filter_rows, column, literal

        with Pipeline("Native filter") as p:
            source = source_file("Input", path="input.json")
            filtered = filter_rows("Filter", source, eq(column("status"), literal("ready")))
            code("Enrich", filtered, script="output_data = {'columns': columns, 'rows': rows}", output_schema=dataset_schema({"id": {"kind": "int64"}}))

        filter_node = p._nodes[filtered.node_id]
        assert filter_node["type"] == "filter"
        assert filter_node["config"]["expression_version"] == 1
        assert filter_node["config"]["predicate"]["op"] == "eq"
        assert p._nodes["enrich_1"]["config"]["output_schema"]["contract"] == "brokoli.dataset-schema/v1"

    def test_join(self):
        with Pipeline("test") as p:
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            j = join("Merge", a, b, on="id=customer_id", how="left")

        node = p._nodes[j.node_id]
        assert node["config"]["left_key"] == "id"
        assert node["config"]["right_key"] == "customer_id"
        assert node["config"]["join_type"] == "left"

    def test_quality_check_string_rules(self):
        with Pipeline("test") as p:
            n = quality_check(
                "QC",
                rules=[
                    "not_null(email)",
                    "unique(id)",
                    "min(amount, 0)",
                    "range(score, 0, 100)",
                    "row_count(min=100)",
                ],
            )

        node = p._nodes[n.node_id]
        rules = node["config"]["rules"]
        assert len(rules) == 5
        assert rules[0]["rule"] == "not_null"
        assert rules[0]["column"] == "email"
        assert rules[1]["rule"] == "unique"
        assert rules[2]["rule"] == "min"
        assert rules[2]["params"]["min"] == "0"
        assert rules[3]["rule"] == "range"
        assert rules[4]["rule"] == "row_count"
        assert rules[4]["params"]["min"] == "100"

    def test_sink_db(self):
        with Pipeline("test") as p:
            n = sink_db("DWH", table="fact_revenue", mode="append", conn_id="pg")

        node = p._nodes[n.node_id]
        assert node["type"] == "sink_db"
        assert node["config"]["table"] == "fact_revenue"

    def test_sink_file(self):
        with Pipeline("test") as p:
            n = sink_file("Out", path="/out.csv", format="csv", compress="gzip", part_size_mb=64)
            plain = sink_file("Plain", path="/plain.csv")

        node = p._nodes[n.node_id]
        assert node["config"]["compress"] == "gzip"
        assert node["config"]["part_size_mb"] == 64
        assert "part_size_mb" not in p._nodes[plain.node_id]["config"]

    def test_sink_api(self):
        with Pipeline("test") as p:
            n = sink_api("Webhook", url="https://hooks.slack.com", body='{"text":"hi"}')

        node = p._nodes[n.node_id]
        assert node["config"]["url"] == "https://hooks.slack.com"


class TestJoinKeys:
    """brokoli-sdk#51: explicit left_key/right_key, replacing the
    undocumented on='left=right' magic-string split as the primary API.
    """

    def test_left_key_only_defaults_right_key(self):
        with Pipeline("test") as p:
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            j = join("Merge", a, b, left_key="user_id")

        node = p._nodes[j.node_id]
        assert node["config"]["left_key"] == "user_id"
        assert node["config"]["right_key"] == "user_id"

    def test_left_key_and_right_key_differ(self):
        with Pipeline("test") as p:
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            j = join("Merge", a, b, left_key="id", right_key="user_id")

        node = p._nodes[j.node_id]
        assert node["config"]["left_key"] == "id"
        assert node["config"]["right_key"] == "user_id"

    def test_on_still_works_same_name(self):
        with Pipeline("test") as p:
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            j = join("Merge", a, b, on="user_id")

        node = p._nodes[j.node_id]
        assert node["config"]["left_key"] == "user_id"
        assert node["config"]["right_key"] == "user_id"

    def test_on_and_left_key_together_raises(self):
        with Pipeline("test") as p:
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            with pytest.raises(PipelineError, match="not both"):
                join("Merge", a, b, on="id", left_key="id")

    def test_on_split_form_with_empty_side_raises(self):
        with Pipeline("test") as p:
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            with pytest.raises(PipelineError, match="non-empty name"):
                join("Merge", a, b, on="id=")

    def test_a_column_named_with_equals_is_unambiguous_via_left_key(self):
        # The exact silent-mis-split case the split-string form couldn't
        # express: a column literally named "a=b", same name both sides.
        with Pipeline("test") as p:
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            j = join("Merge", a, b, left_key="a=b")

        node = p._nodes[j.node_id]
        assert node["config"]["left_key"] == "a=b"
        assert node["config"]["right_key"] == "a=b"

    def test_collision_policy_and_right_alias_are_emitted(self):
        with Pipeline("test") as p:
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            j = join(
                "Merge",
                a,
                b,
                on="id",
                collision_policy="alias",
                right_alias="customer",
            )

        node = p._nodes[j.node_id]
        assert node["config"]["collision_policy"] == "alias"
        assert node["config"]["right_alias"] == "customer"

    def test_alias_collision_policy_requires_right_alias(self):
        with Pipeline("test"):
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            with pytest.raises(PipelineError, match="right_alias"):
                join("Merge", a, b, on="id", collision_policy="alias")

    def test_unknown_collision_policy_is_rejected(self):
        with Pipeline("test"):
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            with pytest.raises(PipelineError, match="collision_policy"):
                join("Merge", a, b, on="id", collision_policy="rename")


class TestTaskDecorator:
    def test_task_basic(self):
        with Pipeline("test") as p:
            src = source_db("Source", query="SELECT 1")

            @task("My Task")
            def process(df):
                return df

            result = process(src)

        assert len(p._nodes) == 2
        node = list(p._nodes.values())[1]
        assert node["type"] == "code"
        assert "def process" in node["config"]["script"]

    def test_task_with_retries(self):
        with Pipeline("test") as p:

            @task("Risky", retries=3, retry_backoff="exponential")
            def risky(df):
                return df

            risky()

        node = list(p._nodes.values())[0]
        assert node["config"]["max_retries"] == 3

    def test_task_no_args_decorator(self):
        with Pipeline("test") as p:

            @task
            def my_func(df):
                return df

            my_func()

        node = list(p._nodes.values())[0]
        assert node["name"] == "My Func"  # auto-generated from function name

    def test_task_source_extraction(self):
        with Pipeline("test") as p:

            @task("Feature Eng")
            def build_features(df):
                """Compute features."""
                df["score"] = df["a"] * 0.5
                return df

            build_features()

        node = list(p._nodes.values())[0]
        code = node["config"]["script"]
        assert "def build_features" in code
        assert 'df["score"]' in code


class TestConditionDecorator:
    def test_condition_rejected_before_graph_mutation(self):
        with Pipeline("test") as p:
            src = source_db("Source", query="SELECT 1")

            @condition("Has data?")
            def has_data(df) -> bool:
                return len(df) > 0

            with pytest.raises(PipelineError, match="runtime input contract"):
                has_data(src)

        assert len(p._nodes) == 1
        assert p._edges == []


class TestAutoLayout:
    def test_layout_positions(self):
        with Pipeline("test") as p:
            a = source_db("A", query="SELECT 1")
            b = transform("B", a)
            c = sink_db("C", b, table="out")

        data = p.to_json()
        positions = {n["id"]: n["position"] for n in data["nodes"]}
        # First node should be leftmost
        assert positions[a.node_id]["x"] < positions[b.node_id]["x"]
        assert positions[b.node_id]["x"] < positions[c.node_id]["x"]

    def test_parallel_layout(self):
        with Pipeline("test") as p:
            a = source_db("A", query="SELECT 1")
            b = source_db("B", query="SELECT 2")
            j = join("J", a, b, on="id")

        data = p.to_json()
        positions = {n["id"]: n["position"] for n in data["nodes"]}
        # Sources should be at same x, different y
        assert positions[a.node_id]["x"] == positions[b.node_id]["x"]
        assert positions[a.node_id]["y"] != positions[b.node_id]["y"]
        # Join should be to the right
        assert positions[j.node_id]["x"] > positions[a.node_id]["x"]


class TestToJson:
    def test_full_pipeline_json(self):
        with Pipeline(
            "revenue_etl",
            description="Daily revenue",
            schedule="0 6 * * *",
            sla="07:30 UTC",
            tags=["revenue"],
            depends_on=["upstream"],
        ) as p:
            orders = source_db("Orders", query="SELECT * FROM orders", conn_id="prod", retries=3)
            cleaned = transform("Clean", orders, rules=["drop_null(id)"])
            validated = quality_check("Validate", cleaned, rules=["unique(id)", "not_null(amount)"])
            validated >> [
                sink_db("DWH", table="fact_orders", conn_id="dwh"),
                sink_file("Backup", path="/backup/orders.csv"),
            ]

        data = p.to_json()

        # Structure
        assert data["name"] == "revenue_etl"
        assert data["description"] == "Daily revenue"
        assert data["schedule"] == "0 6 * * *"
        assert data["sla_deadline"] == "07:30"
        assert data["tags"] == ["revenue"]
        assert data["depends_on"] == ["upstream"]

        # Nodes
        assert len(data["nodes"]) == 5
        types = {n["type"] for n in data["nodes"]}
        assert types == {"source_db", "transform", "quality_check", "sink_db", "sink_file"}

        # Edges: orders→clean, clean→validate, validate→dwh, validate→backup
        assert len(data["edges"]) == 4

        # All nodes have positions
        for n in data["nodes"]:
            assert "position" in n
            assert "x" in n["position"]
            assert "y" in n["position"]

        # JSON serializable
        json.dumps(data)


class TestComplexPipeline:
    def test_multi_source_join_fanout(self):
        """3 sources → 2 joins → quality → condition → fan-out."""
        with Pipeline("complex") as p:
            crm = source_db("CRM", query="SELECT * FROM customers")
            billing = source_db("Billing", query="SELECT * FROM billing")
            usage = source_api("Usage", url="https://api/usage")

            merged = join("Join CRM+Billing", crm, billing, on="id=customer_id", how="left")
            enriched = join("Enrich", merged, usage, on="id=user_id", how="left")

            checked = quality_check("Validate", enriched, rules=["unique(id)", "not_null(email)"])

            gate = condition_node("Has data?", "row_count > 0", checked)
            gate.when(
                [
                    sink_db("Write DWH", table="customer_360"),
                    sink_file("S3 Backup", path="/backup/c360.csv"),
                ]
            )
            gate.otherwise(sink_api("Alert", url="https://hooks.slack.com"))

        data = p.to_json()
        assert len(data["nodes"]) == 10
        assert len(data["edges"]) == 9
        assert data["ir_version"] == "2.1"
        json.dumps(data)  # serializable


class TestNewNodeTypes:
    """Tests for dbt, notify, migrate, and condition_node."""

    def test_dbt_node(self):
        with Pipeline("dbt-test") as p:
            raw = source_db("Extract", query="SELECT * FROM raw.events", conn_id="warehouse")
            models = dbt(
                "Transform Models",
                command="build",
                select="staging.events marts.revenue",
                project_dir="/app/dbt",
                target="prod",
            )
            raw >> models

        data = p.to_json()
        assert len(data["nodes"]) == 2
        assert len(data["edges"]) == 1

        dbt_node = next(n for n in data["nodes"] if n["type"] == "dbt")
        assert dbt_node["name"] == "Transform Models"
        assert dbt_node["config"]["command"] == "build"
        assert dbt_node["config"]["select"] == "staging.events marts.revenue"
        assert dbt_node["config"]["project_dir"] == "/app/dbt"
        assert dbt_node["config"]["target"] == "prod"
        json.dumps(data)

    def test_dbt_default_command(self):
        with Pipeline("dbt-defaults") as p:
            dbt("Run All")

        data = p.to_json()
        node = data["nodes"][0]
        assert node["config"]["command"] == "run"

    def test_notify_slack(self):
        with Pipeline("notify-test") as p:
            data_node = source_api("Fetch", url="https://api.example.com/data")
            alert = notify(
                "Alert Team",
                input=data_node,
                notify_type="slack",
                webhook_url="https://hooks.slack.com/services/T/B/X",
                message="Pipeline {{pipeline}} done: {{rows}} rows",
                channel="#data-alerts",
            )

        data = p.to_json()
        assert len(data["nodes"]) == 2
        assert len(data["edges"]) == 1

        n = next(n for n in data["nodes"] if n["type"] == "notify")
        assert n["config"]["notify_type"] == "slack"
        assert n["config"]["webhook_url"] == "https://hooks.slack.com/services/T/B/X"
        assert n["config"]["channel"] == "#data-alerts"
        assert "{{pipeline}}" in n["config"]["message"]
        json.dumps(data)

    def test_notify_webhook(self):
        with Pipeline("webhook-test") as p:
            notify("Ping", webhook_url="https://example.com/webhook")

        data = p.to_json()
        node = data["nodes"][0]
        assert node["config"]["notify_type"] == "webhook"

    def test_migrate_node(self):
        with Pipeline("migrate-test") as p:
            migrate(
                "Sync Users",
                source_uri="postgres://src/db",
                target_uri="postgres://dst/db",
                query="SELECT * FROM users WHERE updated > '2024-01-01'",
                table="users_mirror",
                mode="upsert",
            )

        data = p.to_json()
        node = data["nodes"][0]
        assert node["type"] == "migrate"
        assert node["config"]["source_uri"] == "postgres://src/db"
        assert node["config"]["dest_uri"] == "postgres://dst/db"
        assert node["config"]["dest_table"] == "users_mirror"
        assert node["config"]["source_query"] == "SELECT * FROM users WHERE updated > '2024-01-01'"
        assert node["config"]["mode"] == "upsert"
        json.dumps(data)

    def test_condition_node(self):
        with Pipeline("cond-test") as p:
            src = source_db("Fetch", query="SELECT * FROM t")
            check = condition_node("Has Data?", expression="row_count > 0", input=src)

        data = p.to_json()
        assert len(data["nodes"]) == 2
        node = next(n for n in data["nodes"] if n["type"] == "condition")
        assert node["config"]["expression"] == "row_count > 0"
        assert data["ir_version"] == "2.0"
        json.dumps(data)

    def test_condition_node_serializes_true_false_and_fanout(self):
        with Pipeline("conditional") as p:
            src = source_db("Fetch", query="SELECT * FROM t")
            gate = condition_node("Has Data?", "row_count > 0", src)
            yes_a = sink_db("Primary", table="events")
            yes_b = sink_file("Backup", path="/events.csv")
            no = notify("Empty", webhook_url="https://example.test/hook")
            gate.when([yes_a, yes_b])
            gate.otherwise(no)

        data = p.to_json()
        assert data["ir_version"] == "2.1"
        edges = {(edge["from"], edge["to"]): edge for edge in data["edges"]}
        assert "condition" not in edges[(src.node_id, gate.node_id)]
        assert edges[(gate.node_id, yes_a.node_id)]["condition"] is True
        assert edges[(gate.node_id, yes_b.node_id)]["condition"] is True
        assert edges[(gate.node_id, no.node_id)]["condition"] is False

        import yaml

        yaml_edges = yaml.safe_load(p.to_yaml())["edges"]
        assert any(edge.get("condition") is True for edge in yaml_edges)
        assert any(edge.get("condition") is False for edge in yaml_edges)

    def test_condition_node_rejects_missing_input_and_expression(self):
        with Pipeline("conditional"):
            no_input = condition_node("No input", "always_true")
            with pytest.raises(PipelineError, match="exactly one input"):
                no_input.when(notify("Target", webhook_url="https://example.test"))

        with Pipeline("conditional"):
            src = source_db("Fetch", query="SELECT 1")
            no_expression = condition_node("No expression", input=src)
            with pytest.raises(PipelineError, match="non-empty expression"):
                no_expression.when(notify("Target", webhook_url="https://example.test"))

    def test_condition_node_rejects_nested_routing(self):
        with Pipeline("conditional"):
            src = source_db("Fetch", query="SELECT 1")
            outer = condition_node("Outer", "always_true", src)
            inner = condition_node("Inner", "always_false", src)
            with pytest.raises(PipelineError, match="Nested conditional routing"):
                outer.when(inner)

        with Pipeline("conditional"):
            src = source_db("Fetch", query="SELECT 1")
            outer = condition_node("Outer", "always_true", src)
            inner = condition_node("Inner", "always_false", outer)
            with pytest.raises(PipelineError, match="Nested conditional routing"):
                inner.otherwise(notify("Target", webhook_url="https://example.test"))

    def test_condition_branch_rejects_rshift_chains(self):
        # brokoli-sdk#81: when(a >> b) receives b (>> returns its right
        # side), so the branch edge would land on the chain's tail and
        # leave a with no input -- silently, since nothing downstream
        # errors. The guard turns the silent misroute into a loud one.
        with Pipeline("conditional") as p:
            src = source_db("Fetch", query="SELECT 1")
            gate = condition_node("Gate", "row_count > 0", src)
            with pytest.raises(PipelineError, match="already has input"):
                gate.when(
                    transform("Shape", rules=[{"type": "rename", "mapping": {"a": "b"}}])
                    >> sink_file("Load", path="/out.csv")
                )
        # The refused branch left no condition edge behind.
        assert not any(cond is not None for _, _, cond, *_ in p._edges)

        # otherwise() shares _route, so one guard covers both.
        with Pipeline("conditional"):
            src = source_db("Fetch", query="SELECT 1")
            gate = condition_node("Gate", "row_count > 0", src)
            with pytest.raises(PipelineError, match="already has input"):
                gate.otherwise(
                    transform("Shape", rules=[{"type": "rename", "mapping": {"a": "b"}}])
                    >> sink_file("Load", path="/out.csv")
                )

        # The list form catches a chained item among sound ones.
        with Pipeline("conditional"):
            src = source_db("Fetch", query="SELECT 1")
            gate = condition_node("Gate", "row_count > 0", src)
            clean = notify("Clean", webhook_url="https://example.test")
            with pytest.raises(PipelineError, match="already has input"):
                gate.when(
                    [
                        clean,
                        transform("Shape", rules=[{"type": "rename", "mapping": {"a": "b"}}])
                        >> sink_file("Load", path="/out.csv"),
                    ]
                )

    def test_condition_branch_rejects_targets_fed_from_elsewhere(self):
        # A target already fed by another node makes skip propagation
        # ambiguous (would the false branch skip a node the true path
        # still feeds?), so it is refused for the same reason.
        with Pipeline("conditional"):
            src = source_db("Fetch", query="SELECT 1")
            gate = condition_node("Gate", "row_count > 0", src)
            fed = transform("Shape", src, rules=[{"type": "rename", "mapping": {"a": "b"}}])
            with pytest.raises(PipelineError, match="already has input"):
                gate.when(fed)

    def test_condition_branches_still_converge_downstream(self):
        # The supported shape stays supported: route each branch to its
        # entry node, chain from it, and converge after the decision.
        with Pipeline("conditional") as p:
            src = source_db("Fetch", query="SELECT 1")
            gate = condition_node("Gate", "row_count > 0", src)
            shaped = transform("Shape", rules=[{"type": "rename", "mapping": {"a": "b"}}])
            gate.when(shaped)
            fallback = notify("Empty", webhook_url="https://example.test")
            gate.otherwise(fallback)
            final = sink_file("Load", path="/out.csv")
            shaped >> final
            fallback >> final

        edges = {(f, t): c for f, t, c, *_ in p._edges}
        assert edges[(gate.node_id, shaped.node_id)] is True
        assert edges[(gate.node_id, fallback.node_id)] is False
        assert (shaped.node_id, final.node_id) in edges
        assert (fallback.node_id, final.node_id) in edges

    def test_condition_node_rejects_cross_pipeline_input(self):
        with Pipeline("first") as first:
            src = source_db("Fetch", query="SELECT 1")

        with Pipeline("second") as second:
            with pytest.raises(PipelineError, match="different pipelines"):
                condition_node("Gate", "always_true", src)

        assert len(first._nodes) == 1
        assert second._nodes == {}
        assert second._edges == []

    def test_condition_branch_addition_is_atomic(self):
        with Pipeline("conditional") as p:
            src = source_db("Fetch", query="SELECT 1")
            gate = condition_node("Gate", "always_true", src)
            true_target = notify("True", webhook_url="https://example.test/true")
            untouched = notify("Untouched", webhook_url="https://example.test/untouched")
            gate.when(true_target)

            with pytest.raises(PipelineError, match="multiple branches"):
                gate.otherwise([untouched, true_target])
            with pytest.raises(PipelineError, match="at least one destination"):
                gate.otherwise([])

        assert not any(
            from_id == gate.node_id and to_id == untouched.node_id for from_id, to_id, *_ in p._edges
        )

    def test_condition_branch_rollback_removes_lazy_nodes(self):
        with Pipeline("foreign"):
            foreign = notify("Foreign", webhook_url="https://example.test/foreign")

        with Pipeline("conditional") as p:
            src = source_db("Fetch", query="SELECT 1")
            gate = condition_node("Gate", "always_true", src)

            @task("Lazy")
            def lazy(rows):
                return rows

            with pytest.raises(PipelineError, match="cross pipeline boundaries"):
                gate.when([lazy, foreign])

        assert all(node["name"] != "Lazy" for node in p._nodes.values())
        assert lazy._auto_ref is None

        with Pipeline("foreign lazy") as foreign_pipeline:

            @task("Foreign Lazy")
            def foreign_lazy(rows):
                return rows

        with Pipeline("conditional") as local_pipeline:
            src = source_db("Fetch", query="SELECT 1")
            gate = condition_node("Gate", "always_true", src)
            with pytest.raises(PipelineError, match="cross pipeline boundaries"):
                gate.when(foreign_lazy)

        assert foreign_pipeline._nodes == {}
        assert foreign_lazy._auto_ref is None
        assert len(local_pipeline._nodes) == 2

    def test_full_pipeline_with_dbt_and_notify(self):
        """End-to-end: extract → dbt → quality → notify."""
        with Pipeline("Full Analytics", schedule="0 5 * * *") as p:
            raw = source_db("Extract Events", query="SELECT * FROM raw.events", conn_id="warehouse")

            models = dbt(
                "dbt Build",
                command="build",
                select="staging.events marts.revenue",
                project_dir="/app/dbt",
                target="prod",
            )
            raw >> models

            qc = quality_check(
                "Validate",
                input=models,
                rules=[
                    "not_null(revenue)",
                    "min(revenue, 0)",
                    "row_count(min=1)",
                ],
            )

            done = notify(
                "Slack: Done",
                input=qc,
                notify_type="slack",
                webhook_url="https://hooks.slack.com/T/B/X",
                message="Analytics pipeline completed: {{rows}} rows",
                channel="#analytics",
            )

        data = p.to_json()
        assert len(data["nodes"]) == 4
        assert len(data["edges"]) == 3
        assert data["schedule"] == "0 5 * * *"
        types = {n["type"] for n in data["nodes"]}
        assert types == {"source_db", "dbt", "quality_check", "notify"}
        json.dumps(data)


class TestRetryTimeoutParity:
    """brokoli-sdk#48: max_retries/retry_backoff/retry_delay/timeout are
    generic per-node engine knobs (read for every node type by the runner),
    but historically only source_db/source_api/sink_db exposed a subset of
    them. Every node factory should accept and compile all four the same
    way -- spot-check a representative factory from each prior state
    (had none, had some, had all) rather than every one of the twelve.
    """

    def test_previously_bare_factory_gets_all_four(self):
        # transform() had none of these before.
        with Pipeline("t") as p:
            n = transform(
                "Clean",
                rules=[{"type": "drop_columns", "columns": ["x"]}],
                retries=2,
                retry_backoff="exponential",
                retry_delay=500,
                timeout=45,
            )

        config = p._nodes[n.node_id]["config"]
        assert config["max_retries"] == 2
        assert config["retry_backoff"] == "exponential"
        assert config["retry_delay"] == 500
        assert config["timeout"] == 45

    def test_sink_db_gains_retry_backoff_and_retry_delay(self):
        # sink_db previously mapped retries -> max_retries only, with no
        # retry_backoff (inconsistent with source_db/source_api) and no
        # retry_delay/timeout at all.
        with Pipeline("t") as p:
            n = sink_db("Write", table="t", conn_id="pg", retries=3, retry_delay=1000, timeout=60)

        config = p._nodes[n.node_id]["config"]
        assert config["max_retries"] == 3
        assert config["retry_backoff"] == "exponential"
        assert config["retry_delay"] == 1000
        assert config["timeout"] == 60

    def test_omitted_by_default(self):
        with Pipeline("t") as p:
            n = notify("N", webhook_url="https://example.test")

        config = p._nodes[n.node_id]["config"]
        for key in ("max_retries", "retry_backoff", "retry_delay", "timeout"):
            assert key not in config

    def test_code_timeout(self):
        with Pipeline("t") as p:
            n = code_node(
                "Run", script="output_data = {'columns': columns, 'rows': rows}", timeout=90
            )

        assert p._nodes[n.node_id]["config"]["timeout"] == 90

    def test_sink_api_batch_size_and_basic_auth(self):
        with Pipeline("t") as p:
            n = sink_api(
                "Post",
                url="https://example.test/ingest",
                batch_size=250,
                auth_user="svc",
                auth_password="secret",
            )

        config = p._nodes[n.node_id]["config"]
        assert config["batch_size"] == 250
        assert config["auth_user"] == "svc"
        assert config["auth_password"] == "secret"

    def test_sink_api_conn_id(self):
        # brokoli-sdk#48 shipped without this parameter because the engine's
        # connection resolver had no case for sink_api yet (a conn_id would
        # have compiled but been silently ignored server-side); fixed in
        # brokoli#137, so this is now real.
        with Pipeline("t") as p:
            n = sink_api("Post", conn_id="external-api", url="/events")

        config = p._nodes[n.node_id]["config"]
        assert config["conn_id"] == "external-api"

    def test_sink_api_conn_id_accepts_typed_connection(self):
        with Pipeline("t") as p:
            n = sink_api("Post", conn_id=Connection("external-api"), url="/events")

        config = p._nodes[n.node_id]["config"]
        assert config["conn_id"] == "external-api"

    def test_migrate_dialect_chunk_size_create_table(self):
        with Pipeline("t") as p:
            n = migrate(
                "Copy",
                source_conn_id="a",
                target_conn_id="b",
                query="SELECT 1",
                table="dst",
                dialect="postgres",
                chunk_size=1000,
                create_table=True,
            )

        config = p._nodes[n.node_id]["config"]
        assert config["dialect"] == "postgres"
        assert config["chunk_size"] == 1000
        assert config["create_table"] is True

    def test_all_twelve_factories_compile_with_retry_timeout_set(self):
        """Every factory that gained the parameters actually accepts them --
        catches a signature typo that per-factory spot checks might miss."""
        with Pipeline("all", pipeline_id="all") as p:
            a = source_db("A", conn_id="pg", query="SELECT 1", retries=1, timeout=5)
            b = source_api("B", url="https://x", retries=1, timeout=5)
            c = source_file("C", path="/x.csv", retries=1, timeout=5)
            j = join("J", left=a, right=b, on="id", retries=1, timeout=5)
            t = transform(
                "T",
                input=j,
                rules=[{"type": "drop_columns", "columns": ["y"]}],
                retries=1,
                timeout=5,
            )
            q = quality_check("Q", input=t, rules=["not_null(id)"], retries=1, timeout=5)
            cd = code_node(
                "CD",
                input=q,
                script="output_data={'columns':columns,'rows':rows}",
                retries=1,
                timeout=5,
            )
            sd = sink_db("SD", input=cd, table="t", conn_id="pg", retries=1, timeout=5)
            sf = sink_file("SF", input=cd, path="/out.csv", retries=1, timeout=5)
            sa = sink_api("SA", input=cd, url="https://y", retries=1, timeout=5)
            dt = dbt("DT", input=cd, retries=1, timeout=5)
            notify("NT", input=dt, webhook_url="https://z", retries=1, timeout=5)
            migrate(
                "MG",
                source_conn_id="pg",
                target_conn_id="pg",
                query="SELECT 1",
                table="t2",
                retries=1,
                timeout=5,
            )

        data = p.to_json()
        assert len(data["nodes"]) == 13
        for node in data["nodes"]:
            assert node["config"]["max_retries"] == 1
            assert node["config"]["timeout"] == 5
        json.dumps(data)


class TestSinkDBTruncate:
    """truncate changes which lock an overwrite takes, so it is opt-in.

    TRUNCATE blocks anything reading the table for the whole load, where
    DELETE lets readers keep seeing the previous contents. A node that did
    not ask for it must not carry it.
    """

    def _sink_config(self, **kwargs):
        with Pipeline("truncate_test") as p:
            sink_db("Write", table="t", mode="overwrite", conn_id="c", **kwargs)
        return p.to_json()["nodes"][0]["config"]

    def test_absent_by_default(self):
        assert "truncate" not in self._sink_config()

    def test_carried_when_requested(self):
        assert self._sink_config(truncate=True)["truncate"] is True

    def test_explicit_false_is_carried(self):
        # Distinguishable from unset, so an author can be explicit and a
        # future default change cannot silently flip their pipeline.
        assert self._sink_config(truncate=False)["truncate"] is False

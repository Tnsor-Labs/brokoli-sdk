"""The options of ``migrate`` for incremental copies, CDC, drift and bad rows."""

import pytest

from brokoli import Pipeline, migrate, sink_db, source_file
from brokoli.compatibility import ServerCapabilities, node_type_problems
from brokoli.validation import validate_pipeline

ENDS = {"source_conn_id": "shop", "target_conn_id": "warehouse", "table": "orders"}
UPSERT = {"query": "SELECT * FROM orders", "mode": "upsert", "key_columns": ["id"], **ENDS}


def _pipeline(**options):
    with Pipeline("p", pipeline_id="p") as p:
        migrate("Copy", **options)
    return p


def _config(**options):
    return _pipeline(**options).to_json()["nodes"][0]["config"]


NEW_KEYS = {
    "incremental", "cursor_column", "cursor_null_policy", "drift_policy",
    "delete_policy", "route_rejects", "cdc", "source_table", "cdc_max_batch",
}  # fmt: skip


def test_an_ordinary_copy_does_not_carry_the_options():
    assert not NEW_KEYS & _config(**UPSERT).keys()


def test_a_cursor_column_makes_the_copy_incremental():
    config = _config(**UPSERT, cursor_column="updated_at", cursor_null_policy="stop")
    assert config["incremental"] is True
    assert config["cursor_column"] == "updated_at"
    assert config["cursor_null_policy"] == "stop"


def test_drift_deletes_and_rejects():
    options = {"drift_policy": "ignore", "delete_policy": "soft_delete", "route_rejects": True}
    config = _config(**UPSERT, create_table=True, **options)
    assert {k: config[k] for k in options} == options


def test_cdc_copies_the_whole_table_unless_told_otherwise():
    options = {"cdc": True, "source_table": "public.orders", "key_columns": ["id"], **ENDS}
    config = _config(**options, cdc_max_batch=500)
    assert config["source_query"] == "SELECT * FROM public.orders"
    assert (config["cdc"], config["cdc_max_batch"]) == (True, 500)
    assert _config(**options, query="SELECT id FROM public.orders")["source_query"] == (
        "SELECT id FROM public.orders"
    )


CDC = {"cdc": True, "source_table": "orders", "key_columns": ["id"], **ENDS}
PARTITION = {"column": "id", "strategy": "numeric", "boundaries": [0, 10, 20]}


@pytest.mark.parametrize(
    ("options", "field"),
    [
        ({**UPSERT, "cursor_column": "a.b"}, "cursor_column"),
        ({**UPSERT, "cursor_column": "upd", "mode": "append"}, "mode"),
        ({**UPSERT, "cursor_column": "upd", "mode": "overwrite"}, "mode"),
        ({**UPSERT, "cursor_column": "upd", "cursor_null_policy": "skip"}, "cursor_null_policy"),
        ({**UPSERT, "cursor_column": "upd", "delete_policy": "soft_delete"}, "delete_policy"),
        ({**UPSERT, "delete_policy": "hard"}, "delete_policy"),
        ({"query": "q", "delete_policy": "soft_delete", **ENDS}, "key_columns"),
        ({**UPSERT, "drift_policy": "drop", "create_table": True}, "drift_policy"),
        ({**CDC, "source_table": ""}, "source_table"),
        ({**CDC, "key_columns": []}, "key_columns"),
        ({**CDC, "cursor_column": "upd", "mode": "upsert"}, "cdc"),
        ({**UPSERT, "partition": PARTITION, "cursor_column": "id"}, "partition"),
        ({**CDC, "mode": "upsert", "partition": PARTITION}, "partition"),
    ],
)
def test_what_the_server_cannot_do_is_refused(options, field):
    assert [e.field for e in validate_pipeline(_pipeline(**options)).errors] == [field]


@pytest.mark.parametrize("options", [UPSERT, CDC, {**UPSERT, "cursor_column": "upd"},
                                     {**UPSERT, "partition": PARTITION}])  # fmt: skip
def test_what_it_can_do_is_accepted(options):
    assert validate_pipeline(_pipeline(**options)).errors == []


def test_drift_policy_without_create_table_is_a_warning():
    warnings = validate_pipeline(_pipeline(**UPSERT, drift_policy="fail")).warnings
    assert "drift_policy" in [w.field for w in warnings]


def _sink(**options):
    with Pipeline("p", pipeline_id="p") as p:
        sink_db("Copy", source_file("In", path="in.csv"), table="t", conn_id="c", **options)
    return p


@pytest.mark.parametrize("build", [lambda **o: _pipeline(**ENDS, query="q", **o), _sink])
def test_which_row_of_a_key_an_upsert_writes(build):
    def checked(**options):
        pipeline = build(**options)
        result = validate_pipeline(pipeline)
        problems = [[p.field for p in found] for found in (result.errors, result.warnings)]
        return pipeline.to_json()["nodes"][-1]["config"].get("dedup_policy"), *problems

    upsert = {"mode": "upsert", "key_columns": ["id"]}
    assert checked(**upsert) == (None, [], [])
    for policy in ("latest", "first", "fail", "${param.policy}"):
        assert checked(**upsert, dedup_policy=policy) == (policy, [], [])
    assert checked(**upsert, dedup_policy="last") == ("last", ["dedup_policy"], [])
    assert checked(mode="append", dedup_policy="first") == ("first", [], ["dedup_policy"])


@pytest.mark.parametrize("upsert_endpoint", [True, False])
def test_an_older_server_is_refused_because_it_ignores_them(upsert_endpoint):
    server = ServerCapabilities(("2.0",), pipeline_upsert=upsert_endpoint)
    payload = _pipeline(**UPSERT, cursor_column="upd").to_json()
    refused = "this server ignores cursor_column on migrate nodes; upgrade it to 0.29.0"
    assert (refused in node_type_problems(payload, server)) is not upsert_endpoint
    with Pipeline("q", pipeline_id="q") as q:
        source_file("In", path="in.csv")
        migrate("Copy", **UPSERT)
    assert node_type_problems(q.to_json(), server) == []

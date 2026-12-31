"""Connections and variables on the client, ``call``, and the options that had
no parameter."""

import json

import pytest

from brokoli import Pipeline, Variable, call, code, sink_file, source_file
from brokoli.client import APIError, Client
from brokoli.compatibility import required_execution_features
from brokoli.validation import validate_pipeline


class _Client(Client):
    """Records requests; ``known`` are the connections that exist."""

    def __init__(self, *known):
        super().__init__("http://x", api_key="k")
        self.known, self.sent = known, []

    def _request(self, method, path, *, body=None, query=None):
        self.sent.append((method, path, body))
        if method == "PUT" and path.rsplit("/", 1)[1] not in self.known:
            raise APIError("no such connection", status=404)
        return body


def test_a_connection_is_replaced_when_it_exists():
    client = _Client("warehouse")
    client.save_connection(
        "Warehouse", "postgres", host="db", port=5432, extra={"sslmode": "require"}
    )
    ((method, path, body),) = client.sent
    assert (method, path) == ("PUT", "/api/connections/warehouse")
    assert body["conn_id"] == "warehouse"
    assert json.loads(body["extra"]) == {"sslmode": "require"}
    assert "password" not in body, "the stored password would be cleared"


def test_and_created_when_it_does_not():
    client = _Client()
    client.save_connection("sftp", "sftp", password="pw", host_key="ssh-ed25519 AAAA")
    assert [(m, p) for m, p, _ in client.sent] == [
        ("PUT", "/api/connections/sftp"),
        ("POST", "/api/connections"),
    ]
    assert client.sent[1][2]["password"] == "pw"
    assert client.sent[1][2]["host_key"] == "ssh-ed25519 AAAA"


def test_another_refusal_does_not_create_a_second_connection():
    class Refusing(_Client):
        def _request(self, method, path, *, body=None, query=None):
            self.sent.append((method, path, body))
            raise APIError("not allowed", status=403)

    client = Refusing()
    with pytest.raises(APIError, match="not allowed"):
        client.save_connection("warehouse", "postgres")
    assert len(client.sent) == 1


@pytest.mark.parametrize(
    ("value", "kwargs", "text", "kind"),
    [
        ("emea", {}, "emea", "string"),
        (50, {}, "50", "number"),
        ({"a": 1}, {}, '{"a": 1}', "json"),
        (True, {}, "true", "string"),
        ("s3cret", {"type": "secret"}, "s3cret", "secret"),
    ],
)
def test_a_variable_has_the_type_of_its_value(value, kwargs, text, kind):
    client = _Client()
    client.set_variable("k", value, **kwargs)
    body = client.sent[0][2]
    assert (body["value"], body["type"]) == (text, kind)


def _errors(p):
    return [e.field for e in validate_pipeline(p).errors]


def test_call_takes_a_pipeline_or_its_id():
    with Pipeline("Load regions", pipeline_id="load-regions") as child:
        code("Work", script="output_data = {'columns': ['a'], 'rows': []}")
    with Pipeline("Nightly", pipeline_id="nightly") as p:
        regions = call("Regions", child)
        orders = call("Orders", "load-orders", params={"date": "${run.date}"})
        (regions | orders) >> code("After", script="output_data = input_data")
    nodes = {n["name"]: n for n in p.to_json()["nodes"]}
    assert nodes["Regions"]["type"] == "call"
    assert nodes["Regions"]["config"] == {"pipeline_id": "load-regions"}
    assert nodes["Orders"]["config"]["params"] == {"date": "${run.date}"}
    assert _errors(p) == []
    assert "call" in required_execution_features(p.to_json())


def test_the_parameters_of_a_call_are_sent_as_text():
    with Pipeline("p", pipeline_id="p") as p:
        call(
            "Orders",
            "load-orders",
            params={"day": 20261014, "full": True, "region": Variable("region")},
        )
    config = p.to_json()["nodes"][0]["config"]
    assert config["params"] == {"day": "20261014", "full": "true", "region": "${var.region}"}


def test_a_call_can_be_tried_again():
    with Pipeline("p", pipeline_id="p") as p:
        call("Orders", "load-orders", retries=2, retry_backoff="fixed", retry_delay=5000)
    assert p.to_json()["nodes"][0]["config"] == {
        "pipeline_id": "load-orders",
        "max_retries": 2,
        "retry_backoff": "fixed",
        "retry_delay": 5000,
    }
    assert _errors(p) == []


def test_call_needs_a_pipeline():
    with Pipeline("p", pipeline_id="p") as p:
        call("Nothing", "")
    assert _errors(p) == ["pipeline_id"]


def test_calls_can_be_ordered_or_stand_alone():
    with Pipeline("p", pipeline_id="p") as p:
        first = call("Regions", "load-regions")
        second = call("Orders", "load-orders")
        (first | second) >> call("Report", "build-report")
        call("Apart", "clean-up")
    assert _errors(p) == []
    assert validate_pipeline(p).warnings == []


def test_on_node_failure_is_a_hook():
    with Pipeline("p", pipeline_id="p", on_node_failure="https://ops.example/hook") as p:
        source_file("In", path="a.csv")
    assert p.to_json()["hooks"] == {
        "on_node_failure": {"type": "webhook", "url": "https://ops.example/hook", "enabled": True}
    }


def _sql_file(**options):
    with Pipeline("p", pipeline_id="p") as p:
        sink_file("Out", source_file("In", path="a.csv"), **options)
    return p


def test_the_settings_of_an_sql_file():
    options = {"table": "customers", "dialect": "postgres", "create_table": True, "batch_size": 50}
    p = _sql_file(path="seed.sql", format="sql", **options)
    config = p.to_json()["nodes"][1]["config"]
    assert {k: config[k] for k in options} == options
    assert not validate_pipeline(p).warnings


def test_and_a_warning_when_the_file_is_not_sql():
    warnings = validate_pipeline(_sql_file(path="out.csv", format="csv", table="t")).warnings
    assert [w.field for w in warnings] == ["table"]

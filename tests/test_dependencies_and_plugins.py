"""Dependencies on other pipelines, default params, and nodes from plugins."""

from datetime import timedelta

import pytest

from brokoli import Dependency, Pipeline, Variable, plugin, sink_file, source_file
from brokoli.client import APIError, Client
from brokoli.compatibility import ServerCapabilities, node_type_problems
from brokoli.exceptions import PipelineError
from brokoli.validation import validate_pipeline


def _document(**options):
    with Pipeline("Report", **options) as p:
        source_file("Load", path="/data/in.csv") >> sink_file("Save", path="/data/out.csv")
    return p.to_json()


def test_a_dependency_is_a_name_a_pipeline_or_a_rule():
    orders = Pipeline("Orders", pipeline_id="orders")
    doc = _document(
        depends_on=[
            "customers",
            orders,
            Dependency(Pipeline("Prices"), trigger=True, when_paused=True),
            Dependency("rates", state="completed", within=timedelta(hours=24)),
            Dependency("stock", within=60),
        ]
    )
    assert doc["depends_on"] == ["customers", "orders"]
    assert doc["dependency_rules"] == [
        {"pipeline_id": "prices", "state": "succeeded", "mode": "trigger", "when_paused": True},
        {"pipeline_id": "rates", "state": "completed", "mode": "gate", "within_seconds": 86400},
        {"pipeline_id": "stock", "state": "succeeded", "mode": "gate", "within_seconds": 60},
    ]


def test_without_rules_params_or_a_pause_the_document_is_what_it_was():
    doc = _document(depends_on=["customers"])
    assert "dependency_rules" not in doc and "params" not in doc
    assert doc["enabled"] is True


@pytest.mark.parametrize(
    "make, message",
    [
        (lambda: Dependency("a", state="success"), "must be one of"),
        (lambda: Dependency("a", when_paused=True), "needs trigger=True"),
        (lambda: Dependency("a", within=timedelta(hours=-1)), "must not be negative"),
        (lambda: Dependency("a", trigger=True, within=60), "no effect with trigger=True"),
        (lambda: Pipeline("p", depends_on=[7]), "not int"),
        (lambda: Pipeline("p", depends_on=[Dependency("")]), "a dependency is a pipeline_id"),
    ],
)
def test_a_dependency_the_server_would_refuse_is_refused(make, message):
    with pytest.raises(PipelineError, match=message):
        make()


@pytest.mark.parametrize(
    "depends_on",
    [
        ["orders", "orders"],
        ["orders", Dependency("orders", trigger=True)],
        [Dependency("orders"), Dependency(Pipeline("Orders"), trigger=True)],
    ],
)
def test_a_pipeline_named_twice_is_refused(depends_on):
    with pytest.raises(PipelineError, match="depends on 'orders' more than once"):
        Pipeline("Report", depends_on=depends_on)


def test_default_params_are_text():
    doc = _document(
        enabled=False, params={"day": 20261014, "region": "emea", "full": True, "at": Variable("t")}
    )
    assert doc["params"] == {
        "day": "20261014",
        "region": "emea",
        "full": "true",
        "at": Variable("t").ir_value(),
    }
    assert doc["enabled"] is False


def _with_plugin(**options):
    with Pipeline("Hello", pipeline_id="hello") as p:
        plugin("In", "source_example_hello", stream="greetings", **options) >> sink_file(
            "Out", path="/data/hello.csv"
        )
    return p


def test_a_plugin_node_has_its_role_and_settings():
    p = _with_plugin(config={"api_key": "${var.orders_key}"})
    node = p.to_json()["nodes"][0]
    assert node["type"] == "source_example_hello"
    assert node["config"] == {"api_key": "${var.orders_key}", "stream": "greetings"}
    assert node["capabilities"] == ["source", "dataset-output"]
    assert not validate_pipeline(p).errors


def test_the_kind_is_the_plugins_when_the_type_does_not_say_it():
    with Pipeline("p") as p:
        plugin("In", "acme_orders", stream="orders", kind="source")
        plugin("Clean", "acme_clean")
    kinds = [n["capabilities"] for n in p.to_json()["nodes"]]
    assert kinds == [["source", "dataset-output"], ["compute", "dataset-output"]]


def test_a_pipeline_can_start_with_an_action():
    with Pipeline("p") as p:
        plugin("Refresh", "acme_refresh", config={"conn_id": "acme"}, kind="action")
    result = validate_pipeline(p)
    assert (result.errors, result.warnings) == ([], [])


@pytest.mark.parametrize(
    "make, message",
    [
        (lambda: plugin("In", ""), "the node type that the plugin declares"),
        (lambda: plugin("In", "source_db", stream="s"), "a node type of Brokoli"),
        (lambda: plugin("In", "source_acme"), "a source needs stream="),
        (lambda: plugin("In", "acme", stream="s", kind="reader"), "must be one of"),
    ],
)
def test_a_plugin_node_that_cannot_run_is_refused(make, message):
    with Pipeline("p"), pytest.raises(PipelineError, match=message):
        make()


def _server(*node_types):
    return ServerCapabilities("2.0", ("2.0",), node_types=node_types, pipeline_upsert=True)


def test_a_plugin_type_is_for_the_server_to_know():
    doc = _with_plugin().to_json()
    assert node_type_problems(doc, _server("sink_file")) == []
    assert node_type_problems(doc, _server("source_file")) == [
        "this server does not know the sink_file node type; upgrade the server"
    ]


class _Client(Client):
    def __init__(self, answer=None):
        super().__init__("http://x", api_key="k")
        self.answer, self.sent = answer or {}, []

    def pipeline(self, identifier):
        return {"id": f"id-of-{identifier}"}

    def _request(self, method, path, *, body=None, query=None):
        self.sent.append((method, path, body))
        return self.answer


def test_a_pipeline_is_paused_and_enabled_by_name():
    client = _Client()
    client.disable_pipeline("orders")
    client.enable_pipeline(Pipeline("Orders", pipeline_id="orders"))
    assert client.sent == [
        ("POST", "/api/pipelines/bulk", {"action": action, "ids": ["id-of-orders"]})
        for action in ("disable", "enable")
    ]


def test_a_refused_pause_says_why():
    client = _Client({"errors": [{"id": "x", "error": "managed by Git"}]})
    with pytest.raises(APIError, match="cannot disable the pipeline: managed by Git"):
        client.disable_pipeline("orders")


def test_a_request_without_a_method_of_its_own():
    client = _Client([1])
    assert client.request("GET", "/api/scheduler/status") == [1]
    assert client.sent == [("GET", "/api/scheduler/status", None)]

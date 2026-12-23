"""Pipelines a v0.29.0 server refuses when they are saved, and ones it takes.

``test_file_and_sink_options.py`` checks them against the SDK's validation, and
the backend contract tests against the server, so the two cannot drift apart.
"""

from brokoli import Map, Pipeline, sink_api, sink_db, sink_file, source_db, source_file


def _file(**options):
    def build():
        options.setdefault("path", "inbound/a.csv")
        source_file("Read", **options)

    return build


def _sink(sink, group_by="region", mapped=True, **options):
    def build():
        rows = source_db("Rows", query="SELECT 1", conn_id="db")
        mapping = Map(over=rows, group_by=group_by) if mapped else None
        sink("Write", input=rows, map=mapping, **options)

    return build


def _upsert(**options):
    return _sink(
        sink_db,
        **{"table": "t", "conn_id": "db", "mode": "upsert", "key_columns": ["id"], **options},
    )


REFUSED = {
    "pick of another kind": _file(pick="oldest"),
    "pattern in a directory": _file(pick="newest", path="in*/a.csv"),
    "pattern without a file name": _file(pick="newest", path="inbound/"),
    "after_read with another setting": _file(after_read={"move_to": "archive/", "delete": True}),
    "after_read that is not an object": _file(after_read="archive/"),
    "move_to without a directory": _file(after_read={"move_to": " "}),
    "move_to above": _file(after_read={"move_to": "../archive"}),
    "move_to the same directory": _file(after_read={"move_to": "./inbound//"}),
    "move_to the directory of a bare name": _file(path="a.csv", after_read={"move_to": "./"}),
    "move_to the root it is read from": _file(path="//a.csv", after_read={"move_to": "/"}),
    "sink_file with one path": _sink(sink_file, path="a.csv"),
    "sink_file value outside the path": _sink(
        sink_file, path="${item.region}.csv", conn_id="${item.region}"
    ),
    "sink_file value without a map": _sink(sink_file, mapped=False, path="${item.region}.csv"),
    "sink_api value without a map": _sink(
        sink_api, mapped=False, url="https://a.example/${item.region}"
    ),
    "sink_api value in a header name": _sink(
        sink_api, mapped=False, url="https://a.example", headers={"X-${item.region}": "1"}
    ),
    "sink_db append": _upsert(mode="append"),
    "sink_db create_table": _upsert(create_table=True),
    "sink_db truncate": _upsert(truncate=True),
    "sink_db value in the table": _upsert(table="t_${item.region}"),
}

ACCEPTED = {
    "pick": _file(pick="newest", path="inbound/a_*.csv"),
    "pick with a variable": _file(pick="newest", path="*_${interval.start|date:YYYY/MM}.csv"),
    "pattern characters without pick": _file(path="in*/a[1].csv"),
    "after_read": _file(after_read={"move_to": "archive/"}),
    "after_read below": _file(after_read={"move_to": "inbound/done"}),
    "sink_file": _sink(
        sink_file, group_by=["region", "day"], path="${item.region}/${item.day}.csv"
    ),
    "sink_file by row": _sink(sink_file, group_by=None, path="${item.id}.csv"),
    "sink_api": _sink(sink_api, url="https://a.example/${item.region}"),
    "sink_db": _upsert(),
    "sink_db create_table off": _upsert(create_table=False),
}


def pipeline(name, build):
    with Pipeline(name, pipeline_id="case-" + name.replace(" ", "-")) as p:
        build()
    return p

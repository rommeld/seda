"""Exercise the actual subscriber and protobuf exporters in isolated processes."""

import json
import sqlite3
import sys
import time
from contextlib import closing
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
    ExportMetricsServiceRequest,
)
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
)
from live import server, request, subscribe, event, csrf, login


def blocked_stderr():
    with server("local", sys.argv[1], block_logs=True) as s:
        alice = login(s.port, 1)
        for _ in range(1024):
            assert request(s.port, "/rooms/42/messages", data={})[0] == 401
        assert request(s.port, "/rooms/42", alice)[0] == 200
    # The shutdown summary can itself be dropped while the queue drains.
    assert 0 < s.logs.count(b'"message":"handler exit"') < 1024


def metric_recovery():
    with server("otlp", sys.argv[1], stall=True, sample="0", metric_interval=200) as s:
        alice = login(s.port, 1)
        assert request(s.port, "/rooms/42", alice)[0] == 200
        # The periodic reader serializes exports. The second starts after the first times out.
        deadline = time.monotonic() + 3
        while len(s.records) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(s.records) >= 2
        s.gate.set()
    assert all(path == "/v1/metrics" for path, _ in s.records)
    result = json.loads(s.logs.splitlines()[-1])
    assert result["shutdown_ok"] and result["metric_export_failures"] > 0, result
    assert result["span_queue_drop_signals"] == result["trace_export_failures"] == 0


def exercise(mode, sample="1", stall=False):
    secrets = [
        b"secret-header",
        b"secret-cookie",
        b"secret-query",
        b"secret-message",
        b"secret-draft",
        b"secret-path",
        b"secret-csrf",
        b"secret-database",
        b"abcdef01" * 4,
    ]
    with server(mode, sys.argv[1], stall, sample) as s:
        port = s.port
        alice, bob = login(port, 1), login(port, 2)
        token = csrf(port, alice)
        secrets.extend([token.encode(), alice.encode()[5:], bob.encode()[5:]])
        assert request(port, "/rooms/43?secret-query", alice)[0] == 200
        assert request(port, "/secret-path", "chat=secret-cookie")[0] == 404
        assert request(port, "/rooms/42", alice, {})[0] == 405
        c, r = subscribe(port, bob)
        d, t = subscribe(port, alice)
        if stall:
            for _ in range(250):
                assert request(port, "/secret-path")[0] == 404
            deadline = time.monotonic() + 2
            while not s.records and time.monotonic() < deadline:
                time.sleep(0.01)
            assert s.records and not s.gate.is_set()
        path = "/rooms/42/messages"
        data = dict(
            message="secret-message\nélève", csrf=token, submission_key="abcdef01" * 4
        )
        assert (
            request(
                port,
                path,
                alice,
                dict(data, csrf="secret-csrf", message="secret-draft"),
            )[0]
            == 403
        )
        assert request(port, path, alice, data)[0] == 303
        patches = []
        for stream in (r, t):
            assert b"chatCurrent" in event(stream)
            patches.append(event(stream))
            assert b"secret-message" in patches[-1]
        assert request(port, path, alice, data)[0] == 303
        assert request(port, path, alice, dict(data, message="secret-draft"))[0] == 409
        with closing(sqlite3.connect(s.db)) as db, db:
            db.execute(
                "CREATE TRIGGER fail AFTER INSERT ON receipts BEGIN SELECT RAISE(ABORT,'secret-database'); END"
            )
        assert request(port, path, alice, dict(data, submission_key="2" * 32))[0] == 500
        for conn, stream in [(c, r), (d, t)]:
            stream.close()
            conn.close()
    assert s.shutdown_time < 3
    for secret in secrets:
        assert secret not in s.logs and all(secret not in data for _, data in s.records)
    if mode == "disabled":
        assert not s.records
        return
    records = [
        json.loads(line) for line in s.logs.splitlines() if line.startswith(b"{")
    ]
    summary = next(row for row in records if "pool" in row)
    assert all(
        summary["pool"][k] == 0 for k in ["streams", "producers", "frames", "bytes"]
    )
    totals = summary["metrics"]
    assert totals["http.server.active_requests"]["sum"] == 0
    assert totals["chat.message.commit.duration"]["n"] == 1
    assert totals["chat.update.propagation.duration"]["n"] == 2
    assert totals["chat.patch.size kind=timeline"]["max"] == len(patches[0])
    for kind in ["replay", "rollback", "conflict", "commit"]:
        assert totals[f"chat.write.duration kind={kind}"]["n"] == 1
    assert (
        sum(row.get("fields", {}).get("message") == "handler exit" for row in records)
        == 3
    )
    if mode == "local":
        assert not s.records
        return
    if stall:
        assert records[-1]["span_queue_drop_signals"] > 0, records[-1]
        return
    spans = []
    metrics = []
    for path, data in s.records:
        assert b"watch-test" in data
        if path == "/v1/traces":
            for resource in ExportTraceServiceRequest.FromString(data).resource_spans:
                for scope in resource.scope_spans:
                    spans.extend(scope.spans)
        else:
            assert path == "/v1/metrics"
            for resource in ExportMetricsServiceRequest.FromString(
                data
            ).resource_metrics:
                for scope in resource.scope_metrics:
                    metrics.extend(scope.metrics)
    if sample == "0":
        assert not spans
    else:
        assert any(span.name == "http.server" for span in spans)
        commands = {span.span_id for span in spans if span.name == "chat.command"}
        links = [
            link.span_id
            for span in spans
            if span.name == "chat.update"
            for link in span.links
        ]
        assert len(links) == 2 and links[0] == links[1] and links[0] in commands, links
    counts = []
    stable = {
        'seda.http.head.duration': {'route','method','class'},
        'seda.writer.first.duration': set(),
        'seda.relay.publish.duration': set(),
    }
    observed=set()
    for metric in metrics:
        for point in getattr(metric, metric.WhichOneof("data")).data_points:
            labels = {a.key: a.value.string_value for a in point.attributes}
            if metric.name in stable:
                assert metric.unit=='s' and metric.WhichOneof('data')=='histogram'
                assert labels.keys()==stable[metric.name],metric.name
                observed.add(metric.name)
            assert labels.keys() <= {"route", "method", "class", "kind", "committed"}
            assert "42" not in str(labels) and "43" not in str(labels)
            if (
                metric.name == "seda.http.head.duration"
                and labels.get("route") == "/rooms/{room}"
                and labels.get("class") == "2"
            ):
                counts.append(point.count)
    assert observed==stable.keys(),observed
    assert counts == [2], counts


if __name__ == "__main__":
    blocked_stderr()
    print("blocked stderr passed")
    metric_recovery()
    print("metric recovery passed")
    for case in [
        ("disabled",),
        ("local",),
        ("otlp",),
        ("otlp", "0"),
        ("otlp", "1", True),
    ]:
        exercise(*case)
        print(case, "passed")

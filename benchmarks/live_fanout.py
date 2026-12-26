"""One shared revision per POST, 16 persistent viewers and one unread socket."""

import http.client
import os
import socket
import statistics
import subprocess
import time
from collections import defaultdict
from contextlib import ExitStack, closing


def sample(pid, field):
    return subprocess.check_output(
        ["ps", "-o", field + "=", "-p", str(pid)], text=True
    ).strip()


def trial(shape, mode):
    env = dict(os.environ, SEDA_CASE=shape, SEDA_ROWS="50")
    with (
        subprocess.Popen(
            ["target/release/fanout", mode], env=env, stdout=subprocess.PIPE, text=True
        ) as server,
        ExitStack() as cleanup,
    ):
        cleanup.callback(server.kill)
        addr = server.stdout.readline().strip()
        assert addr.startswith("127.0.0.1:")
        control = cleanup.enter_context(
            closing(http.client.HTTPConnection(addr, timeout=3))
        )

        def request(path):
            control.request("POST" if path == "/publish" else "GET", path)
            response = control.getresponse()
            assert response.status == 200
            return list(map(int, response.read().split()))

        def subscribe(stall=False):
            conn = http.client.HTTPConnection(addr, timeout=3)
            conn.connect()
            if stall:
                conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            conn.request("GET", "/live")
            response = conn.getresponse()
            assert (
                response.status == 200
                and response.getheader("content-type") == "text/event-stream"
            )
            return conn, response

        def disconnect(pair):
            conn, response = pair
            response.close()
            conn.close()

        baseline = request("/stats")
        idle = int(sample(server.pid, "rss"))
        with ExitStack() as streams:
            stalled = subscribe(True)
            streams.callback(disconnect, stalled)
            healthy = [subscribe() for _ in range(16)]
            for pair in healthy:
                streams.callback(disconnect, pair)
            latency = []
            first = []
            peak = idle
            elapsed = 0
            for revision in range(1, 1201):
                if revision in (401, 801):
                    disconnect(healthy[0])
                    healthy[0] = subscribe()
                    streams.callback(disconnect, healthy[0])
                if revision % 200 == 0:
                    peak = max(peak, int(sample(server.pid, "rss")))
                start = time.perf_counter()
                assert request("/publish") == [revision, 17]
                expected = None
                for _, response in healthy:
                    assert response.readline() == f"id: {revision}\n".encode()
                    first.append(time.perf_counter() - start)
                    data = response.readline()
                    assert (
                        data.startswith(b"data: <!doctype")
                        and response.readline() == b"\n"
                    )
                    if expected is None:
                        expected = data
                    assert data == expected
                latency.append(time.perf_counter() - start)
                elapsed += latency[-1]
            during = request("/stats")
            assert during[1] > 0, ("no stalled reader pressure", during)
            if mode == "writer":
                assert during[4] > 0, during
        deadline = time.monotonic() + 2
        while True:
            after = request("/stats")
            if after[0] == 0 and after[2:] == baseline[2:]:
                break
            assert time.monotonic() < deadline, after
            time.sleep(0.01)
        cpu = sum(
            float(v) * 60**i
            for i, v in enumerate(reversed(sample(server.pid, "time").split(":")))
        )
        return [
            len(latency) / elapsed,
            statistics.median(latency) * 1e6,
            sorted(latency)[1187] * 1e6,
            sorted(first)[int(0.99 * len(first)) - 1] * 1e6,
            (peak - idle) / 17,
            cpu,
            during[1],
        ]


if __name__ == "__main__":
    results = defaultdict(list)
    modes = ["writer", "owned", "hyper"]
    for i in range(3):
        for shape in ("board", "chat"):
            for mode in modes[i:] + modes[:i]:
                values = trial(shape, mode)
                print(shape, mode, *values, flush=True)
                results[shape, mode].append(values)
    for key, rows in results.items():
        print(
            *key,
            *(
                f"{statistics.median(v):.2f} [{min(v):.2f},{max(v):.2f}]"
                for v in zip(*rows)
            ),
        )

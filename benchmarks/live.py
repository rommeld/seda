"""Loopback workload. Run from the workspace root with uv run --with h2 benchmarks/live.py."""

import argparse
import http.client
import http.server
import json
import math
import os
import re
import select
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager, closing
from pathlib import Path
from urllib.parse import urlencode

SCENARIOS = dict(
    small=(2, 10, 1),
    medium=(10, 100, 5),
    large=(50, 1000, 10),
    stalled=(50, 1000, 10),
    churn=(50, 100, 5),
)
clock = time.monotonic


class Sink(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        data = self.rfile.read(int(self.headers["content-length"]))
        self.server.records.append((self.path, data))
        self.server.gate.wait(5)
        self.send_response(200)
        self.send_header("Content-Type", "application/x-protobuf")
        self.end_headers()

    def log_message(self, *args):
        pass


@contextmanager
def server(
    mode,
    binary="target/release/seda-chat",
    stall=False,
    sample="1",
    *,
    block_logs=False,
    metric_interval=None,
    pressure=False,
):
    with (
        tempfile.TemporaryDirectory() as tmp,
        http.server.ThreadingHTTPServer(("127.0.0.1", 0), Sink) as sink,
    ):
        sink.records = []
        sink.gate = threading.Event()
        if not stall:
            sink.gate.set()
        threading.Thread(target=sink.serve_forever, args=(0.02,), daemon=True).start()
        db = Path(tmp) / "chat.sqlite"
        env = {
            k: v for k, v in os.environ.items() if not k.startswith(("OTEL_", "SEDA_"))
        }
        env.update(
            SEDA_CHAT_PORT="0",
            SEDA_CHAT_DB=str(db),
            SEDA_TELEMETRY=mode,
            OTEL_SERVICE_NAME="watch-test",
            SEDA_SAMPLE=sample,
            OTEL_EXPORTER_OTLP_ENDPOINT=f"http://127.0.0.1:{sink.server_port}",
        )
        if metric_interval is not None:
            env["OTEL_METRIC_EXPORT_INTERVAL"] = str(metric_interval)
        if pressure:
            env['SEDA_BENCH_PRESSURE']='1'
        with (
            tempfile.TemporaryFile() as logs,
            subprocess.Popen(
                [binary],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE if block_logs else logs,
            ) as proc,
        ):
            try:
                assert select.select([proc.stdout], [], [], 10)[0], "startup timeout"
                line = proc.stdout.readline()
                assert line.startswith(b"Chat rooms: "), line
                sink.port = int(line.split(b":")[-1].split(b"/")[0])
                sink.db = db
                yield sink
            finally:
                if block_logs:
                    import shutil

                    drain = threading.Thread(
                        target=shutil.copyfileobj, args=(proc.stderr, logs)
                    )
                    drain.start()
                start = clock()
                proc.send_signal(signal.SIGINT)
                watchdog = threading.Timer(4, proc.kill)
                watchdog.start()
                try:
                    _, status, usage = os.wait4(proc.pid, 0)
                    proc.returncode = os.waitstatus_to_exitcode(status)
                    sink.shutdown_time = clock() - start
                    sink.cpu = usage.ru_utime + usage.ru_stime
                    sink.rss = usage.ru_maxrss / (
                        1024**2 if sys.platform == "darwin" else 1024
                    )
                finally:
                    watchdog.cancel()
                    sink.gate.set()
                    sink.shutdown()
                if block_logs:
                    drain.join(2)
                    assert not drain.is_alive()
                logs.seek(0)
                sink.logs = logs.read()
                assert proc.returncode == 0, sink.logs


def request(port, path, cookie="", data=None):
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=4)) as c:
        c.request(
            "GET" if data is None else "POST",
            path,
            None if data is None else urlencode(data),
            {
                "Cookie": cookie,
                "Authorization": "Bearer secret-header",
                "Content-Type": "application/x-www-form-urlencoded",
            },
        )
        r = c.getresponse()
        return r.status, r.read(), r.getheader("set-cookie")


def login(port, user):
    status, _, cookie = request(port, f"/login/{user}", data={})
    assert status == 303, status
    return cookie.split(";")[0]


def csrf(port, cookie):
    page = request(port, "/rooms/42", cookie)[1]
    return re.search(b'name="csrf" value="([^"]+)"', page)[1].decode()


def subscribe(port, cookie):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=6)
    c.connect()
    c.request("GET", "/rooms/42/live", headers={"Cookie": cookie})
    r = c.getresponse()
    assert r.status == 200, r.status
    assert b"timeline" in event(r)
    return c, r


def stall_stream(port, cookie):
    from h2.connection import H2Connection
    from h2.events import DataReceived, ResponseReceived, StreamEnded, StreamReset
    from h2.settings import SettingCodes

    conn = H2Connection()
    conn.initiate_connection()
    conn.update_settings({SettingCodes.INITIAL_WINDOW_SIZE: 1024})
    conn.send_headers(1, [(':method','GET'),(':scheme','http'),(':authority',f'127.0.0.1:{port}'),(':path','/rooms/42/live'),('cookie',cookie)],end_stream=True)
    sock=socket.create_connection(('127.0.0.1',port),timeout=4)
    try:
        sock.sendall(conn.data_to_send())
        received=0
        while received<1024:
            data=sock.recv(65536)
            if not data:
                raise EOFError('stalled stream closed')
            for frame in conn.receive_data(data):
                if isinstance(frame,ResponseReceived) and dict(frame.headers)[b':status']!=b'200':
                    raise ValueError('live request rejected')
                if isinstance(frame,(StreamEnded,StreamReset)):
                    raise EOFError('no stalled response')
                if isinstance(frame,DataReceived):
                    received+=frame.flow_controlled_length
            sock.sendall(conn.data_to_send())
        if received!=1024:
            raise ValueError('window not enforced')
        return sock
    except BaseException:
        sock.close()
        raise


def event(r):
    lines = []
    while True:
        line = r.readline()
        if not line:
            raise EOFError("stream closed")
        lines.append(line)
        if line == b"\n":
            return b"".join(lines)


def run(name, mode, seconds, binary):
    viewers, seed, hz = SCENARIOS[name]
    sent = {}
    seen = {}
    errors = []
    rotations = []
    delivered=threading.Condition()
    with server(mode,binary,pressure=name=='stalled') as s:
        with closing(sqlite3.connect(s.db)) as db, db:
            db.executemany(
                "INSERT INTO messages VALUES(42,?,1,NULL,?,'Complete')",
                ((i, "x" * 64) for i in range(2, seed + 1)),
            )
            db.execute("UPDATE rooms SET next_sequence=? WHERE id=42", (seed + 1,))
        alice = login(s.port, 1)
        token = csrf(s.port, alice)
        sessions = [login(s.port, 2) for _ in range(viewers)]
        healthy = viewers - int(name == "stalled")
        readers = {}

        def watch(index, r, stop):
            try:
                while not stop.is_set():
                    data = event(r)
                    at = clock()
                    marker = data.rfind(b"watch-marker-")
                    if marker >= 0:
                        i = int(data[marker + 13 : marker + 21])
                        if i >= hz:
                            with delivered:
                                seen.setdefault((index, i), at - sent[i])
                                delivered.notify()
            except Exception as exc:
                if not stop.is_set():
                    errors.append(type(exc).__name__)

        def connect(j):
            c, r = subscribe(s.port, sessions[j])
            stop = threading.Event()
            t = threading.Thread(target=watch, args=(j, r, stop), daemon=True)
            readers[j] = (c, r, t, stop)
            t.start()

        def disconnect(j):
            c, r, t, stop = readers.pop(j)
            stop.set()
            if c.sock:
                c.sock.shutdown(socket.SHUT_RDWR)
            if t.is_alive():
                t.join(1)
            r.close()
            c.close()

        for j in range(healthy):
            connect(j)
        stalled=stall_stream(s.port,sessions[-1]) if name=='stalled' else None
        start = clock()
        accepted = set()
        for i in range((seconds + 1) * hz):
            time.sleep(max(0, start + i / hz - clock()))
            if name == "churn" and i >= hz and i % hz == 0:
                j = (i // hz - 1) % viewers
                rotations.append([j, clock() - start])
                disconnect(j)
                connect(j)
            sent[i] = clock()
            data = dict(
                csrf=token,
                submission_key=f"{i + 1:032x}",
                message=f"watch-marker-{i:08}".ljust(64, "x"),
            )
            status = request(s.port, "/rooms/42/messages", alice, data)[0]
            if status != 303:
                errors.append(status)
            elif i >= hz:
                accepted.add(i)
        time.sleep(max(0, start + seconds + 1 - clock()))
        elapsed = clock() - start - 1
        deadline=start+seconds+1+1.0
        with delivered:
            delivered.wait_for(lambda:len(seen)>=healthy*len(accepted),timeout=max(0,deadline-clock()))
            samples={key:value for key,value in seen.items() if key[1] in accepted and sent[key[1]]+value<=deadline}
        if stalled:
            stalled.close()
        for j in list(readers):
            disconnect(j)
        time.sleep(0.1)
    values = sorted(samples.values())
    missing={i:sum((viewer,i) not in samples for viewer in range(healthy)) for i in sorted(accepted)}
    result = dict(
        name=name,
        mode=mode,
        n=len(values),
        offered=hz * seconds,
        accepted=len(accepted),
        rate=len(accepted) / elapsed,
        missed=healthy * len(accepted) - len(values),
        missing_by_revision={i:n for i,n in missing.items() if n},
        drain_deliveries=sum(sent[i]+latency>start+seconds+1 for (_,i),latency in samples.items()),
        errors=errors,
        rotations=rotations,
        cpu=s.cpu,
        rss=s.rss,
        shutdown=s.shutdown_time,
        exports=len(s.records),
    )
    for p in (50, 95, 99):
        result[f"p{p}"] = (
            values[math.ceil(p / 100 * len(values)) - 1] * 1000 if values else None
        )
    for line in s.logs.splitlines():
        if line.startswith(b"{"):
            record = json.loads(line)
            if "metrics" in record or "shutdown_ok" in record:
                result.update(record)
    if name == "stalled":
        wait = max(
            (
                v["max"]
                for k, v in result.get("metrics", {}).items()
                if k.startswith("seda.writer.wait.duration")
            ),
            default=0,
        )
        count=re.search(rb'(?m)^benchmark_slow_sends=(\d+)$',s.logs)
        result['slow_send_timeouts']=int(count[1]) if count else None
        result['max_wait_seconds']=wait if mode!='disabled' else None
        confirmed=result['slow_send_timeouts']==1 and (mode=='disabled' or wait>1/hz)
        result["pressure"] = "confirmed" if confirmed else "inconclusive"
    return result


def candidate_revision(root):
    def git(*args):
        return subprocess.check_output(['git', *args], cwd=root, text=True).strip()

    if git('status', '--porcelain'):
        raise SystemExit('Candidate measurements require a clean checkout')
    return git('rev-parse', 'HEAD')


if __name__ == "__main__":

    def timeout(*_):
        raise TimeoutError("trial deadline")

    signal.signal(signal.SIGALRM, timeout)
    args = argparse.ArgumentParser()
    args.add_argument("--scenario", choices=SCENARIOS)
    args.add_argument("--mode", choices=["disabled", "local", "otlp"])
    args.add_argument("--seconds", type=int, default=5)
    args.add_argument("--repeat", type=int, default=3)
    args.add_argument('--candidate', action='store_true', help='Build from clean HEAD in an isolated target and stamp each release trial')
    a = args.parse_args()
    if a.scenario in (None, 'stalled'):
        from importlib.util import find_spec
        if not find_spec('h2'):
            args.error('stalled requires h2: uv run --no-project --with h2 python benchmarks/live.py ...')
    binary = 'target/release/seda-chat'
    revision = None
    if a.candidate:
        root = Path(__file__).resolve().parents[1]
        revision = candidate_revision(root)
        build = tempfile.TemporaryDirectory()
        subprocess.run(['cargo', 'rustc', '--release', '--locked', '-p', 'seda-chat',
                        '--features', 'otlp', '--target-dir', build.name, '--',
                        '-C', 'debug-assertions=yes'], cwd=root, check=True)
        binary = Path(build.name) / 'release/seda-chat'
        if candidate_revision(root) != revision:
            raise SystemExit('Candidate changed during build')
    for rep in range(a.repeat):
        for name in [a.scenario] if a.scenario else SCENARIOS:
            for mode in [a.mode] if a.mode else ["disabled", "local", "otlp"]:
                signal.alarm(a.seconds + 45)
                try:
                    result = run(name, mode, a.seconds, binary)
                except Exception as error:
                    result = dict(name=name, mode=mode, incomplete=type(error).__name__)
                finally:
                    signal.alarm(0)
                print(json.dumps(dict(revision=revision, rep=rep, **result)), flush=True)

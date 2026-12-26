#!/usr/bin/env python3
"""Black-box serving acceptance. No benchmark, remote targets or third-party fixtures."""
import argparse
import http.client
import pathlib
import re
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Origin(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr):
        super().__init__(addr, Handler)
        self.data = []
        self.serving_hold = threading.Event()
        self.resume = threading.Event()
        self.sent_fin = threading.Event()
        self.guard = threading.Lock()

    def handle_error(self, *unused):
        # Deliberately disconnected slow clients are an input, not a test failure.
        pass


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *unused):
        pass

    def handle_request(self):
        with self.server.guard:
            self.server.data.append((self.path, self.client_address, self.headers.get("X-Strip")))
        if self.path == "/hold":
            self.server.serving_hold.set()
            self.server.resume.wait(2)
        if self.path == "/early":
            self.wfile.write(b"HTTP/1.1 403 Early\r\nContent-Length: 0\r\n\r\n")
            return
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if self.path == "/bad":
            self.wfile.write(b"invalid\r\n\r\n")
        elif self.path == "/quiet-close":
            self.wfile.write(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nq")
            self.wfile.flush()
            self.connection.shutdown(socket.SHUT_WR)
            self.close_connection=True
            self.server.sent_fin.set()
        elif self.path == "/cut":
            self.wfile.write(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\na")
            self.wfile.flush()
            time.sleep(.05)
            self.close_connection = True
        elif self.path == "/eof":
            self.wfile.write(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nuntil eof")
            self.close_connection = True
        elif self.path == "/delay":
            time.sleep(1.1)
            self.close_connection = True
        elif self.path == "/empty":
            self.wfile.write(b"HTTP/1.1 204 No Content\r\n\r\n")
        elif self.path == "/not-modified":
            self.wfile.write(b"HTTP/1.1 304 Not Modified\r\nContent-Length: 17\r\n\r\n")
        else:
            body = body or (b"x" * (4194304 if self.path == "/large" else 13))
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

    do_GET = do_POST = do_HEAD = handle_request


class Fixture:
    def __init__(self):
        self.server = Origin(("127.0.0.1", 0))
        self.port = self.server.server_port
        self.thread = None
        self.start()

    def start(self):
        if self.thread is not None:
            self.server = Origin(("127.0.0.1", self.port))
        self.thread = threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True)
        self.thread.start()

    def stop(self):
        if self.thread.is_alive():
            self.server.shutdown()
            self.server.server_close()
            self.thread.join(2)


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def get(port, path):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        c.request("GET", path)
        r = c.getresponse()
        return r.status, r.read()
    finally:
        c.close()


def eventually(test, secs=5):
    deadline = time.monotonic() + secs
    while time.monotonic() < deadline:
        try:
            if test():
                return
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(.025)
    assert test(), "condition did not become true"


def raw(port, request):
    with socket.create_connection(("127.0.0.1", port), 3) as s:
        s.sendall(request)
        data = bytearray()
        while part := s.recv(65536):
            data.extend(part)
        return bytes(data)


def configure(out, engine, buffers, listen, admin, origins):
    data = (pathlib.Path(__file__).resolve().parents[1] / "examples/urproxy.toml").read_text()
    for a, b in {
        ":8080": f":{listen}", ":9900": f":{admin}",
        ":8081": f":{origins[0].port}", ":8082": f":{origins[1].port}",
        'mode = "auto"': f'mode = "{engine}"', 'buffers = "auto"': f'buffers = "{buffers}"',
        "clients_per_worker = 512": "clients_per_worker = 16", "upstreams_per_worker = 512": "upstreams_per_worker = 16",
        "idle_per_node_per_worker = 32": "idle_per_node_per_worker = 4",
        "workers = 1": "workers = 2", "blocks = 1024": "blocks = 64", "reserve_blocks = 16": "reserve_blocks = 4",
        "block_bytes = 16384": "block_bytes = 2048", "connect_ms = 1000": "connect_ms = 150",
        "header_ms = 5000": "header_ms = 450", "progress_ms = 5000": "progress_ms = 700",
        "interval_ms = 2000": "interval_ms = 110", "probe_timeout_ms = 500": "probe_timeout_ms = 70",
        "cooldown_ms = 5000": "cooldown_ms = 140", "successes_to_close = 2": "successes_to_close = 1",
    }.items():
        assert a in data, a
        data = data.replace(a, b)
    out.write_text(data)


def roundtrips(listen, origins):
    c = http.client.HTTPConnection("127.0.0.1", listen, timeout=3)
    payload = bytes(range(256)) * 349
    for verb, path, body, status, expected in [
        ("GET", "/first", b"", 200, b"x"*13), ("HEAD", "/next", b"", 200, b""),
        ("POST", "/echo", payload, 200, payload), ("GET", "/empty", b"", 204, b""),
        ("GET", "/not-modified", b"", 304, b""), ("GET", "/again", b"", 200, b"x"*13),
    ]:
        c.request(verb, path, body, {"Connection": "keep-alive, X-Strip", "X-Strip": "hidden"})
        r = c.getresponse()
        assert (r.status, r.read()) == (status, expected), (verb, path)
    c.close()
    for origin in origins:
        with origin.server.guard:
            rows = origin.server.data[:]
        assert len(rows) == 3 and len({addr for _, addr, _ in rows}) == 1, rows
        assert all(strip is None for _, _, strip in rows), rows


def errors(listen):
    def req(path, extra=b""):
        return b"GET " + path + b" HTTP/1.1\r\nHost: a\r\nConnection: close\r\n" + extra + b"\r\n"
    cases = [(req(b"/bad"), 502), (req(b"/", b"Content-Length: 0\r\nContent-Length: 0\r\n"), 400),
             (req(b"/", b"Transfer-Encoding: chunked\r\n"), 501), (b"GET / HTTP/1.1\r\nHost:", 408),
             (req(b"/delay"), 504),
             (b"POST /early HTTP/1.1\r\nHost: a\r\nContent-Length: 10000\r\n\r\nshort",403)]
    for wire, expected in cases:
        response = raw(listen, wire)
        assert response.startswith(f"HTTP/1.1 {expected} ".encode()), (expected, response)
    cut = raw(listen, req(b"/cut"))
    assert cut.startswith(b"HTTP/1.1 200 ") and cut.endswith(b"\r\n\r\na") and cut.count(b"HTTP/1.1") == 1
    assert raw(listen, req(b"/eof")).endswith(b"\r\n\r\nuntil eof")


def stress_and_health(listen, admin, origins, out, pid):
    # A slow consumer retains its own bounded window, not all downstream credits.
    with socket.create_connection(("127.0.0.1", listen), 3) as slow:
        slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        slow.sendall(b"GET /large HTTP/1.1\r\nHost: a\r\n\r\n")
        assert get(listen, "/fast") == (200, b"x"*13)
    fd_samples=[]
    for _ in range(3):
        for _ in range(12):
            assert get(listen, "/ok")[0] == 200
        eventually(lambda: b"urproxy_active_connections 0\n" in get(admin,"/metrics")[1])
        fd_samples.append(len(list(pathlib.Path(f"/proc/{pid}/fd").iterdir())))
    # Independent admin/probe FDs can appear during a snapshot. Thirty-six
    # sequential, retired client sockets must not cause linear FD retention.
    assert fd_samples[-1] <= fd_samples[0]+4,fd_samples
    (out/"fd-samples.tsv").write_text("retired_clients\topen_fds\n"+"".join(f"{(i+1)*12}\t{n}\n" for i,n in enumerate(fd_samples)))
    # A functionally equivalent closed TCP endpoint is the failure stimulus.
    for origin in origins:
        origin.stop()
    eventually(lambda: get(admin, "/ready")[0] == 503)
    assert get(listen, "/none")[0] == 503
    origins[0].start()
    eventually(lambda: get(admin, "/ready")[0] == 200)
    assert get(listen, "/recovered") == (200, b"x"*13)
    eventually(lambda: b"urproxy_active_connections 0\n" in get(admin, "/metrics")[1])
    m = get(admin, "/metrics")[1].decode()
    (out / "metrics.prom").write_text(m)
    def n(pattern):
        v = re.search(pattern + r" (\d+)$", m, re.M)
        assert v, pattern
        return int(v[1])
    assert n(r'urproxy_requests_total\{outcome="success"\}') >= 31
    assert n("urproxy_pool_hits_total") >= 4
    assert n("urproxy_active_upstreams") == 0
    assert n(r'urproxy_request_duration_seconds_bucket\{le="\+Inf"\}') == n("urproxy_request_duration_seconds_count")
    if tool := shutil.which("promtool"):
        proc = subprocess.run([tool,"check","metrics"], input=m.encode(), capture_output=True)
        assert proc.returncode == 0, proc.stderr
    assert get(admin, "/missing")[0] == 404


def route(binary, out, mode, buf, require_ring):
    out.mkdir(parents=True, exist_ok=True)
    origins = [Fixture(), Fixture()]
    listen, admin = port(), port()
    conf, log = out / "fixture.toml", out / "daemon.log"
    configure(conf, mode, buf, listen, admin, origins)
    try:
        with log.open("wb") as f, subprocess.Popen([binary, "--serve", conf], stdout=f, stderr=f) as p:
            try:
                eventually(lambda: p.poll() is not None or get(admin,"/ready")[0]==200)
                if p.poll() is not None:
                    err = log.read_text()
                    if not require_ring and mode == "uring" and any(e in err for e in
                        ["Operation not permitted","Permission denied","Function not implemented",
                         "not supported","Unsupported","os error 1)","os error 38)"]):
                        print(f"{mode}/{buf}: SKIP formal capability unavailable ({err.strip()})",flush=True)
                        return "SKIP"
                    raise RuntimeError(err)
                actual = {"epoll/pool":"Epoll", "uring/pool":"Ring(Pool)", "uring/provided":"Ring(Provided)"}[f"{mode}/{buf}"]
                assert log.read_text().count("actual="+actual)==2
                roundtrips(listen, origins)
                errors(listen)
                stress_and_health(listen, admin, origins, out, p.pid)
                with socket.create_connection(("127.0.0.1",listen),3) as mid:
                    mid.sendall(b"POST /unfinished HTTP/1.1\r\nHost: a\r\nContent-Length: 65535\r\n\r\nincomplete")
                    time.sleep(.05)
                    p.terminate()
                    assert p.wait(timeout=5)==0,log.read_text()
                assert log.read_text().count("drained=1 available_credits=64")==2,log.read_text()
            finally:
                if p.poll() is None:
                    p.terminate()
                    try: p.wait(timeout=5)
                    except subprocess.TimeoutExpired: p.kill()
        return "PASS"
    finally:
        for o in origins:
            o.stop()


def policies(binary,out):
    """Exercise the *configured daemon*, not just the underlying routing crate."""
    out.mkdir(parents=True,exist_ok=True)
    for algorithm in ("least-connections","consistent-hash"):
        origins=[Fixture(),Fixture()]
        listen,admin=port(),port()
        conf,log=out/(algorithm+".toml"),out/(algorithm+".log")
        configure(conf,"epoll","pool",listen,admin,origins)
        conf.write_text(conf.read_text().replace('"round-robin"',f'"{algorithm}"'))
        try:
            with log.open("wb") as file,subprocess.Popen([binary,"--serve",conf],stdout=file,stderr=file) as daemon:
                try:
                    eventually(lambda:get(admin,"/ready")[0]==200)
                    if algorithm=="least-connections":
                        with socket.create_connection(("127.0.0.1",listen),3) as first:
                            first.sendall(b"GET /hold HTTP/1.1\r\nHost: a\r\n\r\n")
                            eventually(lambda:any(o.server.serving_hold.is_set() for o in origins),1)
                            busy=next(i for i,o in enumerate(origins) if o.server.serving_hold.is_set())
                            assert get(listen,"/free")== (200,b"x"*13)
                            assert origins[1-busy].server.data[0][0]=="/free"
                            origins[busy].server.resume.set()
                            assert first.recv(2048).startswith(b"HTTP/1.1 200 ")
                    else:
                        for i in range(12):
                            with socket.create_connection(("127.0.0.1",listen),3) as live:
                                live.sendall(f"GET /key{i} HTTP/1.1\r\nHost: lab\r\nX-Forwarded-For: 192.0.2.{i}\r\nConnection: close\r\n\r\n".encode())
                                response=b""
                                while body:=live.recv(2048): response+=body
                                assert response.endswith(b"x"*13)
                        assert sorted(len(o.server.data) for o in origins)==[0,12]
                        # The same downstream worker and hash target are retained.
                        # The origin forgot Connection: close but has now published FIN.
                        c=http.client.HTTPConnection("127.0.0.1",listen,timeout=3)
                        try:
                            c.request("GET","/quiet-close")
                            r=c.getresponse()
                            assert (r.status,r.read())==(200,b"q")
                            eventually(lambda:any(o.server.sent_fin.is_set() for o in origins))
                            c.request("GET","/after-fin")
                            r=c.getresponse()
                            assert (r.status,r.read())==(200,b"x"*13)
                        finally:
                            c.close()

                finally:
                    daemon.terminate()
                    if daemon.wait(timeout=5)!=0:
                        raise RuntimeError(log.read_text())
            print(f"configured {algorithm}: PASS")
        finally:
            for o in origins:o.stop()


def main():
    import os
    p=argparse.ArgumentParser()
    p.add_argument("--binary",required=True,type=pathlib.Path)
    p.add_argument("--out",type=pathlib.Path)
    p.add_argument("--mode", choices=["epoll-pool","uring-pool","uring-provided"],action="append")
    a=p.parse_args()
    out=a.out or pathlib.Path(tempfile.mkdtemp(prefix="urproxy-phase2-"))
    out.mkdir(parents=True,exist_ok=True)
    bad=False
    with (out/"routes.tsv").open("w") as results:
        print("route\tresult\texit_code",file=results)
        for key in a.mode or ["epoll-pool","uring-pool","uring-provided"]:
            mode,buf=key.split("-")
            try:
                result=route(a.binary.resolve(),out/key,mode,buf,os.getenv("URPROXY_REQUIRE_RING")=="1")
                code=0
            except Exception:
                import traceback
                traceback.print_exc()
                print((out/key/"daemon.log").read_text(),flush=True)
                result,code,bad="FAIL",1,True
            print(f"{key}\t{result}\t{code}",file=results,flush=True)
            print(f"{key}: {result} (exit={code})",flush=True)
        if not a.mode:
            try:
                policies(a.binary.resolve(),out/"policies")
                print("lc+consistent-hash\tPASS\t0",file=results,flush=True)
            except Exception:
                import traceback
                traceback.print_exc()
                print("lc+consistent-hash\tFAIL\t1",file=results,flush=True)
                bad=True
    return int(bad)


if __name__=="__main__":
    raise SystemExit(main())

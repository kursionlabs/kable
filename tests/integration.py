"""Exercise Kable's HTTP handling and shutdown over real TCP connections."""

import argparse
import signal
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import errno
import json
import os
from pathlib import Path
import select
import socket
import struct
import subprocess
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
KURSAL = os.environ.get("KURSAL", str(ROOT / "../kursal/bin/kursal"))
DELAY = b"GET /delay HTTP/1.1\r\nHost: localhost\r\n\r\n"
HEALTH = b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"


def connect(port):
    return socket.create_connection(("127.0.0.1", port), timeout=15)


def read_headers(stream):
    version, status, _ = stream.readline().split(b" ", 2)
    headers = {}
    for line in stream:
        if line == b"\r\n":
            break
        key, value = line.split(b":", 1)
        headers[key.lower()] = value.strip()
    assert headers[b"connection"] in (b"close", b"keep-alive"), headers
    return version, int(status), headers


def read_body(stream, headers, head=False):
    """One response body, by its framing, so a kept-open connection does not wait for EOF."""
    if head:
        return b""
    if headers.get(b"transfer-encoding") == b"chunked":
        body = b""
        while True:
            size = int(stream.readline().strip(), 16)
            body += stream.read(size)
            assert stream.read(2) == b"\r\n"
            if size == 0:
                return body
    if b"content-length" in headers:
        return stream.read(int(headers[b"content-length"]))
    return stream.read()


def read_response(client, head=False):
    with client.makefile("rb") as stream:
        version, status, headers = read_headers(stream)
        return version, status, headers, read_body(stream, headers, head)


def exchange(port, *parts, eof=False):
    with connect(port) as client:
        for part in parts:
            client.sendall(part)
        if eof:
            client.shutdown(socket.SHUT_WR)
        return read_response(client, head=bool(parts) and parts[0].startswith(b"HEAD "))


def assert_response(response, status, body, *, head=False, version=b"HTTP/1.1"):
    actual_version, actual_status, headers, actual_body = response
    assert (actual_version, actual_status) == (version, status), response[:3]
    assert int(headers[b"content-length"]) == len(body), headers
    assert actual_body == (b"" if head else body)
    return headers


def check_http(port):
    host = b"Host: localhost\r\n"
    assert_response(exchange(port, b"GET / HTTP/1.1\r\n", host, b"\r\n"), 200, b"Kable\n")
    assert_response(exchange(port, b"HEAD /health?probe=1 HTTP/1.1\r\n", host, b"\r\n"),
                    200, b"ok\n", head=True)
    assert_response(exchange(port, b"GET / HTTP/1.0\r\n\r\n"),
                    200, b"Kable\n", version=b"HTTP/1.0")
    assert_response(exchange(port, b"GET /missing HTTP/1.1\r\n", host, b"\r\n"),
                    404, b"Not Found\n")
    headers = assert_response(exchange(port, b"GET /echo HTTP/1.1\r\n", host, b"\r\n"),
                              405, b"Method Not Allowed\n")
    assert headers[b"allow"] == b"POST"

    headers = assert_response(exchange(port, b"POST /echo HTTP/1.1\r\nHo", b"st: localhost\r\n",
                                       b"Transfer-Encoding: chunked\r\n\r\n",
                                       b"2\r\na", b"\x00\r\n1\r\nb\r\n0\r\n\r\n"), 200, b"a\x00b")
    assert headers[b"content-type"] == b"application/octet-stream"

    with connect(port) as client:
        client.sendall(b"POST /health HTTP/1.1\r\n" + host + b"Content-Length: 6\r\n\r\n")
        assert_response(read_response(client), 405, b"Method Not Allowed\n")

    assert_response(exchange(port, b"GET / HTTP/1.1\r\n\r\n"), 400, b"Bad Request\n")
    assert_response(exchange(port, b"GET / HTTP/1.1\r\n", host, host, b"\r\n"),
                    400, b"Bad Request\n")
    assert_response(exchange(port, b"GET / HTTP/1.1\r\nHost: two names\r\n\r\n"),
                    400, b"Bad Request\n")
    for first, rest, status, body in (
        (b"local", b"host \t", 200, b"Kable\n"),
        (b"two ", b"names", 400, b"Bad Request\n"),
    ):
        with connect(port) as client:
            client.sendall(b"GET / HTTP/1.1\r\nHo")
            assert not select.select([client], [], [], 0.05)[0]
            client.sendall(b"st: " + first)
            assert not select.select([client], [], [], 0.05)[0]
            client.sendall(rest + b"\r\n\r\n")
            assert_response(read_response(client), status, body)
    assert_response(exchange(port, b"POST /echo HTTP/1.1\r\n", host,
                             b"Content-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n"),
                    400, b"Bad Request\n")
    assert_response(exchange(port, b"POST /echo HTTP/1.1\r\n", host,
                             b"Content-Length: 2\r\n\r\na", eof=True), 400, b"Bad Request\n")
    assert_response(exchange(port, b"GET /health HTTP/1.1\r\nHost: local", eof=True),
                    400, b"Bad Request\n")
    with connect(port) as client:
        client.shutdown(socket.SHUT_WR)
        assert client.recv(1) == b""
    assert_response(exchange(port, b"POST /echo HTTP/1.1\r\n", host,
                             b"Content-Length: 1048577\r\n\r\n"), 413, b"Content Too Large\n")
    assert_response(exchange(port, b"POST /echo HTTP/1.1\r\n", host,
                             b"Expect: 100-continue\r\nContent-Length: 1\r\n\r\n"),
                    417, b"Expectation Failed\n")
    oversized_expected = b"Expect: 100-continue\r\nContent-Length: 1048577\r\n\r\n"
    assert_response(exchange(port, b"POST /echo HTTP/1.1\r\n", host, oversized_expected),
                    417, b"Expectation Failed\n")
    assert_response(exchange(port, b"POST /echo HTTP/1.1\r\nHost: \t\r\n", oversized_expected),
                    400, b"Bad Request\n")
    assert_response(exchange(port, b"GET / HTTP/1.1\r\n", host,
                             b"X-Large: " + b"a" * 16384),
                    431, b"Request Header Fields Too Large\n")
    request = b"GET /health HTTP/1.1\r\n" + host + b"\r\n"
    assert_response(exchange(port, request + request), 200, b"ok\n")


def check_server_config(binary):
    """Each option of the kable program changes the behaviour it names."""
    def run(*options, host=b"127.0.0.1"):
        return subprocess.Popen([str(binary), *options, "0"], stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def stop(process):
        process.terminate()
        assert process.wait(timeout=8) == 0
        process.stdout.close()
        process.stderr.close()

    bad = subprocess.run([str(binary), "--idle-ms"], capture_output=True, timeout=5)
    assert bad.returncode == 2 and b"usage:" in bad.stderr, bad
    bad = subprocess.run([str(binary), "--nonsense", "1", "0"], capture_output=True, timeout=5)
    assert bad.returncode == 2, bad

    # The connection cap.
    process = run("--max-connections", "3")
    try:
        port = listening_port(process, b"Listening on http://127.0.0.1:")
        idle = [connect(port) for _ in range(6)]
        try:
            time.sleep(0.3)
            refused = 0
            for client in idle:
                client.settimeout(0.05)
                try:
                    refused += client.recv(1) == b""
                except (socket.timeout, ConnectionResetError):
                    pass
            assert refused == 3, refused
        finally:
            for client in idle:
                client.close()
    finally:
        stop(process)

    # The request budget.
    process = run("--read-ms", "300")
    try:
        port = listening_port(process, b"Listening on http://127.0.0.1:")
        with connect(port) as client:
            client.sendall(b"GET /health HTTP/1.1\r\nHost: lo")
            client.settimeout(3)
            started = time.monotonic()
            assert_response(read_response(client), 408, b"Request Timeout\n")
            assert time.monotonic() - started < 2
    finally:
        stop(process)

    # The head limit.
    process = run("--max-head", "200")
    try:
        port = listening_port(process, b"Listening on http://127.0.0.1:")
        assert_response(exchange(port, HEALTH), 200, b"ok\n")
        big = b"GET /health HTTP/1.1\r\nHost: x\r\nX-Pad: " + b"a" * 300 + b"\r\n\r\n"
        assert exchange(port, big)[1] == 431
    finally:
        stop(process)

    # The bind address.
    process = run("--host", "0.0.0.0")
    try:
        port = listening_port(process, b"Listening on http://0.0.0.0:")
        assert_response(exchange(port, HEALTH), 200, b"ok\n")
    finally:
        stop(process)
    print("Kable server option checks passed")


def read_one(stream, head=False):
    version, status, headers = read_headers(stream)
    return version, status, headers, read_body(stream, headers, head)


def check_keep_alive(binary, hello):
    """Connections carry several requests, and end exactly when they should."""
    get = b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n"

    def closed(client):
        client.settimeout(2)
        try:
            return client.recv(1) == b""
        except ConnectionResetError:
            return True

    def start(command, *options):
        process = subprocess.Popen([str(command), *options, "0"], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return process, listening_port(process, b"Listening on http://127.0.0.1:")

    def stop(process):
        process.terminate()
        assert process.wait(timeout=8) == 0
        process.stdout.close()
        process.stderr.close()

    process, port = start(binary, "--max-requests", "4", "--idle-ms", "400")
    try:
        # Sequential requests share one connection, including after a body.
        with connect(port) as client, client.makefile("rb") as stream:
            for _ in range(2):
                client.sendall(get)
                version, status, headers, body = read_one(stream)
                assert (status, body, headers[b"connection"]) == (200, b"ok\n", b"keep-alive"), headers
            client.sendall(b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello")
            assert read_one(stream)[3] == b"hello"
            # The fourth request is the last the connection allows.
            client.sendall(get)
            _, status, headers, body = read_one(stream)
            assert status == 200 and headers[b"connection"] == b"close", headers
            assert closed(client)
        # Pipelined requests come back in order, even when they arrive in one read.
        with connect(port) as client, client.makefile("rb") as stream:
            client.sendall(get + b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
            assert read_one(stream)[3] == b"ok\n"
            assert read_one(stream)[3] == b"Kable\n"
        # A request can ask for the connection to close.
        with connect(port) as client, client.makefile("rb") as stream:
            client.sendall(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            _, status, headers, body = read_one(stream)
            assert (status, body, headers[b"connection"]) == (200, b"ok\n", b"close")
            assert closed(client)
        # HTTP/1.0 closes unless it asks to stay.
        with connect(port) as client, client.makefile("rb") as stream:
            client.sendall(b"GET /health HTTP/1.0\r\n\r\n")
            assert read_one(stream)[2][b"connection"] == b"close"
            assert closed(client)
        with connect(port) as client, client.makefile("rb") as stream:
            for _ in range(2):
                client.sendall(b"GET /health HTTP/1.0\r\nConnection: keep-alive\r\n\r\n")
                _, status, headers, body = read_one(stream)
                assert (status, body, headers[b"connection"]) == (200, b"ok\n", b"keep-alive")
        # A request whose body was not read cannot be followed by another.
        with connect(port) as client, client.makefile("rb") as stream:
            client.sendall(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello")
            _, status, headers, body = read_one(stream)
            assert status == 405 and headers[b"connection"] == b"close", (status, headers)
            assert closed(client)
        # A bad request ends the connection; a missing path does not.
        with connect(port) as client, client.makefile("rb") as stream:
            client.sendall(b"GET /nope HTTP/1.1\r\nHost: x\r\n\r\n")
            _, status, headers, body = read_one(stream)
            assert (status, headers[b"connection"]) == (404, b"keep-alive")
            client.sendall(b"GARBAGE\r\n\r\n")
            _, status, headers, body = read_one(stream)
            assert (status, headers[b"connection"]) == (400, b"close")
            assert closed(client)
        # An idle connection is closed quietly after the idle time.
        with connect(port) as client, client.makefile("rb") as stream:
            client.sendall(get)
            assert read_one(stream)[1] == 200
            started = time.monotonic()
            assert closed(client)
            assert 0.3 < time.monotonic() - started < 1.5, time.monotonic() - started
    finally:
        stop(process)

    # A body streamed to its end leaves the connection ready for the next request.
    process, port = start(hello)
    try:
        with connect(port) as client, client.makefile("rb") as stream:
            for size in (70000, 3, 0):
                client.sendall(b"POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % size
                               + b"\x01" * size)
                _, status, headers, body = read_one(stream)
                assert (status, body, headers[b"connection"]) == (200, b"bytes=%d sum=%d\n" % (size, size), b"keep-alive")
            client.sendall(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
            assert read_one(stream)[3] == b"Hello from Kable!\n"
    finally:
        stop(process)
    print("Kable keep-alive checks passed")


def check_observability(binary):
    """The access log and the counters report what the server did."""
    def metrics(port):
        body = exchange(port, b"GET /metrics HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")[3]
        values = {}
        for line in body.decode().splitlines():
            name, value = line.rsplit(" ", 1)
            values[name] = int(value)
        return values

    process = subprocess.Popen([str(binary), "--access-log", "--metrics", "--max-connections", "4",
                                "--idle-ms", "300", "0"], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        port = listening_port(process, b"Listening on http://127.0.0.1:")
        assert metrics(port)["kable_requests_total"] == 1  # the metrics request counts itself
        # One connection, three requests; the raw bytes tell what a log line should say.
        with connect(port) as client:
            client.sendall(b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n" + b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n"
                           + b"GET /nope HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            raw = b""
            while True:
                chunk = client.recv(65536)
                if not chunk:
                    break
                raw += chunk
        responses = raw.split(b"HTTP/1.1 ")[1:]
        assert [r[:3] for r in responses] == [b"200", b"200", b"404"], raw
        sizes = [len(b"HTTP/1.1 " + r) for r in responses]
        # A malformed request and an echoed body.
        assert exchange(port, b"GARBAGE\r\n\r\n")[1] == 400
        assert exchange(port, b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nConnection: close\r\n\r\nabcd")[3] == b"abcd"
        # Two idle connections wait out the idle time after one request each.
        for _ in range(2):
            with connect(port) as client:
                client.sendall(HEALTH)
                client.settimeout(2)
                read_response_keep = client.makefile("rb")
                read_headers(read_response_keep)
                read_response_keep.read(3)
                assert client.recv(1) == b""
        # More connections than allowed are refused and counted.
        idle = [connect(port) for _ in range(6)]
        time.sleep(0.15)
        for client in idle:
            client.close()
        time.sleep(0.2)
        counts = metrics(port)
        assert counts["kable_connections_refused_total"] >= 2, counts
        assert counts["kable_connections_idle_closed_total"] >= 2, counts
        assert counts["kable_requests_reused_connection_total"] == 2, counts
        assert counts['kable_responses_total{class="2xx"}'] >= 6, counts
        assert counts['kable_responses_total{class="4xx"}'] == 2, counts
        assert counts["kable_connections_active"] >= 1, counts
        assert counts["kable_response_bytes_total"] >= sum(sizes), counts
        # A handler cancelled by shutdown is counted, and its answer is not sent.
        with connect(port) as slow:
            slow.sendall(DELAY)
            time.sleep(0.1)
            process.terminate()
            assert slow.recv(1) == b""
        assert process.wait(timeout=8) == 0
        log = process.stderr.read().decode().splitlines()
    finally:
        if process.poll() is None:
            process.kill()
        process.stdout.close()
        process.stderr.close()
    import re
    pattern = re.compile(r"^(GET|POST|OTHER) (\S+) (\d{3}) (\d+)B (\d+)ms$")
    parsed = [pattern.match(line) for line in log]
    assert all(parsed), log
    entries = [(m.group(1), m.group(2), int(m.group(3)), int(m.group(4))) for m in parsed]
    health = [e for e in entries if e[1] == "/health"]
    assert [e[2] for e in health][:2] == [200, 200] and health[0][3] == sizes[0], (health, sizes)
    assert ("GET", "/nope", 404, sizes[2]) in entries, entries
    assert any(e[0] == "OTHER" and e[1] == "-" and e[2] == 400 for e in entries), entries
    assert any(e[:3] == ("POST", "/echo", 200) for e in entries), entries
    assert not any(e[1] == "/delay" for e in entries), "a cancelled request was logged"
    print("Kable access log and metrics checks passed")


def check_concurrency(port, process):
    with connect(port) as partial, socket.socket() as output, socket.socket() as blocked:
        partial.sendall(b"POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\na")
        body = bytes(range(256)) * 4096
        for client in (output, blocked):
            client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
            client.settimeout(15)
            client.connect(("127.0.0.1", port))
            client.sendall(b"POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1048576\r\n\r\n")
            client.sendall(body)
            assert client.recv(1, socket.MSG_PEEK) == b"H"

        def health(_):
            response = exchange(port, HEALTH)
            assert_response(response, 200, b"ok\n")

        with ThreadPoolExecutor(max_workers=8) as workers:
            list(workers.map(health, range(24)))

        with connect(port) as delayed:
            delayed.sendall(DELAY)
            assert_response(exchange(port, HEALTH), 200, b"ok\n")
            assert not select.select([delayed], [], [], 0.05)[0], "delayed reply already readable"
            process.terminate()
            assert delayed.recv(1) == b"", "shutdown sent a cancelled reply"
            assert partial.recv(1) == b""
            assert_response(read_response(output), 200, body)
            # The peer that never consumes its response must not hold up shutdown.
            assert process.wait(timeout=8) == 0


def check_delayed_handler(port, immediate=HEALTH, body=b"ok\n", delayed_request=DELAY):
    with connect(port) as delayed:
        delayed.sendall(delayed_request)
        assert not select.select([delayed], [], [], 0.05)[0], "delay replied immediately"
        assert_response(exchange(port, immediate), 200, body)
        assert not select.select([delayed], [], [], 0)[0], "the immediate reply was blocked by the timer"
        assert_response(read_response(delayed), 200, b"done\n")


def check_hello_server(binary):
    with subprocess.Popen([str(binary)], stdout=subprocess.PIPE) as process:
        try:
            port = listening_port(process, b"Listening on http://127.0.0.1:")
            check_delayed_handler(
                port,
                immediate=b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n",
                body=b"Hello from Kable!\n",
                delayed_request=DELAY.replace(b"/delay ", b"/delay?test=1 "),
            )
            process.terminate()
            assert process.wait(timeout=5) == 0
        finally:
            if process.poll() is None:
                process.kill()
    print("Kable hello server checks passed")


def check_json_codec(binary):
    def run(payload):
        return subprocess.run([binary], input=payload, capture_output=True, timeout=5)

    for payload in (
        b' [ null, true, false, {}, [], {"nested":[1,2,3]} ] ',
        br'{"\u0078":"\b\f\n\r\t\/\\\"\u0000\ud83d\ude00"}',
        '"café سماء"'.encode(),
        b"[" * 128 + b"0" + b"]" * 128,
    ):
        result = run(payload)
        assert result.returncode == 0, (payload, result.stderr)
        assert json.loads(result.stdout) == json.loads(payload)
    number = b"-12345678901234567890123.004500E+1234567"
    assert run(number).stdout == number

    for payload in (
        b"", b"true false", b"+1", b"01", b".5", b"1.", b"1e-", b"NaN",
        b"[1,]", b'{"key":}', b'{"a":0,}', br'{"a":1,"\u0061":2}',
        b'\x0bnull', b'"\x00"', b'"\xc0\x80"', b'"\xf4\x90\x80\x80"',
        br'"\x20"', br'"\u123"', br'"\ud800"', br'"\udc00"', br'"\ud800\u0020"',
        b"[" * 129 + b"0" + b"]" * 129,
    ):
        result = run(payload)
        assert result.returncode == 1 and result.stderr, (payload, result)
    assert run(b"[0,?]").stderr.startswith(b"3:")
    print("Kable JSON codec checks passed")


def check_todo_pipeline(binary):
    get = b"GET /todos HTTP/1.1\r\nHost: localhost\r\n\r\n"
    post = b"POST /todos HTTP/1.1\r\nHost: localhost\r\n"

    def headers(payload, request=post):
        return request + b"Content-Type: application/json\r\nContent-Length: " + str(len(payload)).encode() + b"\r\n\r\n"

    with subprocess.Popen([binary], stdout=subprocess.PIPE) as process:
        try:
            port = listening_port(process, b"Listening on http://127.0.0.1:")
            slow = b'{"title":"slow"}'
            fast = b'{"title":"fast"}'
            with connect(port) as paused:
                paused.sendall(headers(slow) + slow[:8])
                assert_response(exchange(port, get), 200, b"[]")
                assert_response(exchange(port, headers(fast), fast), 201, b'{"id":1}')
                paused.sendall(slow[8:])
                assert_response(read_response(paused), 201, b'{"id":2}')
            item = get.replace(b"/todos", b"/todos/1")
            first = b'{"id":1,"title":"fast","done":false}'
            assert_response(exchange(port, item), 200, first)
            assert_response(exchange(port, item.replace(b"/1 ", b"/1?id=2 ")), 200, first)
            assert_response(exchange(port, item.replace(b"GET ", b"HEAD ")), 200, first, head=True)
            for suffix in (b"", b"0", b"3", b"-1", b"1a", b"%31", b"1/", b"1/2", b"9" * 32):
                assert_response(exchange(port, item.replace(b"/1 ", b"/" + suffix + b" ")), 404, b"Not Found\n")
            allow = assert_response(exchange(port, item.replace(b"GET ", b"POST ")), 405, b"Method Not Allowed\n")
            assert allow[b"allow"] == b"GET, HEAD, PATCH"

            patch = b"PATCH /todos/1 HTTP/1.1\r\nHost: localhost\r\n"
            complete = b'{"done":true}'
            reopen = b'{"done":false}'
            updated = b'{"id":1,"title":"fast","done":true}'
            second_patch = patch.replace(b"/1 ", b"/2 ")
            second_updated = b'{"id":2,"title":"slow","done":true}'
            with connect(port) as paused:
                paused.sendall(headers(complete, patch) + complete[:8])
                assert_response(exchange(port, headers(complete, second_patch), complete), 200, second_updated)
                assert_response(exchange(port, item), 200, first)
                paused.sendall(complete[8:])
                assert_response(read_response(paused), 200, updated)
            assert_response(exchange(port, item), 200, updated)
            assert_response(exchange(port, item.replace(b"/1 ", b"/2 ")), 200, second_updated)
            with connect(port) as reset:
                reset.sendall(headers(reopen, patch) + reopen[:8])
                reset.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            for payload in (b"{", b"{}", b'{"done":"false"}', b'{"done":0}', b'{"done":null}'):
                assert_response(exchange(port, headers(payload, patch), payload), 400, b"Bad Request\n")
            assert_response(exchange(port, patch + b"Content-Length: 1\r\n\r\n"), 415, b"Unsupported Media Type\n")
            for suffix in (b"0", b"bad"):
                invalid = patch.replace(b"/1 ", b"/" + suffix + b" ")
                assert_response(exchange(port, headers(complete, invalid)), 404, b"Not Found\n")
            missing = patch.replace(b"/1 ", b"/99 ")
            assert_response(exchange(port, headers(complete, missing), complete), 404, b"Not Found\n")
            assert_response(exchange(port, item), 200, updated)
            assert_response(exchange(port, headers(reopen, patch), reopen), 200, first)
            with connect(port) as reset:
                reset.sendall(headers(slow) + slow[:8])
                reset.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            for payload in (b"{", b"{}", b'{"title":7}', b'{"title":""}', b'{"title":"a","title":"b"}'):
                assert_response(exchange(port, headers(payload), payload), 400, b"Bad Request\n")
            assert_response(exchange(port, post + b"Content-Length: 100\r\n\r\n"), 415, b"Unsupported Media Type\n")
            large = b"x" * 4097
            assert_response(exchange(port, headers(large), large), 413, b"Content Too Large\n")
            expected = b'[{"id":1,"title":"fast","done":false},{"id":2,"title":"slow","done":true}]'
            assert_response(exchange(port, get), 200, expected)
            assert_response(exchange(port, get.replace(b"GET ", b"HEAD ")), 200, expected, head=True)
            allow = assert_response(exchange(port, get.replace(b"GET ", b"PUT ")), 405, b"Method Not Allowed\n")
            assert allow[b"allow"] == b"GET, HEAD, POST"
            assert_response(exchange(port, get.replace(b"/todos", b"/unknown")), 404, b"Not Found\n")
            escaped = br'{"\u0074itle":"say \"hi\"\n\ud83d\ude00","extra":[true,null]}'
            assert_response(exchange(port, headers(escaped), escaped), 201, b'{"id":3}')
            version, status, response_headers, expected = exchange(port, get)
            assert status == 200 and response_headers[b"content-type"] == b"application/json"
            assert json.loads(expected)[-1] == {"id": 3, "title": 'say "hi"\n😀', "done": False}
            with connect(port) as pending:
                pending.sendall(headers(slow) + slow[:8])
                assert_response(exchange(port, get), 200, expected)
                process.terminate()
                assert process.wait(timeout=5) == 0
        finally:
            if process.poll() is None:
                process.kill()
    print("Kable todo pipeline checks passed")


def check_static_files(command, directory, check_write_timeout=False):
    root = directory / "public"
    root.mkdir()
    pages = root / "pages"
    pages.mkdir()
    outside = directory / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_bytes(b"outside the document root")
    (root / "external.txt").symlink_to(outside / "secret.txt")
    (root / "external").symlink_to(outside, target_is_directory=True)
    (root / "index.html").write_bytes(b"<h1>Kable</h1>\n")
    (pages / "index.html").write_bytes(b"<p>Nested index</p>\n")
    (pages / "a b.txt").write_bytes(b"A file with spaces\n")
    (root / "payload.bin").write_bytes(b"\x00\x01\xff")
    large = bytes(range(256)) * 5000 + b"last chunk"
    (root / "large.bin").write_bytes(large)
    (root / "empty").touch()
    stalled_path = root / "stalled.bin"
    with stalled_path.open("wb") as file:
        file.truncate(16 * 1024 * 1024)
    os.mkfifo(root / "pipe")

    with subprocess.Popen([*command, str(root), "0"], stdout=subprocess.PIPE) as process:
        try:
            port = listening_port(process, b"Listening on http://127.0.0.1:")

            def request(path, method=b"GET", headers=b""):
                return exchange(port, method + b" " + path + b" HTTP/1.1\r\nHost: localhost\r\n" + headers + b"\r\n")

            headers = assert_response(request(b"/"), 200, b"<h1>Kable</h1>\n")
            assert headers[b"content-type"] == b"text/html; charset=utf-8"
            assert_response(request(b"/pages/"), 200, b"<p>Nested index</p>\n")
            headers = assert_response(request(b"/pages/a%20b.txt?download"), 200, b"A file with spaces\n")
            assert headers[b"content-type"] == b"text/plain; charset=utf-8"
            headers = assert_response(request(b"/payload.bin"), 200, b"\x00\x01\xff")
            assert headers[b"content-type"] == b"application/octet-stream"
            assert_response(request(b"/payload.bin", b"HEAD"), 200, b"\x00\x01\xff", head=True)
            assert_response(request(b"/empty"), 200, b"")
            headers = assert_response(request(b"/large.bin"), 200, large)
            assert headers[b"accept-ranges"] == b"bytes" and b"content-range" not in headers
            half_closed = exchange(port, b"GET /large.bin HTTP/1.1\r\nHost: localhost\r\n\r\n", eof=True)
            assert_response(half_closed, 200, large)
            assert_response(request(b"/large.bin", b"HEAD"), 200, large, head=True)
            # A streamed file leaves the connection ready for the next request.
            with connect(port) as client, client.makefile("rb") as stream:
                for _ in range(2):
                    client.sendall(b"GET /large.bin HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    _, status, headers, body = read_one(stream)
                    assert (status, body, headers[b"connection"]) == (200, large, b"keep-alive")
                client.sendall(b"GET /payload.bin HTTP/1.1\r\nHost: localhost\r\n\r\n")
                assert read_one(stream)[3] == b"\x00\x01\xff"
            for value, start, end in (
                (b"bytes=65000-140000", 65000, 140000),
                (b"\tByTeS=\t65000-65019 \t", 65000, 65019),
                (b"bytes=" + b"0" * 247 + b"0-0", 0, 0),
                (f"bytes={len(large) - 19}-".encode(), len(large) - 19, len(large) - 1),
                (f"bytes={len(large) - 19}-999999999999999999999".encode(), len(large) - 19, len(large) - 1),
                (b"bytes=-19", len(large) - 19, len(large) - 1),
                (b"bytes=-999999999999999999999", 0, len(large) - 1),
            ):
                headers = assert_response(request(b"/large.bin", headers=b"rAnGe: " + value + b"\r\n"),
                                          206, large[start:end + 1])
                assert headers[b"content-range"] == f"bytes {start}-{end}/{len(large)}".encode(), headers
                assert headers[b"accept-ranges"] == b"bytes", headers
                assert headers[b"content-type"] == b"application/octet-stream", headers
            with connect(port) as client:
                client.sendall(b"GET /payload.bin HTTP/1.1\r\nHost: localhost\r\nRa")
                assert not select.select([client], [], [], 0.05)[0]
                client.sendall(b"nGe: bytes=1-")
                assert not select.select([client], [], [], 0.05)[0]
                client.sendall(b"1\r\n\r\n")
                headers = assert_response(read_response(client), 206, b"\x01")
                assert headers[b"content-range"] == b"bytes 1-1/3", headers
            for path, size, value in (
                (b"/large.bin", len(large), f"bytes={len(large)}-".encode()),
                (b"/large.bin", len(large), b"bytes=999999999999999999999-"),
                (b"/large.bin", len(large), b"bytes=-0"),
                (b"/empty", 0, b"bytes=0-"),
            ):
                headers = assert_response(request(path, headers=b"Range: " + value + b"\r\n"), 416, b"")
                assert headers[b"content-range"] == f"bytes */{size}".encode(), headers
            assert_response(request(b"/empty", headers=b"Range: bytes=-1\r\n"), 200, b"")
            for extra in (
                b"Range: records=0-1\r\n",
                b"Range: bytes=2-1\r\n",
                b"Range: bytes=1-2junk\r\n",
                b"Range: bytes=0-0,2-2\r\n",
                b"Range: bytes=0-0\r\nRange: bytes=2-2\r\n",
                b"Range: bytes=0-0\r\nIf-Range: \"unavailable\"\r\n",
                b"Range: bytes=" + b"0" * 248 + b"0-0\r\n",
            ):
                headers = assert_response(request(b"/payload.bin", headers=extra), 200, b"\x00\x01\xff")
                assert b"content-range" not in headers, headers
            headers = assert_response(request(b"/payload.bin", b"HEAD", b"Range: bytes=1-1\r\n"),
                                      200, b"\x00\x01\xff", head=True)
            assert b"content-range" not in headers, headers
            headers = assert_response(request(b"/", b"POST"), 405, b"Method Not Allowed\n")
            assert headers[b"allow"] == b"GET, HEAD"
            for path in (b"/missing", b"/pages", b"/pipe", b"/external.txt",
                         b"/external/secret.txt", b"/%2e%2e/outside/secret.txt"):
                assert_response(request(path), 404, b"Not Found\n")
            for path in (b"/%xz", b"/%00", b"/short%"):
                assert_response(request(path), 400, b"Bad Request\n")
            with slow_download(port, stalled_path) as (stalled, _):
                assert holds_file(process, stalled_path), "slow transfer finished before backpressure"
                assert_response(request(b"/"), 200, b"<h1>Kable</h1>\n")
                assert holds_file(process, stalled_path), "slow transfer finished while serving another request"
                stalled.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            wait_for_file_release(process, stalled_path, 2)
            if check_write_timeout:
                check_stream_idle_timeout(port, process, stalled_path)
            assert_response(request(b"/"), 200, b"<h1>Kable</h1>\n")
            process.terminate()
            assert process.wait(timeout=5) == 0
        finally:
            if process.poll() is None:
                process.kill()
    library = build_file_gate(directory)
    check_stream_write_order(command, directory, root, large)
    check_stream_shutdown(command, root, library)
    check_stream_truncation(command, root, library)
    print("Kable static file checks passed")


@contextmanager
def slow_download(port, path, offset=None):
    with socket.socket() as client:
        client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65_536)
        client.settimeout(8)
        client.connect(("127.0.0.1", port))
        range_header = b"" if offset is None else f"Range: bytes={offset}-\r\n".encode()
        client.sendall(b"GET /" + os.fsencode(path.name) + b" HTTP/1.1\r\nHost: localhost\r\n" + range_header + b"\r\n")
        with client.makefile("rb") as stream:
            version, status, headers = read_headers(stream)
            size = path.stat().st_size
            assert version == b"HTTP/1.1" and status == (200 if offset is None else 206), (version, status)
            if offset is not None:
                assert headers[b"content-range"] == f"bytes {offset}-{size - 1}/{size}".encode(), headers
            assert int(headers[b"content-length"]) == size - (offset or 0), headers
            yield client, stream


def check_stream_idle_timeout(port, process, path):
    chunk = bytes(512 * 1024)
    offset = 64 * 1024
    with slow_download(port, path, offset) as (_, stream):
        for _ in range(6):
            time.sleep(1)
            assert stream.read(len(chunk)) == chunk, "paced download ended early"
        assert holds_file(process, path), "stream closed despite continued write progress"
        remaining = path.stat().st_size - offset - 6 * len(chunk)
        assert stream.read() == bytes(remaining), "paced download lost bytes past the original deadline"

    start = time.monotonic()
    with slow_download(port, path):
        assert holds_file(process, path), "stalled stream never held the file"
        wait_for_file_release(process, path, 8)
        assert time.monotonic() - start >= 4.75, "stalled stream expired too early"


def build_stream_write_order(directory):
    library = directory / "stream-write-order.so"
    subprocess.run(["cc", "-shared", "-fPIC", str(ROOT / "tests/stream_write_order.c"),
                    "-ldl", "-o", str(library)], check=True)
    return library


def check_buffered_write(binary, directory):
    library = build_stream_write_order(directory)
    env = os.environ | {"LD_PRELOAD": str(library)}
    with subprocess.Popen([binary], stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env) as process:
        try:
            port = listening_port(process, b"Listening on http://127.0.0.1:")
            request = b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"
            assert_response(exchange(port, request), 200, b"Hello from Kable!\n")
            process.terminate()
            _, stderr = process.communicate(timeout=5)
            assert process.returncode == 0 and stderr == b"stream-test: wrote\n", stderr
        finally:
            if process.poll() is None:
                process.kill()


def check_stream_write_order(command, directory, root, body):
    library = build_stream_write_order(directory)
    env = os.environ | {"LD_PRELOAD": str(library)}
    with subprocess.Popen([*command, str(root), "0"], env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        try:
            port = listening_port(process, b"Listening on http://127.0.0.1:")
            request = b"GET /large.bin HTTP/1.1\r\nHost: localhost\r\n\r\n"
            version, status, headers, sent = exchange(port, request)
            assert version == b"HTTP/1.1" and status == 200, (version, status)
            assert int(headers[b"content-length"]) == len(body) and sent == b"", (headers, sent)
            wait_for_file_release(process, root / "large.bin", 2)
            assert_response(exchange(port, request), 200, body)
            process.terminate()
            _, stderr = process.communicate(timeout=5)
            assert process.returncode == 0, stderr
        finally:
            if process.poll() is None:
                process.kill()

    prefix = b"stream-test: "
    trace = [line.removeprefix(prefix) for line in stderr.splitlines() if line.startswith(prefix)]
    queued, wrote = b"queued file work", b"wrote"
    # Each request first opens the file and writes headers. The first body
    # write fails to start. Each read in the next request follows a write.
    rejected = [queued, wrote, queued, b"write rejected"]
    chunks = (len(body) + 65_535) // 65_536
    assert trace == rejected + [queued, wrote] * (chunks + 1), stderr


def check_stream_shutdown(command, root, library):
    path = root / "large.bin"
    with gated_file_server([*command, str(root), "0"], root, library, gates=8) as (process, port, started, permit):
        with connect(port) as client:
            client.sendall(b"GET /large.bin HTTP/1.1\r\nHost: localhost\r\n\r\n")
            wait_for_held_read(started, b"D")
            with client.makefile("rb") as stream:
                _, status, headers = read_headers(stream)
                assert status == 200 and int(headers[b"content-length"]) == path.stat().st_size
                assert_response(exchange(port, b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"),
                                200, b"<h1>Kable</h1>\n")
                process.terminate()
                wait_for_listener_shutdown(port)
                assert process.poll() is None, "shutdown returned before the chunk read joined"
                assert holds_file(process, path), "shutdown closed the file during the read"
                assert os.write(permit, b"R") == 1
                assert stream.read() == b"", "the cancelled read sent a chunk"
                assert process.wait(timeout=5) == 0, process.stderr.read()


def check_stream_truncation(command, root, library):
    path = root / "large.bin"
    size = path.stat().st_size
    with gated_file_server([*command, str(root), "0"], root, library, gates=8) as (process, port, started, permit):
        with connect(port) as client:
            client.sendall(b"GET /large.bin HTTP/1.1\r\nHost: localhost\r\n\r\n")
            wait_for_held_read(started, b"D")
            path.write_bytes(b"")
            assert os.write(permit, b"R") == 1
            _, status, headers, body = read_response(client)
            assert status == 200 and int(headers[b"content-length"]) == size and body == b""
        wait_for_file_release(process, path, 2)
        assert_response(exchange(port, b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"),
                        200, b"<h1>Kable</h1>\n")
        process.terminate()
        assert process.wait(timeout=5) == 0, process.stderr.read()


def holds_file(process, path):
    for descriptor in Path(f"/proc/{process.pid}/fd").iterdir():
        try:
            if descriptor.readlink() == path:
                return True
        except FileNotFoundError:
            pass
    return False


def wait_for_file_release(process, path, timeout):
    deadline = time.monotonic() + timeout
    while holds_file(process, path):
        assert time.monotonic() < deadline, "stream kept the file open"
        time.sleep(0.01)


def check_timeout(port):
    with connect(port) as stalled, connect(port) as body:
        stalled.sendall(b"GET /health HTTP/1.1\r\nHost: local")
        body.sendall(b"POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\n\r\na")
        assert not select.select([stalled, body], [], [], 5)[0], "request expired too early"
        stalled.sendall(b"host\r\n")
        body.sendall(b"b")
        assert select.select([stalled], [], [], 7)[0], "another read reset the request deadline"
        assert_response(read_response(stalled), 408, b"Request Timeout\n")
        assert select.select([body], [], [], 2)[0], "a body fragment reset the request deadline"
        assert_response(read_response(body), 408, b"Request Timeout\n")


def check_thunk_message(binary):
    message = b"hello\n\nworld\n.\n"
    cases = (
        ([], message, 0, b"Message (13 bytes)\nhello\n\nworld\n", b""),
        (["--check"], message, 0, b"", b""),
        ([], b".", 0, b"Message (0 bytes)\n", b""),
        ([], b"unfinished\n", 1, b"", b"thunk-message: expected a line containing only '.'\n"),
    )
    for args, data, status, stdout, stderr in cases:
        result = subprocess.run([binary, *args], input=data, capture_output=True, timeout=5)
        assert (result.returncode, result.stdout, result.stderr) == (status, stdout, stderr), result
    print("Kable thunk message checks passed")


def check_async_read(command, directory):
    first = directory / "first.bin"
    second = directory / "a second file.bin"
    empty = directory / "empty"
    oversized = directory / "oversized"
    fifo = directory / "fifo"
    payload = bytes(range(256)) * 256
    first.write_bytes(payload)
    second.write_bytes(b"Kable\x00file read\n")
    empty.touch()
    oversized.write_bytes(payload + b"!")
    os.mkfifo(fifo)

    def run(*args):
        result = subprocess.run([*command, *args], capture_output=True, timeout=10)
        assert result.returncode in (0, 1), result
        return result

    result = run(first, second)
    assert result.returncode == 0 and result.stdout == payload + second.read_bytes(), result.stderr
    result = run(empty, empty)
    assert result.returncode == 0 and result.stdout == b"", result.stderr
    failures = [((oversized, second), b"first file failed"),
                ((first, directory / "missing"), b"second file failed"),
                ((fifo, second), b"first file failed"),
                ((first, second, "0"), b"deadline expired")]
    for args, expected in failures:
        result = run(*args)
        assert result.returncode == 1 and result.stdout == b"" and expected in result.stderr, result

    library = build_file_gate(directory)
    growing = directory / "example.txt"
    too_large = f"async-read: first file failed (operation error {-errno.EFBIG})\n".encode()
    growth_cases = (
        (payload[:6], payload[6:16 * 1024 + 1], 0),
        (payload[:6], payload[6:], 0),
        (payload, b"!", 1),
    )
    for prefix, tail, expected in growth_cases:
        growing.write_bytes(prefix)
        with gated_file_process([*command, str(growing), str(empty)], directory, library) as (
            process, started, permit
        ):
            wait_for_held_read(started)
            with growing.open("ab") as output:
                output.write(tail)
            assert os.write(permit, b"R") == 1
            stdout, stderr = process.communicate(timeout=5)
            assert process.returncode == expected, stderr
            if expected == 0:
                assert stdout == prefix + tail, stderr
            else:
                assert stdout == b"" and stderr == too_large, stderr
    print("Kable async file checks passed")


def check_file_copy(command, directory):
    library = directory / "short-file-write.so"
    subprocess.run(["cc", "-shared", "-fPIC", str(ROOT / "tests/short_file_write.c"),
                    "-ldl", "-pthread", "-o", str(library)], check=True)
    env = os.environ | {"LD_PRELOAD": str(library)}
    source = directory / "copy source"
    destination = directory / "copy destination"
    payload = bytes(range(253)) * 570 + b"last chunk"
    source.write_bytes(payload)

    def copy(source, destination, *args, env=env):
        return subprocess.run([*command, str(source), str(destination), *args],
                              env=env, capture_output=True, timeout=10)

    result = copy(source, destination)
    assert result.returncode == 0 and destination.read_bytes() == payload, result.stderr
    result = copy(source, source)
    assert result.returncode == 1 and source.read_bytes() == payload, result.stderr
    empty = directory / "empty source"
    empty.touch()
    empty_copy = directory / "empty copy"
    result = copy(empty, empty_copy)
    assert result.returncode == 0 and empty_copy.read_bytes() == b"", result.stderr

    failed = directory / "failed copy"
    result = copy(source, failed, env=env | {"KABLE_TEST_WRITE_FAIL": "1"})
    assert result.returncode == 1 and b"write failed after 4093 bytes" in result.stderr, result.stderr
    assert failed.read_bytes() == payload[:4093]

    cancelled = directory / "cancelled copy"
    result = copy(source, cancelled, "0")
    assert result.returncode == 1 and b"write timed out after 0 bytes" in result.stderr, result.stderr
    assert cancelled.read_bytes() == b""

    started, notify = os.pipe()
    release, permit = os.pipe()
    gated_env = env | {"KABLE_TEST_WRITE_STARTED": str(notify), "KABLE_TEST_WRITE_RELEASE": str(release)}
    partial = directory / "partial copy"
    try:
        with subprocess.Popen([*command, str(source), str(partial), "500"], env=gated_env,
                              pass_fds=(notify, release), stderr=subprocess.PIPE) as process:
            try:
                wait_for_held_read(started, b"W")
                time.sleep(0.75)
                assert process.poll() is None, "copy exited before the write worker joined"
                assert partial.read_bytes() == payload[:4093]
                assert os.write(permit, b"R") == 1
                assert process.wait(timeout=5) == 1
                assert b"write timed out after 4093 bytes" in process.stderr.read()
                assert partial.read_bytes() == payload[:4093]
            finally:
                if process.poll() is None:
                    process.kill()
    finally:
        for fd in (started, notify, release, permit):
            os.close(fd)

    truncated = directory / "large.bin"
    truncated.write_bytes(payload)
    truncated_copy = directory / "truncated copy"
    read_gate = build_file_gate(directory)
    with gated_file_process([*command, str(truncated), str(truncated_copy)], directory, read_gate,
                            gates=8) as (process, started, permit):
        wait_for_held_read(started, b"D")
        prefix = payload[:4096]
        truncated.write_bytes(prefix)
        assert os.write(permit, b"R") == 1
        assert process.wait(timeout=5) == 1
        assert b"file-copy: source ended early" in process.stderr.read()
        assert truncated_copy.read_bytes() == prefix
    print("Kable scoped file copy checks passed")


@contextmanager
def gated_file_process(command, directory, library, gates=1, reset_notify=None):
    started, notify = os.pipe()
    release, permit = os.pipe()
    env = os.environ | {
        "LD_PRELOAD": str(library),
        "KABLE_TEST_FILE_STARTED": str(notify),
        "KABLE_TEST_FILE_RELEASE": str(release),
        "KABLE_TEST_FILE_GATES": str(gates),
        "UV_THREADPOOL_SIZE": "2",
    }
    fds = (notify, release)
    if reset_notify is not None:
        env["KABLE_TEST_TCP_RESET"] = str(reset_notify)
        fds += (reset_notify,)
    try:
        with subprocess.Popen(command, cwd=directory, env=env, pass_fds=fds,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0) as process:
            try:
                yield process, started, permit
            finally:
                if process.poll() is None:
                    process.kill()
    finally:
        for fd in (started, notify, release, permit):
            os.close(fd)


@contextmanager
def gated_file_server(command, directory, library, gates=1, reset_notify=None):
    with gated_file_process(command, directory, library, gates, reset_notify) as (process, started, permit):
        port = listening_port(process, b"Listening on http://127.0.0.1:")
        yield process, port, started, permit


def check_file_collection(binary, directory):
    root = directory / "file collection"
    root.mkdir()
    path = root / "large.bin"
    payload = bytes(range(256)) * 257
    for data, limit, budget, code, error in (
        (b"", 0, [], 0, b""),
        (payload, len(payload), [], 0, b""),
        (payload, len(payload) - 1, [], 1, f"collect-file: exceeds {len(payload) - 1} bytes\n".encode()),
        (payload, len(payload), ["0"], 1, b"collect-file: deadline expired\n"),
    ):
        path.write_bytes(data)
        result = subprocess.run([binary, path, str(limit), *budget], capture_output=True, timeout=5)
        assert (result.returncode, result.stderr) == (code, error), result
        assert result.stdout == (data if code == 0 else b"")
    command = [binary, path, str(len(payload)), "500"]
    with gated_file_process(command, root, build_file_gate(directory), gates=8) as (process, started, permit):
        wait_for_held_read(started, b"D")
        assert not select.select([process.stderr], [], [], 0.75)[0], "collection returned before its read joined"
        os.write(permit, b"R")
        stdout, stderr = process.communicate(timeout=5)
        assert (process.returncode, stdout, stderr) == (1, b"", b"collect-file: deadline expired\n")
    print("Kable file collection checks passed")


def check_timed_file_read(command, directory):
    root = directory / "timed read"
    root.mkdir()
    payload = b"file position survives the deadline\x00\n"
    (root / "large.bin").write_bytes(payload)
    library = build_file_gate(directory)
    with gated_file_process([*command, "--timed-read"], root, library, gates=8) as (process, started, permit):
        wait_for_held_read(started, b"D")
        assert not select.select([process.stdout], [], [], 0.75)[0], "timed read returned before the worker joined"
        assert os.write(permit, b"R") == 1
        stdout, stderr = process.communicate(timeout=5)
        assert process.returncode == 0, stderr
        assert stdout == b"timed out\n" + payload, (stdout, stderr)
    print("Kable timed file read and retry checks passed")


def wait_for_held_read(started, expected=b"A"):
    assert select.select([started], [], [], 5)[0], "file worker did not start"
    token = os.read(started, 1)
    if expected is not None:
        assert token == expected
    return token


def wait_for_listener_shutdown(port):
    deadline = time.monotonic() + 5
    while True:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                pass
        except ConnectionRefusedError:
            return
        except ConnectionResetError:
            # A connection queued just before close can be reset first.
            pass
        assert time.monotonic() < deadline, "shutdown kept accepting connections"
        time.sleep(0.01)


def build_file_gate(directory):
    library = directory / "hold-file-read.so"
    subprocess.run(["cc", "-shared", "-fPIC", str(ROOT / "tests/hold_file_read.c"),
                    "-ldl", "-pthread", "-o", str(library)], check=True)
    return library


def assert_received(client, data):
    received = bytearray()
    while len(received) < len(data):
        chunk = client.recv(len(data) - len(received))
        assert chunk, "connection closed before the full echo"
        received.extend(chunk)
    assert received == data


def listening_port(process, prefix):
    ready, _, _ = select.select([process.stdout], [], [], 15)
    assert ready, "server did not announce its port"
    address = process.stdout.readline()
    assert address.startswith(prefix), address
    return int(address.rsplit(b":", 1)[1])


def read_log_until(stream, message):
    logs = bytearray()
    while message not in logs:
        assert select.select([stream], [], [], 5)[0], logs
        line = stream.readline()
        assert line, logs
        logs.extend(line)
    return logs


def check_socket_session(command):
    """The tcp-session behaviour, served as straight-line tasks on one thread."""
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          bufsize=0) as process:
        try:
            port = listening_port(process, b"Listening on 127.0.0.1:")
            with connect(port) as batched:
                batched.sendall(b"one\ntwo\nleft")
                assert_received(batched, b"one\ntwo\n")
                batched.sendall(b"over\nunfinished")
                assert_received(batched, b"leftover\n")
                batched.shutdown(socket.SHUT_WR)
                assert batched.recv(1) == b""
                read_log_until(process.stderr, b"Closed session with 10 buffered bytes.")

            with connect(port) as overlong:
                overlong.sendall(b"x" * 16385)
                assert overlong.recv(1) == b""
                read_log_until(process.stderr, b"Closed session with 16385 buffered bytes.")

            with connect(port) as idle:
                idle.sendall(b"retry limit")
                assert idle.recv(1) == b""
                logs = read_log_until(process.stderr, b"Closed session with 11 buffered bytes.")
                assert logs.count(b"Retrying idle read.") == 1, logs

            # One session waiting mid-line must not hold up the others.
            with connect(port) as first:
                first.sendall(b"first fragment ")
                assert not select.select([first], [], [], 0.05)[0]
                many = [connect(port) for _ in range(50)]
                try:
                    for index, client in enumerate(many):
                        client.sendall(b"client %d\n" % index)
                    for index, client in enumerate(many):
                        assert_received(client, b"client %d\n" % index)
                finally:
                    for client in many:
                        client.close()
                first.sendall(b"continued\n")
                assert_received(first, b"first fragment continued\n")
        finally:
            if process.poll() is None:
                process.kill()
    print("Kable straight-line session checks passed")


def check_httpd_body(binary):
    """The straight-line server collects a request body and rejects bad requests."""
    with subprocess.Popen([str(binary)], stdout=subprocess.PIPE) as process:
        try:
            port = listening_port(process, b"Listening on http://127.0.0.1:")
            payload = bytes(range(256)) * 200
            with connect(port) as client:
                client.sendall(b"POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\n\r\n" % len(payload)
                               + payload[:1000])
                time.sleep(0.05)
                client.sendall(payload[1000:])
                data = b""
                while True:
                    chunk = client.recv(65536)
                    if not chunk:
                        break
                    data += chunk
                assert data.startswith(b"HTTP/1.1 200 OK"), data[:80]
                assert data.endswith(payload), len(data)
            for request, status in (
                (b"GET / HTTP/1.1\r\n\r\n", b"400"),
                (b"GARBAGE\r\n\r\n", b"400"),
                (b"GET / HTTP/2.0\r\nHost: x\r\n\r\n", b"505"),
                (b"GET / HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\n\r\n", b"417"),
                (b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 2000000\r\n\r\n", b"413"),
            ):
                with connect(port) as client:
                    client.sendall(request)
                    assert client.recv(12)[9:12] == status, (request, status)
            # Bodies stream: five MiB passes through a handler that never holds it all.
            size = 5 * 1024 * 1024
            upload = bytes((i * 7) % 251 for i in range(65536)) * (size // 65536)
            with connect(port) as client:
                client.settimeout(10)
                client.sendall(b"POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % size)
                for at in range(0, size, 50000):
                    client.sendall(upload[at:at + 50000])
                body = read_response(client)
            assert body[1] == 200 and body[3] == b"bytes=%d sum=%d\n" % (size, sum(upload)), body[:2] + (body[3][:60],)
            # The same through chunked framing, with pieces split across reads.
            pieces = [upload[i:i + 30000] for i in range(0, 300000, 30000)]
            framed = b"".join(b"%x\r\n" % len(piece) + piece + b"\r\n" for piece in pieces) + b"0\r\n\r\n"
            with connect(port) as client:
                client.settimeout(10)
                client.sendall(b"POST /upload HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n")
                for at in range(0, len(framed), 7000):
                    client.sendall(framed[at:at + 7000])
                    time.sleep(0.001)
                body = read_response(client)
            expected = b"".join(pieces)
            assert body[1] == 200 and body[3] == b"bytes=%d sum=%d\n" % (len(expected), sum(expected)), body[3][:60]
            # The handler's limit holds: 413 from the head when declared, and mid-body when chunked.
            assert exchange(port, b"POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: 20000000\r\n\r\n")[1] == 413
            with connect(port) as client:
                client.settimeout(10)
                client.sendall(b"POST /upload HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n")
                chunk = b"y" * 1048576
                try:
                    for _ in range(20):
                        client.sendall(b"%x\r\n" % len(chunk) + chunk + b"\r\n")
                except (BrokenPipeError, ConnectionResetError):
                    pass
                assert read_response(client)[1] == 413
            # A client that hangs up mid-body gets 400 and frees its task.
            with connect(port) as client:
                client.sendall(b"POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n\r\nabc")
                client.shutdown(socket.SHUT_WR)
                assert read_response(client)[1] == 400
            # A refused request whose body is already on the wire still gets its answer:
            # the server drains the input instead of resetting the connection.
            for _ in range(5):
                response = exchange(
                    port,
                    b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 2000000\r\n\r\n" + b"x" * 40000)
                assert response[1] == 413, response[:3]
            # Past 128 connections the server closes new ones unread, and recovers once they leave.
            idle = [connect(port) for _ in range(150)]
            try:
                time.sleep(0.3)
                refused = 0
                for client in idle:
                    client.settimeout(0.05)
                    try:
                        if client.recv(1) == b"":
                            refused += 1
                    except (socket.timeout, ConnectionResetError):
                        pass
                assert 15 <= refused <= 25, refused
            finally:
                for client in idle:
                    client.close()
            time.sleep(0.2)
            assert_response(exchange(port, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"), 200, b"Hello from Kable!\n")
            # The route table: unknown paths, wrong methods, and HEAD through GET.
            assert_response(exchange(port, b"GET /nope HTTP/1.1\r\nHost: x\r\n\r\n"), 404, b"Not Found\n")
            allow = assert_response(exchange(port, b"GET /echo HTTP/1.1\r\nHost: x\r\n\r\n"), 405,
                                    b"Method Not Allowed\n")
            assert allow[b"allow"] == b"POST", allow
            allow = assert_response(exchange(port, b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n"),
                                    405, b"Method Not Allowed\n")
            assert allow[b"allow"] == b"GET, HEAD", allow
            assert_response(exchange(port, b"HEAD / HTTP/1.1\r\nHost: x\r\n\r\n"), 200, b"Hello from Kable!\n",
                            head=True)
            process.terminate()
            assert process.wait(timeout=5) == 0
        finally:
            if process.poll() is None:
                process.kill()
    print("Kable straight-line HTTP body checks passed")


def check_shared_state(lock, directory):
    """Exclusion under contention holds, and a nested update does not compile."""
    result = subprocess.run([lock], check=True, timeout=10, capture_output=True)
    lines = result.stdout.splitlines()
    assert lines[0] == b"count=50", result.stdout
    # The lock hands off in order: a latecomer is served after the round in
    # progress, not after the hog's thirty.
    assert lines[1].startswith(b"waited=") and lines[1].endswith(b" of 30"), result.stdout
    assert int(lines[1][len(b"waited="):-len(b" of 30")]) < 10, result.stdout
    package = directory / "nested-update"
    package.mkdir()
    (package / "kur.toml").write_text(f"""
[package]
name="nested_update"
source_root="."
kind="executable"
entry="main"

[dependencies.std]
path="{(ROOT / '../kursal/lib/std').resolve()}"

[dependencies.runtime]
path="{ROOT / 'lib/runtime'}"

[dependencies.uvio]
path="{ROOT / 'lib/uvio'}"

[dependencies.sync]
path="{ROOT / 'lib/sync'}"
""")
    (package / "lib.kur").write_text("""
use runtime::{with_runner, Runner!};
use sync::{Shared, State!};
use uvio::Uvio;

forall 'k.
fn nested(&mut runner: Runner!, shared: Shared[u32, 'k]) -> u32 {
    shared.with(&mut runner, |&mut outer| {
        outer = 10;
        shared.with(&mut runner, |&mut inner| { inner = 99; 0 })
    })
}

fn main() -> i32 {
    with_runner(Uvio::new(), |&mut runner| -> i32 {
        let exists 'k. (state, shared) = State!::open(1u32);
        nested(&mut runner, shared);
        let end = state.into_inner();
        0
    })
}
""")
    build_attempt = subprocess.run(
        [KURSAL, "build", str(package), "-o", str(directory / "nested-update-bin")],
        cwd=ROOT, capture_output=True, timeout=60,
    )
    assert build_attempt.returncode != 0, "a nested update on shared state compiled"
    assert b"runner is captured" in build_attempt.stderr + build_attempt.stdout, build_attempt.stderr
    print("Kable shared state checks passed")


def check_task_examples(cancel, stress):
    started = time.monotonic()
    result = subprocess.run([cancel], check=True, timeout=10, capture_output=True)
    # A 30 second sleep is cancelled, so the whole run is short.
    assert time.monotonic() - started < 5
    assert result.stdout == b"quick=0 slow=1\nnested=10 stubborn=2\npropagated=11\nspent=2 roomy=0\n", result.stdout
    # Every task stays alive on its own stack until the one below it ends.
    result = subprocess.run([stress, "20000"], check=True, timeout=60, capture_output=True)
    assert result.stdout == b"tasks=20001\n", result.stdout
    print("Kable task cancel and stress checks passed")


def run_checks(command, check_request_timeout):
    with subprocess.Popen([*command, "0"], stdout=subprocess.PIPE) as process:
        try:
            port = listening_port(process, b"Listening on http://127.0.0.1:")
            conflict = subprocess.run([*command, str(port)], capture_output=True, timeout=15)
            assert conflict.returncode == 1 and b"cannot listen" in conflict.stderr, conflict
            check_http(port)
            check_delayed_handler(port)
            if check_request_timeout:
                check_timeout(port)
            check_concurrency(port, process)
        finally:
            if process.poll() is None:
                process.kill()
    print("Kable loopback checks passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-timeout", action="store_true", help="also run the longer deadline checks")
    example_checks = parser.add_mutually_exclusive_group()
    example_checks.add_argument("--async-read", action="store_true", help="run file checks against the given command")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="use a prebuilt server with an optional runner")
    args = parser.parse_args()
    if args.async_read:
        if not args.command:
            parser.error("file checks require an example command")
        command = [str(Path(arg).resolve()) if Path(arg).is_file() else arg for arg in args.command]
        with tempfile.TemporaryDirectory() as directory:
            check_async_read(command, Path(directory))
    elif args.command:
        run_checks(args.command, args.check_timeout)
    else:
        with tempfile.TemporaryDirectory() as directory:
            check_http_parser(Path(directory))
            binary = build("kable", Path(directory) / "kable")
            thunk = build("tests/thunk", Path(directory) / "thunk")
            subprocess.run([thunk], check=True, timeout=5)
            check_thunk_message(build("examples/thunk-message", Path(directory) / "thunk-message"))
            check_timer_engines(Path(directory))
            async_read = build("examples/async-read", Path(directory) / "async-read")
            collect_file = build("examples/collect-file", Path(directory) / "collect-file")
            check_file_collection(collect_file, Path(directory))
            file_copy = build("examples/file-copy", Path(directory) / "file-copy")
            file_position = build("tests/file-position", Path(directory) / "file-position")
            subprocess.run([build("tests/http-path", Path(directory) / "http-path")], check=True, timeout=5)
            check_json_codec(build("tests/json", Path(directory) / "json-codec"))
            check_async_read([str(async_read)], Path(directory))
            check_file_copy([str(file_copy)], Path(directory))
            subprocess.run([file_position], cwd=directory, check=True, timeout=10)
            assert (Path(directory) / "mixed-writes").read_bytes() == b"aXcd"
            check_timed_file_read([str(file_position)], Path(directory))
            check_socket_session([build("examples/socket-session", Path(directory) / "socket-session")])
            httpd_hello = build("examples/httpd-hello", Path(directory) / "httpd-hello")
            check_hello_server(httpd_hello)
            check_buffered_write(httpd_hello, Path(directory))
            check_httpd_body(httpd_hello)
            check_todo_pipeline(build("examples/httpd-todos", Path(directory) / "httpd-todos"))
            check_shared_state(build("examples/task-lock", Path(directory) / "task-lock"), Path(directory))
            httpd_static = Path(directory) / "httpd-static-files"
            httpd_static.mkdir()
            check_static_files([str(build("examples/httpd-static", Path(directory) / "httpd-static"))],
                               httpd_static, args.check_timeout)
            check_task_examples(build("examples/task-cancel", Path(directory) / "task-cancel"),
                                build("examples/task-stress", Path(directory) / "task-stress"))
            check_server_config(binary)
            check_keep_alive(binary, httpd_hello)
            check_observability(binary)
            run_checks([str(binary)], args.check_timeout)


def build(package, binary):
    subprocess.run(
        [KURSAL, "build", package, "-o", str(binary)],
        cwd=ROOT,
        check=True,
    )
    return binary


def build_virtual(package, directory):
    name = Path(package).name
    virtual_package = directory / f"virtual-{name}-source"
    virtual_package.mkdir()
    (virtual_package / "lib.kur").write_bytes((ROOT / package / "lib.kur").read_bytes())
    (virtual_package / "kur.toml").write_text(f"""
[package]
name="virtual_task_test"
source_root="."
kind="executable"
entry="main"

[dependencies.std]
path="{(ROOT / '../kursal/lib/std').resolve()}"

[dependencies.async]
path="{ROOT / 'lib/virtual_clock'}"

[dependencies.uv]
path="{ROOT / 'lib/virtual_clock'}"

[dependencies.task]
path="{ROOT / 'lib/task'}"
""")
    return build(str(virtual_package), directory / f"virtual-{name}")


def check_termination_signal(binary):
    """The signal plan completes on SIGTERM, and a SIGINT is reported with its own number."""
    for number, code in ((signal.SIGTERM, 0), (signal.SIGINT, 1)):
        process = subprocess.Popen([str(binary)], cwd=ROOT)
        time.sleep(0.4)
        process.send_signal(number)
        assert process.wait(timeout=5) == code, (number, process.returncode)


RUNTIME_REJECTED = {
    # name: (body of a closure over `rt` and `scope`, message the compiler must give)
    "forged-job": (
        "let job = &mut scope.spawn_plan(&mut rt, sleep(1u64)); let { marker, op, task, out } = job;",
        "is not exposed here",
    ),
    "kernel-set-current": (
        "&mut rt.set_current(Option::Some.(0usize));",
        "calling an unsafe function needs unsafe",
    ),
    "kernel-add-task": (
        "let n = &mut rt.task_count(); &mut rt.finish_task(n);",
        "calling an unsafe function needs unsafe",
    ),
    "forged-flight": (
        "let f = Flight!.{ raw: 1usize };",
        "is not exposed here",
    ),
}


def check_runtime_boundary_rejected(directory):
    """Safe code outside the runtime must not reach its kernel or forge its capabilities."""
    for name, (body, message) in RUNTIME_REJECTED.items():
        package = directory / f"runtime-reject-{name}"
        package.mkdir()
        (package / "kur.toml").write_text(f"""
[package]
name="runtime_reject"
source_root="."
kind="executable"
entry="main"

[dependencies.std]
path="{(ROOT / '../kursal/lib/std').resolve()}"

[dependencies.runtime]
path="{ROOT / 'lib/runtime'}"

[dependencies.simtime]
path="{ROOT / 'lib/simtime'}"
""")
        (package / "lib.kur").write_text(f"""
use std::option::Option;
use runtime::{{with_runner, open_scope, sleep, Flight!}};
use simtime::Virtual!;

fn main() -> i32 {{
    with_runner(Virtual!::new(), |&mut rt| -> i32 {{
        let exists 's. scope = open_scope();
        let mut scope = scope;
        {body}
        scope.close();
        0
    }})
}}
""")
        result = subprocess.run(
            [KURSAL, "build", str(package), "-o", str(directory / f"reject-{name}")],
            cwd=ROOT, capture_output=True, text=True,
        )
        assert result.returncode != 0 and message in result.stderr, (name, result)


def check_virtual_file_rejected(directory):
    package = directory / "virtual-file-source"
    package.mkdir()
    (package / "kur.toml").write_text(f"""
[package]
name="virtual_file_test"
source_root="."
kind="executable"
entry="main"

[dependencies.std]
path="{(ROOT / '../kursal/lib/std').resolve()}"

[dependencies.async]
path="{ROOT / 'lib/async'}"

[dependencies.task]
path="{ROOT / 'lib/task'}"

[dependencies.virtual_clock]
path="{ROOT / 'lib/virtual_clock'}"
""")
    (package / "lib.kur").write_text("""
use async::read_file;
use task::PlanOutput;

fn main() {
    let file = read_file(&(), "README.md", 65_536usize).map(|outcome| outcome);
    let result = virtual_clock::run(file);
}
""")
    result = subprocess.run(
        [KURSAL, "build", str(package), "-o", str(directory / "virtual-file")],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0, result
    assert "no instance of" in result.stderr and "Plan[FilePathPlan![Buffer!], Virtual!, Completion[Buffer!]]" in result.stderr, result


def check_http_parser(directory):
    binary = directory / "http-parser"
    subprocess.run([
        "cc", str(ROOT / "tests/http_parser.c"),
        str(ROOT / "lib/httpd/native/request.c"), "-lllhttp", "-o", str(binary),
    ], check=True)
    subprocess.run([str(binary)], check=True, timeout=5)
    print("Kable HTTP parser memory checks passed")


def check_timer_engines(directory):
    def check(binary):
        result = subprocess.run([str(binary)], capture_output=True, timeout=5)
        assert result.returncode == 0, (binary, result.returncode, result.stdout, result.stderr)

    check(build("tests/task-scope", directory / "task-scope"))
    check(build("tests/task-collection", directory / "task-collection"))
    check(build_virtual("tests/task-collection", directory))
    check(build("tests/virtual-clock", directory / "virtual-clock"))
    check(build("tests/slot", directory / "slot"))
    check(build("tests/runtime", directory / "runtime"))
    plan_only = build("tests/runtime-plan", directory / "runtime-plan")
    check(plan_only)
    symbols = subprocess.run(["nm", str(plan_only)], capture_output=True, text=True).stdout
    assert "kable_ctx" not in symbols, "a stackless-only program linked the fiber shim"
    check(build("tests/runtime-control", directory / "runtime-control"))
    check(build("tests/sync", directory / "sync"))
    check(build("tests/uvio", directory / "uvio"))
    check(build("tests/tcp", directory / "tcp"))
    (ROOT / "fsio-write.tmp").unlink(missing_ok=True)
    check(build("tests/fsio", directory / "fsio"))
    (ROOT / "fsio-write.tmp").unlink(missing_ok=True)
    check_termination_signal(build("tests/signal", directory / "signal"))
    check_runtime_boundary_rejected(directory)
    check_virtual_file_rejected(directory)
    print("Kable task driver contract checks passed")

    for name in ("timer-race",):
        package = f"examples/{name}"
        check(build(package, directory / name))
        check(build_virtual(package, directory))
    print("Kable timer examples passed on both drivers")

    # Pending the new `sim` backend: the old conformance scenarios ran httpd on the old stack's
    # simulator. Re-add them against `runtime` + `sim` when that backend exists.
    # result = subprocess.run(
    #     [str(build("tests/runtime-conformance", directory / "runtime-conformance"))],
    #     capture_output=True, timeout=30, cwd=directory,
    # )
    # assert result.returncode == 0, (result.returncode, result.stdout, result.stderr)
    # assert b"files uv=true sim=true" in result.stdout, result.stdout
    # assert b"confined=true" in result.stdout, result.stdout
    # assert b"left=7" in result.stdout, result.stdout
    # assert b"accept cancel uv=true sim=true" in result.stdout, result.stdout
    # assert b"sim failed=0 elapsed=30000" in result.stdout, result.stdout
    # assert b"sim http ok=true waited=2500" in result.stdout, result.stdout
    # assert b"sim static ok=true" in result.stdout, result.stdout
    # assert b"connect uv=true sim=true" in result.stdout, result.stdout
    # assert b"uv threaded ok=true" in result.stdout and b"sim hosted ok=true" in result.stdout, result.stdout
    # assert b"sim threaded=true edges=true" in result.stdout, result.stdout
    # print("Kable runtime conformance checks passed on libuv and the simulator")


if __name__ == "__main__":
    main()

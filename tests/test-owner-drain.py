"""Run against the Windows MSVC build of owner-drain-fixture.cpp; no model is loaded."""
from concurrent.futures import ThreadPoolExecutor
import http.client
import os
import secrets
import subprocess
import sys
import time


def request(port, path):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=6)
    try:
        conn.request("GET", path)
        res = conn.getresponse()
        return res.status, res.read()
    finally:
        conn.close()


def run(binary, mode):
    generation = secrets.token_hex(16)
    child = subprocess.Popen([binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             env={**os.environ, "CRISPASR_CONTROL_GENERATION": generation})
    try:
        port = int(child.stdout.readline())
        assert request(port, "/health") == (200, b"ok")
        if mode == "valid":
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            connection.request("GET", "/stream")
            response = connection.getresponse()
            assert response.read(16) == b"0123456789abcdef"
            response.close()
            connection.close()
            deadline = time.monotonic() + 5
            while request(port, "/stream-status") != (200, b"joined"):
                if time.monotonic() >= deadline:
                    raise AssertionError("disconnected stream left a producer running")
                time.sleep(.025)
            with ThreadPoolExecutor(1) as pool:
                accepted = pool.submit(request, port, "/accepted")
                assert child.stdout.readline().strip() == b"accepted"
                frame = f"DRAIN/1 {child.pid} {generation}\n".encode()
                child.stdin.write(frame[:4])
                child.stdin.flush()
                assert request(port, "/health") == (200, b"ok")
                child.stdin.write(frame[4:])
                child.stdin.flush()
                assert accepted.result(timeout=6) == (200, b"finished")
            assert child.wait(timeout=6) == 0
            try:
                request(port, "/health")
            except OSError:
                pass
            else:
                raise AssertionError("listener still accepts after exit")
        else:
            if mode != "eof":
                pid = child.pid + (mode == "wrong-pid")
                nonce = secrets.token_hex(16) if mode == "wrong-generation" else generation
                child.stdin.write(f"DRAIN/1 {pid} {nonce}\n".encode())
                child.stdin.flush()
            child.stdin.close()
            time.sleep(.15)
            assert request(port, "/health") == (200, b"ok")
            assert child.wait(timeout=35) == 4  # independent fixture deadline
    finally:
        child.stdin.close()
        child.stdout.close()


if __name__ == "__main__":
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda mode: run(sys.argv[1], mode), ("valid", "wrong-pid", "wrong-generation", "eof")))
    run(sys.argv[1], "valid")
    print("PASS: clean drain and restart, pending request, producer join, stale PID, stale generation and EOF")

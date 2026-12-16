#!/usr/bin/env python3
"""Zero-dependency local Quickstart demo for AegisPlane-Fork router.

Starts two local mock vLLM SSE backends + the real compiled `bin/aegis -mode=router`,
launches a Best-of-4 shared-prefix streaming fanout, promotes branch 0 mid-stream via
POST /sicp/sandbox-state, and verifies that the 3 losing SSE streams abort immediately
while the winner finishes uninterrupted.
"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parent.parent
BIN = ROOT / "bin" / "aegis"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def start_mock_vllm(port: int, backend_name: str):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            return

        def do_GET(self):
            if self.path == "/health":
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")
                return
            if self.path == "/metrics":
                body = (
                    f"# mock {backend_name}\n"
                    "vllm:num_gpu_blocks 8192\n"
                    "vllm:num_free_gpu_blocks 7680\n"
                    "vllm:num_requests_running 1\n"
                    "vllm:num_requests_waiting 0\n"
                ).encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_error(404)

        def do_POST(self):
            if self.path != "/v1/completions":
                self.send_error(404)
                return
            length = int(self.headers.get("Content-Length", "0"))
            req = json.loads(self.rfile.read(length) or b"{}")
            max_tokens = int(req.get("max_tokens", 32))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                for i in range(max_tokens):
                    chunk = {
                        "id": f"{backend_name}-{i}",
                        "choices": [{"index": 0, "text": f"t{i} "}],
                    }
                    self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
                    self.wfile.flush()
                    time.sleep(0.015)
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                return

    srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv


def wait_ready(url: str, timeout_sec: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=0.5) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for {url}")


def main() -> int:
    if not BIN.exists():
        print("[quickstart] building bin/aegis ...")
        subprocess.run(["go", "build", "-o", str(BIN), "./cmd/aegis"], cwd=ROOT, check=True)

    p0, p1, pr = free_port(), free_port(), free_port()
    s0 = start_mock_vllm(p0, "vllm-0")
    s1 = start_mock_vllm(p1, "vllm-1")

    proc = subprocess.Popen(
        [
            str(BIN),
            "-mode=router",
            f"-listen=127.0.0.1:{pr}",
            f"-vllm0=http://127.0.0.1:{p0}",
            f"-vllm1=http://127.0.0.1:{p1}",
            "-tenant-secret=demo=demo-secret",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        base = f"http://127.0.0.1:{pr}"
        wait_ready(f"{base}/readyz")
        print(f"[quickstart] real aegis router ready at {base} (v0=:{p0}, v1=:{p1})")

        lineage = str(uuid.uuid4())
        group = str(uuid.uuid4())
        actors = [str(uuid.uuid4()) for _ in range(4)]
        shared_prefix = list(range(100, 1124))  # 1,024 shared prefix tokens
        max_tokens = 40
        results = {}
        started_lock = threading.Lock()
        streamed_enough = threading.Event()
        counts = [0, 0, 0, 0]

        def run_branch(idx: int):
            payload = json.dumps(
                {
                    "tenant_id": "demo",
                    "actor_uid": actors[idx],
                    "lineage_root_id": lineage,
                    "fork_group_id": group,
                    "epoch": 1,
                    "branch_count": 4,
                    "priority": 1.0,
                    "model": "demo-coder",
                    "prompt": shared_prefix + [9000 + idx],
                    "max_tokens": max_tokens,
                    "temperature": 0.2,
                }
            ).encode()
            req = urllib.request.Request(
                f"{base}/v1/completions",
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            tokens = 0
            done = False
            aborted = False
            end_ts = None
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    for raw in resp:
                        line = raw.decode("utf-8", errors="replace").strip()
                        if not line.startswith("data:"):
                            continue
                        data = line[5:].strip()
                        if data == "[DONE]":
                            done = True
                            break
                        tokens += 1
                        with started_lock:
                            counts[idx] = tokens
                            if all(c >= 5 for c in counts):
                                streamed_enough.set()
            except Exception:
                aborted = True
            end_ts = time.monotonic()
            results[idx] = {
                "tokens": tokens,
                "done": done,
                "aborted": aborted or not done,
                "end_ts": end_ts,
            }

        threads = [threading.Thread(target=run_branch, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()

        if not streamed_enough.wait(timeout=5.0):
            raise RuntimeError("branches did not start streaming in time")

        promote_ts = time.monotonic()
        promo_req = urllib.request.Request(
            f"{base}/sicp/sandbox-state",
            data=json.dumps({"fork_group_id": group, "winner_branch_id": actors[0]}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(promo_req, timeout=5) as resp:
            assert resp.status == 200, f"promote returned {resp.status}"

        for t in threads:
            t.join(timeout=10)

        winner = results[0]
        losers = [results[i] for i in (1, 2, 3)]
        max_cancel_ms = max((r["end_ts"] - promote_ts) * 1000.0 for r in losers)
        saved_tokens = sum(max_tokens - r["tokens"] for r in losers)

        with urllib.request.urlopen(f"{base}/sicp/queue-telemetry", timeout=5) as resp:
            telemetry = json.loads(resp.read().decode())

        print(f"[quickstart] winner branch 0: {winner['tokens']}/{max_tokens} tokens, done={winner['done']}")
        for idx, r in zip((1, 2, 3), losers):
            cancel_ms = (r["end_ts"] - promote_ts) * 1000.0
            print(
                f"[quickstart] loser  branch {idx}: {r['tokens']}/{max_tokens} tokens, "
                f"aborted={r['aborted']}, cancel_latency={cancel_ms:.2f} ms"
            )
        print(
            f"[quickstart] summary: 3/3 losers aborted in <= {max_cancel_ms:.2f} ms, "
            f"saved {saved_tokens} decode tokens; telemetry={telemetry}"
        )

        assert winner["done"] and winner["tokens"] == max_tokens
        assert all(r["aborted"] and r["tokens"] < max_tokens for r in losers)
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
        s0.shutdown()
        s1.shutdown()


if __name__ == "__main__":
    sys.exit(main())

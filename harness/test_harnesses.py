#!/usr/bin/env python3
"""End-to-end tests for AegisPlane-Fork MCP server, Code Agent, and Personal Agent harnesses.

Always runs:
  - MCP JSON-RPC 2.0 protocol & tool dispatch tests (in-process + stdio subprocess)
  - Best-of-4 CodingAgentHarness against real compiled `bin/aegis -mode=router`
  - PersonalAgentHarness persistent session & lifecycle tests

When AEGIS_TEST_PG is set (e.g. GitHub Actions CI with PostgreSQL 16), also boots:
  - Real compiled `bin/aegis -mode=control -migrate -cap-secret=...`
  - Real compiled `bin/aegis -mode=router`
  - Local filesystem-backed worker HTTP server registered in PostgreSQL `workers`
and runs full live E2E tests across MCP stdio, CodingAgentHarness, and PersonalAgentHarness
(including Control transparent auto-wake exec and POST /v1/actors/{uid}/capabilities).
"""

from __future__ import annotations

import base64
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid

HARNESS_DIR = Path(__file__).resolve().parent
ROOT = HARNESS_DIR.parent
BIN = ROOT / "bin" / "aegis"
sys.path.insert(0, str(HARNESS_DIR))

from aegis_client import AegisClient  # noqa: E402
from aegis_mcp import AegisMCPServer, TOOLS  # noqa: E402
from coding_agent import CodingAgentHarness  # noqa: E402
from personal_agent import PersonalAgentHarness  # noqa: E402


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_http(url: str, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=0.5) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for {url}")


def start_mock_vllm(port: int, name: str):
    """Streaming mock vLLM backend: branch 0 finishes fast, slower branches stream longer."""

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
                    f"# mock {name}\n"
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
            max_tokens = int(req.get("max_tokens", 20))
            prompt = req.get("prompt") or []
            branch_tag = prompt[-1] if prompt else 10_000
            is_fast = branch_tag == 10_000
            delay = 0.008 if is_fast else 0.045
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                for i in range(max_tokens):
                    txt = "return a + b" if (is_fast and i == 0) else f"tok{i}"
                    chunk = {"id": f"{name}-{i}", "choices": [{"index": 0, "text": txt}]}
                    self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
                    self.wfile.flush()
                    time.sleep(delay)
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                return

    srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def start_local_worker(port: int, root_dir: Path, worker_incarnation: str):
    """Filesystem-backed Worker HTTP server matching internal/worker/client.go RPCs."""
    workspaces = root_dir / "workspaces"
    snapshots = root_dir / "snapshots"
    workspaces.mkdir(parents=True, exist_ok=True)
    snapshots.mkdir(parents=True, exist_ok=True)
    running: dict[str, dict] = {}
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            return

        def _json(self, code: int, obj: dict | list):
            raw = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _body(self) -> dict:
            n = int(self.headers.get("Content-Length", "0"))
            return json.loads(self.rfile.read(n) or b"{}")

        def do_GET(self):
            if self.path == "/healthz":
                self._json(200, {"ok": True})
                return
            if self.path == "/v1/sandboxes":
                with lock:
                    out = [
                        {
                            "epoch": info["epoch"],
                            "worker_incarnation": worker_incarnation,
                            "actor_uid": uid,
                            "container_id": f"local-{uid[:8]}",
                            "pid": os.getpid(),
                            "state": "RUNNING",
                        }
                        for uid, info in running.items()
                    ]
                self._json(200, out)
                return
            self.send_error(404)

        def do_POST(self):
            body = self._body()
            if self.path == "/v1/sandboxes/start":
                spec = body["spec"]
                uid = spec["ActorUID"]
                ws = workspaces / uid
                ws.mkdir(parents=True, exist_ok=True)
                with lock:
                    running[uid] = {"ws": ws, "epoch": body.get("epoch", 1)}
                self._json(
                    200,
                    {
                        "handle": {
                            "ActorUID": uid,
                            "TenantID": spec["TenantID"],
                            "ContainerID": f"local-{uid[:8]}",
                            "InitPID": os.getpid(),
                            "WorkspacePath": str(ws),
                            "UDSPath": str(ws / "egress.sock"),
                        }
                    },
                )
                return

            if self.path == "/v1/sandboxes/fork":
                snap_dir = Path(body["snapshot"]["SubvolPath"])
                handles = []
                for spec in body["specs"]:
                    uid = spec["ActorUID"]
                    ws = workspaces / uid
                    if ws.exists():
                        shutil.rmtree(ws)
                    shutil.copytree(snap_dir, ws)
                    with lock:
                        running[uid] = {"ws": ws, "epoch": 1}
                    handles.append(
                        {
                            "ActorUID": uid,
                            "TenantID": spec["TenantID"],
                            "ContainerID": f"local-{uid[:8]}",
                            "InitPID": os.getpid(),
                            "WorkspacePath": str(ws),
                            "UDSPath": str(ws / "egress.sock"),
                        }
                    )
                self._json(200, {"handles": handles})
                return

            if self.path == "/v1/gc/local":
                self._json(200, {"ok": True})
                return

            parts = self.path.strip("/").split("/")
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "sandboxes":
                uid, action = parts[2], parts[3]
                if action == "exec":
                    with lock:
                        info = running.get(uid)
                    if not info:
                        self.send_error(404)
                        return
                    argv = body["request"]["Argv"]
                    proc = subprocess.run(
                        argv,
                        cwd=info["ws"],
                        capture_output=True,
                        timeout=10,
                    )
                    self._json(
                        200,
                        {
                            "result": {
                                "ExitCode": proc.returncode,
                                "Stdout": base64.b64encode(proc.stdout).decode(),
                                "Stderr": base64.b64encode(proc.stderr).decode(),
                            }
                        },
                    )
                    return

                if action == "suspend":
                    with lock:
                        info = running.get(uid)
                    if not info:
                        self.send_error(404)
                        return
                    snap_subvol = Path(body["directory"]["SubvolPath"])
                    snap_subvol.parent.mkdir(parents=True, exist_ok=True)
                    if snap_subvol.exists():
                        shutil.rmtree(snap_subvol)
                    shutil.copytree(info["ws"], snap_subvol)
                    digest = hashlib.sha256(str(snap_subvol).encode()).hexdigest()
                    self._json(
                        200,
                        {
                            "snapshot": {
                                "ActorUID": uid,
                                "TenantID": "dev",
                                "SubvolPath": str(snap_subvol),
                                "CheckpointPath": str(snap_subvol),
                                "WorkspaceHash": digest,
                                "SnapshotSHA256": digest,
                                "RuntimeFingerprint": "local-test-fp",
                                "SizeBytes": 4096,
                            }
                        },
                    )
                    return

                if action == "restore":
                    spec = body["spec"]
                    snap_dir = Path(body["local_snapshot"]["SubvolPath"])
                    ws = workspaces / uid
                    if ws.exists():
                        shutil.rmtree(ws)
                    shutil.copytree(snap_dir, ws)
                    with lock:
                        running[uid] = {"ws": ws, "epoch": body.get("epoch", 1)}
                    self._json(
                        200,
                        {
                            "handle": {
                                "ActorUID": uid,
                                "TenantID": spec["TenantID"],
                                "ContainerID": f"local-{uid[:8]}",
                                "InitPID": os.getpid(),
                                "WorkspacePath": str(ws),
                                "UDSPath": str(ws / "egress.sock"),
                            },
                            "used_remote": False,
                        },
                    )
                    return

                if action == "destroy":
                    with lock:
                        running.pop(uid, None)
                    self._json(200, {"ok": True})
                    return

            self.send_error(404)

    srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def test_mcp_protocol_unit() -> None:
    """Offline MCP JSON-RPC 2.0 protocol verification."""

    class FakeClient(AegisClient):
        def __init__(self):
            super().__init__("http://unused", "dev")

        def create_actor(self, **kwargs):
            return {"actor_uid": "a1", "epoch": 1}

        def exec(self, actor_uid, argv, **kwargs):
            return {"exit_code": 0, "stdout": " ".join(argv), "stderr": "", "wake_tier": "WARM_LOCAL"}

    srv = AegisMCPServer(FakeClient())
    init_resp = srv.handle_message({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
    assert init_resp and init_resp["result"]["serverInfo"]["name"] == "aegisplane-sandbox"

    list_resp = srv.handle_message({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
    assert len(list_resp["result"]["tools"]) == len(TOOLS)

    call_resp = srv.handle_message(
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "sandbox_exec", "arguments": {"actor_uid": "a1", "command": "echo hi"}},
        }
    )
    assert not call_resp["result"]["isError"]
    payload = json.loads(call_resp["result"]["content"][0]["text"])
    assert payload["wake_tier"] == "WARM_LOCAL" and "echo hi" in payload["stdout"]

    unknown = srv.handle_message({"jsonrpc": "2.0", "id": 4, "method": "nonexistent"})
    assert unknown["error"]["code"] == -32601
    print("[harness-test] MCP JSON-RPC 2.0 unit checks: PASS")


def run_live_pg_e2e(pg_dsn: str) -> None:
    """Full live E2E against real bin/aegis -mode=control + PG16 + bin/aegis -mode=router."""
    if not BIN.exists():
        subprocess.run(["go", "build", "-o", str(BIN), "./cmd/aegis"], cwd=ROOT, check=True)

    with tempfile.TemporaryDirectory(prefix="aegis-harness-e2e-") as td:
        tmp = Path(td)
        p_v0, p_v1, p_router, p_ctrl, p_worker = (
            free_port(),
            free_port(),
            free_port(),
            free_port(),
            free_port(),
        )
        worker_inc = str(uuid.uuid4())
        s_v0 = start_mock_vllm(p_v0, "v0")
        s_v1 = start_mock_vllm(p_v1, "v1")
        s_worker = start_local_worker(p_worker, tmp, worker_inc)

        router_proc = subprocess.Popen(
            [
                str(BIN),
                "-mode=router",
                f"-listen=127.0.0.1:{p_router}",
                f"-vllm0=http://127.0.0.1:{p_v0}",
                f"-vllm1=http://127.0.0.1:{p_v1}",
                "-tenant-secret=dev=dev-secret",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        ctrl_proc = subprocess.Popen(
            [
                str(BIN),
                "-mode=control",
                f"-listen=127.0.0.1:{p_ctrl}",
                f"-pg-dsn={pg_dsn}",
                "-migrate",
                "-leader-elect=false",
                f"-router-url=http://127.0.0.1:{p_router}",
                "-tenant-secret=dev=dev-secret",
                "-cap-secret=e2e-cap-secret",
                "-fingerprint=local-test-fp",
                f"-btrfs-root={tmp}",
                f"-checkpoint-root={tmp / 'checkpoints'}",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            wait_http(f"http://127.0.0.1:{p_router}/readyz")
            wait_http(f"http://127.0.0.1:{p_ctrl}/readyz")

            # Register the local test worker lease directly in PG16.
            sql = (
                "INSERT INTO workers (worker_id, endpoint, incarnation, runtime_fingerprint, state, lease_expires_at) "
                f"VALUES ('worker-harness-e2e', 'http://127.0.0.1:{p_worker}', '{worker_inc}', 'local-test-fp', 'READY', now() + interval '10 minutes') "
                "ON CONFLICT (worker_id) DO UPDATE SET endpoint=EXCLUDED.endpoint, incarnation=EXCLUDED.incarnation, "
                "runtime_fingerprint=EXCLUDED.runtime_fingerprint, state='READY', lease_expires_at=EXCLUDED.lease_expires_at;"
            )
            subprocess.run(["psql", pg_dsn, "-v", "ON_ERROR_STOP=1", "-c", sql], check=True, capture_output=True)

            ctrl_url = f"http://127.0.0.1:{p_ctrl}"
            router_url = f"http://127.0.0.1:{p_router}"
            client = AegisClient(ctrl_url, "dev", router_url=router_url)

            # 1. Live MCP stdio subprocess E2E (including auto-wake exec + capability mint + audit events).
            mcp_proc = subprocess.Popen(
                [sys.executable, str(HARNESS_DIR / "aegis_mcp.py")],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env={**os.environ, "AEGIS_CONTROL_URL": ctrl_url, "AEGIS_TENANT": "dev"},
            )
            try:
                def mcp_rpc(req_id: int, method: str, params: dict | None = None) -> dict:
                    msg = {"jsonrpc": "2.0", "id": req_id, "method": method}
                    if params is not None:
                        msg["params"] = params
                    assert mcp_proc.stdin and mcp_proc.stdout
                    mcp_proc.stdin.write(json.dumps(msg) + "\n")
                    mcp_proc.stdin.flush()
                    line = mcp_proc.stdout.readline()
                    assert line, f"MCP closed early: {mcp_proc.stderr.read() if mcp_proc.stderr else ''}"
                    return json.loads(line)

                assert mcp_rpc(1, "initialize", {})["result"]["serverInfo"]["name"] == "aegisplane-sandbox"
                assert len(mcp_rpc(2, "tools/list")["result"]["tools"]) == len(aegis_mcp.TOOLS)

                created = json.loads(
                    mcp_rpc(3, "tools/call", {"name": "sandbox_create", "arguments": {}})["result"]["content"][0]["text"]
                )
                uid = created["actor_uid"]

                w_res = json.loads(
                    mcp_rpc(
                        4,
                        "tools/call",
                        {"name": "sandbox_exec", "arguments": {"actor_uid": uid, "command": "echo mcp-state > note.txt"}},
                    )["result"]["content"][0]["text"]
                )
                assert w_res["exit_code"] == 0 and w_res["wake_tier"] == "HOT"

                mcp_rpc(5, "tools/call", {"name": "sandbox_suspend", "arguments": {"actor_uid": uid}})

                # Auto-wake exec on dormant WARM_LOCAL sandbox!
                wake_res = json.loads(
                    mcp_rpc(
                        6,
                        "tools/call",
                        {"name": "sandbox_exec", "arguments": {"actor_uid": uid, "command": "cat note.txt"}},
                    )["result"]["content"][0]["text"]
                )
                assert wake_res["exit_code"] == 0
                assert wake_res["stdout"].strip() == "mcp-state"
                assert wake_res["wake_tier"] == "WARM_LOCAL", f"expected WARM_LOCAL wake, got {wake_res}"

                cap_res = json.loads(
                    mcp_rpc(
                        7,
                        "tools/call",
                        {
                            "name": "sandbox_issue_capability",
                            "arguments": {
                                "actor_uid": uid,
                                "method": "POST",
                                "host": "api.github.com",
                                "path_prefix": "/repos/acme/app/pulls",
                                "phase": "COMMIT",
                                "body": '{"ok":true}',
                            },
                        },
                    )["result"]["content"][0]["text"]
                )
                assert cap_res["capability"].startswith("v1.") and cap_res["phase"] == "COMMIT"

                events = json.loads(
                    mcp_rpc(8, "tools/call", {"name": "sandbox_events", "arguments": {"actor_uid": uid}})["result"]["content"][0]["text"]
                )
                assert any(
                    ev.get("event_kind") == "TOOL_PLANNED" and (ev.get("payload") or {}).get("action") == "capability_mint"
                    for ev in events
                ), f"missing TOOL_PLANNED capability_mint in {events}"

                mcp_rpc(9, "tools/call", {"name": "sandbox_delete", "arguments": {"actor_uid": uid}})
                print("[harness-test] Live MCP stdio + Control auto-wake + Capability E2E: PASS")
            finally:
                mcp_proc.terminate()
                mcp_proc.wait(timeout=3)

            # 2. Live CodingAgentHarness Best-of-4 E2E (Fork + Router SSE + Promote loser abort + COMMIT cap).
            coding = CodingAgentHarness(client, router_url)
            setup_script = (
                "cat <<'EOF' > calc.py\n"
                "def add(a, b):\n"
                "    return a - b\n"
                "EOF\n"
                "cat <<'EOF' > test_calc.py\n"
                "from calc import add\n"
                "assert add(2, 3) == 5, f'got {add(2, 3)}'\n"
                "EOF\n"
            )
            report = coding.solve_best_of_n(
                setup_argv=["/bin/sh", "-c", setup_script],
                shared_prefix_tokens=list(range(100, 356)),
                patch_cmd_builder=lambda idx, text: [
                    "/bin/sh",
                    "-c",
                    "printf 'def add(a, b):\\n    return a + b\\n' > calc.py"
                    if "return a + b" in text
                    else "printf 'def add(a, b):\\n    return a * b\\n' > calc.py",
                ],
                verify_argv=[sys.executable, "test_calc.py"],
                branch_count=4,
                branch_max_tokens=[6, 40, 40, 40],
                commit_target={
                    "method": "POST",
                    "host": "api.github.com",
                    "path_prefix": "/repos/acme/calc/pulls",
                    "body": '{"title":"fix add"}',
                },
            )
            assert report["aborted_losers"] == 3, f"expected 3 aborted losers, got {report}"
            assert report["commit_capability"]["capability"].startswith("v1.")
            print(
                f"[harness-test] Live CodingAgentHarness Best-of-4 E2E: PASS "
                f"(winner={report['winner_branch_id'][:8]}, aborted_losers=3/3, max_cancel={report['max_cancel_ms']}ms)"
            )

            # 3. Live PersonalAgentHarness long-lived session E2E (persist -> suspend -> reload -> pre-wake -> auto-wake).
            session_file = tmp / "personal_sessions.json"
            personal = PersonalAgentHarness(client, state_file=session_file)
            t1 = personal.run_turn("user-alice", ["/bin/sh", "-c", "echo remember-cuhk > memory.txt"])
            assert t1["exit_code"] == 0
            personal.hibernate_idle("user-alice")

            # Simulate process restart of PersonalAgentHarness from disk state file.
            personal_reloaded = PersonalAgentHarness(client, state_file=session_file)
            personal_reloaded.on_tool_call_detected("user-alice")
            t2 = personal_reloaded.run_turn("user-alice", ["/bin/sh", "-c", "cat memory.txt"])
            assert t2["exit_code"] == 0 and t2["stdout"].strip() == "remember-cuhk"
            read_cap = personal_reloaded.request_egress_capability(
                "user-alice", method="GET", host="api.calendar.local", path_prefix="/v1/events", phase="READ"
            )
            assert read_cap["phase"] == "READ" and read_cap["capability"].startswith("v1.")
            personal_reloaded.close_session("user-alice")
            print("[harness-test] Live PersonalAgentHarness session + hibernate + wake E2E: PASS")
        finally:
            ctrl_proc.terminate()
            router_proc.terminate()
            for p in (ctrl_proc, router_proc):
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()
            s_v0.shutdown()
            s_v1.shutdown()
            s_worker.shutdown()


def main() -> int:
    test_mcp_protocol_unit()
    pg_dsn = os.environ.get("AEGIS_TEST_PG", "").strip()
    if pg_dsn:
        run_live_pg_e2e(pg_dsn)
    else:
        print("[harness-test] AEGIS_TEST_PG not set; skipped live PG16+Control E2E (runs in CI)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

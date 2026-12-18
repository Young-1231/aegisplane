#!/usr/bin/env python3
"""Real-deployment acceptance checks for the personal AegisPlane profile."""

from __future__ import annotations

import argparse
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any

from aegis_client import AegisClient
from run_personal_soak import capture, source_provenance, deployment_provenance


ROOT = Path(__file__).resolve().parents[1]
ACTOR_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


class Evidence:
    def __init__(self, directory: Path, binary: str | None = None):
        self.provenance = source_provenance(binary)
        self.deployment: dict[str, Any] = {}
        self.sessions: set[str] = set()
        self.directory = directory.resolve()
        self.directory.mkdir(parents=True, exist_ok=True)
        require(not any(self.directory.iterdir()), "evidence directory must be empty to preserve earlier runs")
        self.events = (self.directory / "events.jsonl").open("w", encoding="utf-8")
        self.sequence = 0
        self.lock = threading.Lock()

    def event(self, value: dict[str, Any]) -> None:
        value["utc"] = datetime.now(timezone.utc).isoformat()
        with self.lock:
            self.events.write(json.dumps(value, sort_keys=True) + "\n")
            self.events.flush()

    def command(self, argv: list[str], *, timeout: float = 180, cwd: Path = ROOT) -> subprocess.CompletedProcess[str]:
        with self.lock:
            self.sequence += 1
            stem = f"command-{self.sequence:03d}"
        self.event({"type": "command", "argv": argv, "cwd": str(cwd), "timeout_seconds": timeout})
        started = time.monotonic()
        captured = capture(argv, cwd=cwd, timeout=timeout)
        result = subprocess.CompletedProcess(argv, captured["returncode"] if captured["returncode"] is not None else 124, captured["stdout"], captured["stderr"])
        if "error" in captured:
            self.event({"type": "command_error", "argv": argv, "error": captured["error"]})
        stdout = self.directory / f"{stem}.stdout.txt"
        stderr = self.directory / f"{stem}.stderr.txt"
        stdout.write_text(result.stdout, encoding="utf-8")
        stderr.write_text(result.stderr, encoding="utf-8")
        self.event({
            "type": "command_result",
            "argv": argv,
            "returncode": result.returncode,
            "stdout": stdout.name,
            "stderr": stderr.name,
            "duration_seconds": round(time.monotonic() - started, 3),
        })
        return result

    def finish(self, status: int, error: str = "") -> None:
        self.events.close()
        metadata = {
            "status": status,
            "error": error,
            **self.provenance,
            "deployment": self.deployment,
            "python": sys.version,
            "model": os.environ.get("AEGIS_MODEL", "Qwen/Qwen3.5-9B"),
            "model_revision": os.environ.get("AEGIS_MODEL_REVISION", "not-recorded"),
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        (self.directory / "run.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
        lines = []
        for path in sorted(self.directory.rglob("*")):
            if path.is_file() and path.name != "SHA256SUMS.txt":
                digest = hashlib.sha256(path.read_bytes()).hexdigest()
                lines.append(f"{digest}  {path.relative_to(self.directory)}")
        (self.directory / "SHA256SUMS.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def env_client() -> AegisClient:
    control = os.environ.get("AEGIS_CONTROL_URL", "").rstrip("/")
    tenant = os.environ.get("AEGIS_TENANT", "")
    router = os.environ.get("AEGIS_ROUTER_URL", "").rstrip("/")
    require(bool(control and tenant), "AEGIS_CONTROL_URL and AEGIS_TENANT are required")
    return AegisClient(control, tenant, router_url=router, timeout=30)


def aegis_bin(args: argparse.Namespace) -> str:
    return args.aegis or os.environ.get("AEGIS_BIN") or shutil.which("aegis") or "aegis"


def cli(evidence: Evidence, binary: str, *args: str, timeout: float = 180) -> subprocess.CompletedProcess[str]:
    result = evidence.command([binary, *args], timeout=timeout)
    # The CLI preserves failed agent sessions. Track reported IDs for final cleanup.
    for actor in re.findall(r"session ([0-9a-f-]{36})", result.stdout + "\n" + result.stderr):
        if ACTOR_RE.fullmatch(actor):
            evidence.sessions.add(actor)
    if len(args) >= 3 and args[:2] == ("session", "destroy") and result.returncode == 0:
        evidence.sessions.discard(args[2])
    return result


def create_session(evidence: Evidence, binary: str, repo: Path) -> tuple[str, dict[str, Any]]:
    result = cli(evidence, binary, "session", "create", "--repo", str(repo), "--json")
    require(result.returncode == 0, f"session create failed: {result.stderr.strip()}")
    response = json.loads(result.stdout)
    actor = response["actor"]["actor_uid"]
    require(bool(ACTOR_RE.fullmatch(actor)), "Control returned an invalid actor UID")
    evidence.sessions.add(actor)
    return actor, response


def exec_session(evidence: Evidence, binary: str, actor: str, argv: list[str], timeout: str = "10s") -> subprocess.CompletedProcess[str]:
    return cli(evidence, binary, "session", "exec", actor, "--timeout", timeout, "--", *argv, timeout=90)


def git(repo: Path, evidence: Evidence, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = evidence.command(["git", "-C", str(repo), *args])
    if check:
        require(result.returncode == 0, f"git {args[0]} failed: {result.stderr.strip()}")
    return result


def init_repo(repo: Path, evidence: Evidence, files: dict[str, bytes]) -> None:
    repo.mkdir(parents=True)
    git(repo, evidence, "init", "-q")
    git(repo, evidence, "config", "user.name", "Aegis Acceptance")
    git(repo, evidence, "config", "user.email", "aegis-acceptance@example.invalid")
    for name, data in files.items():
        target = repo / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    git(repo, evidence, "add", "-f", "-A")
    git(repo, evidence, "commit", "-qm", "acceptance baseline")


def repo_from_manifest(root: Path, source: Path, files: list[dict[str, Any]], evidence: Evidence) -> Path:
    repo = root / "uploaded-baseline"
    repo.mkdir()
    for item in files:
        name = item["path"]
        target = repo / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((source / name).read_bytes())
        target.chmod(item["mode"])
    git(repo, evidence, "init", "-q")
    git(repo, evidence, "config", "user.name", "Aegis Acceptance")
    git(repo, evidence, "config", "user.email", "aegis-acceptance@example.invalid")
    git(repo, evidence, "add", "-f", "-A")
    git(repo, evidence, "commit", "-qm", "uploaded working-tree baseline")
    return repo


def make_lifecycle_job(nonce: str) -> str:
    program = (
        "import os,socket\n"
        f"NONCE={nonce!r}\n"
        "path='/tmp/aegis-personal.sock'\n"
        "if os.path.exists(path): os.unlink(path)\n"
        "server=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)\n"
        "server.bind(path); server.listen(8)\n"
        "open('/tmp/aegis-personal.pid','w').write(str(os.getpid()))\n"
        "while True:\n"
        " client,_=server.accept()\n"
        " client.sendall((NONCE+':'+str(os.getpid())).encode())\n"
        " client.close()\n"
    )
    wrapper = "#!/bin/sh\nexec python3 /tmp/aegis-personal-bg.py >/tmp/aegis-personal-bg.log 2>&1 </dev/null\n"
    bootstrap = (
        "from pathlib import Path; import os,time,socket; "
        f"Path('/tmp/aegis-personal-bg.py').write_text({program!r}); "
        "p=Path('/tmp/aegis-jobs'); p.mkdir(exist_ok=True); "
        f"Path('/tmp/aegis-personal-job.tmp').write_text({wrapper!r}); "
        "os.chmod('/tmp/aegis-personal-job.tmp',0o755); "
        "Path('/tmp/aegis-personal-job.tmp').replace(p/'personal.sh'); "
        "deadline=time.time()+10\n"
        "while time.time()<deadline and not Path('/tmp/aegis-personal.sock').exists():\n"
        " time.sleep(.1)\n"
        "s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM); s.connect('/tmp/aegis-personal.sock')\n"
        "print(s.recv(256).decode()); s.close()"
    )
    return bootstrap


def probe_job(nonce: str) -> list[str]:
    script = (
        "import hashlib,socket; "
        "s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM); s.connect('/tmp/aegis-personal.sock'); "
        "ram=s.recv(256).decode(); s.close(); "
        "print(ram+'|'+hashlib.sha256(open('/workspace/repo/state.log','rb').read()).hexdigest())"
    )
    return ["python3", "-c", script]


def lifecycle(evidence: Evidence, args: argparse.Namespace) -> None:
    client = env_client()
    binary = aegis_bin(args)
    with tempfile.TemporaryDirectory(prefix="aegis-lifecycle-") as temp:
        repo = Path(temp) / "repo"
        init_repo(repo, evidence, {"seed.txt": b"lifecycle\n"})
        actor, _ = create_session(evidence, binary, repo)
        listed = cli(evidence, binary, "session", "list", "--json")
        require(listed.returncode == 0 and actor in listed.stdout, "session list omitted the new actor")
        status = cli(evidence, binary, "session", "status", actor, "--json")
        require(status.returncode == 0 and actor in status.stdout, "session status failed")

        nonce = "aegis-" + os.urandom(12).hex()
        started = exec_session(evidence, binary, actor, ["python3", "-c", make_lifecycle_job(nonce)])
        require(started.returncode == 0 and nonce in started.stdout, f"init-managed guest job did not start: {started.stderr}")
        pid = started.stdout.strip().split(":")[-1]
        expected_hash = ""
        for cycle in range(1, 6):
            append = exec_session(evidence, binary, actor, ["python3", "-c", f"open('/workspace/repo/state.log','a').write('cycle-{cycle}\\n')"])
            require(append.returncode == 0, f"cycle {cycle} state update failed")
            # State inside the sandbox is authoritative, so the probe supplies its digest after checkpoint.
            probe = exec_session(evidence, binary, actor, probe_job(nonce))
            require(probe.returncode == 0, f"cycle {cycle} process probe failed")
            ram, expected_hash = probe.stdout.strip().split("|", 1)
            require(ram == f"{nonce}:{pid}", f"cycle {cycle} nonce or PID changed before suspend")
            for operation in ("suspend", "resume"):
                result = cli(evidence, binary, "session", operation, actor, timeout=180)
                require(result.returncode == 0, f"cycle {cycle} {operation} failed: {result.stderr}")
            probe = exec_session(evidence, binary, actor, probe_job(nonce))
            require(probe.returncode == 0, f"cycle {cycle} restored process probe failed")
            ram, digest = probe.stdout.strip().split("|", 1)
            require(ram == f"{nonce}:{pid}" and digest == expected_hash, f"cycle {cycle} lost process or file state")
            evidence.event({"type": "suspend_resume_cycle", "cycle": cycle, "guest_pid": pid, "state_sha256": digest})

        timeout_program = "import os,time; open('/tmp/aegis-timeout.pid','w').write(str(os.getpid())); time.sleep(30)"
        timeout_result = exec_session(evidence, binary, actor, ["python3", "-c", timeout_program], "1s")
        require(timeout_result.returncode != 0 and "timed out" in timeout_result.stderr, "guest command timeout was not reported")
        reap = exec_session(evidence, binary, actor, ["python3", "-c", "import os,time; p=open('/tmp/aegis-timeout.pid').read(); time.sleep(.2); print(os.path.exists('/proc/'+p))"])
        require(reap.returncode == 0 and reap.stdout.strip() == "False", "timed-out guest process was left behind")

        restart = evidence.command(["ssh", "-T", args.ecs_ssh, *shlex.split(args.control_restart_command)], timeout=120)
        require(restart.returncode == 0, f"Control restart failed: {restart.stderr.strip()}")
        status = cli(evidence, binary, "session", "status", actor, "--json", timeout=60)
        require(status.returncode == 0, "actor could not be queried after Control restart")
        probe = exec_session(evidence, binary, actor, probe_job(nonce))
        require(probe.returncode == 0 and f"{nonce}:{pid}" in probe.stdout, "sandbox was rebuilt or lost state after Control restart")
        diff = cli(evidence, binary, "session", "diff", actor)
        require(diff.returncode == 0, "session diff failed")
        destroyed = cli(evidence, binary, "session", "destroy", actor, "--wait", timeout=150)
        require(destroyed.returncode == 0, f"session destroy cleanup did not complete: {destroyed.stderr.strip()}")
        # Inspect worker-local resources after the CLI has observed cleanup completion.
        remote_paths = [
            f"/var/lib/aegis/workspaces/{actor}",
            f"/var/lib/aegis/operations/repositories/{actor}",
            f"/run/aegis/{actor}",
        ]
        events = client.events(actor)
        manifest_ids = []
        for item in events:
            payload = item.get("payload") or {}
            try:
                payload = json.loads(payload) if isinstance(payload, str) else payload
            except json.JSONDecodeError:
                continue
            manifest = payload.get("manifest_id") or payload.get("manifest")
            if isinstance(manifest, dict):
                manifest = manifest.get("manifest_id")
            if isinstance(manifest, str) and ACTOR_RE.fullmatch(manifest):
                manifest_ids.append(manifest)
        remote_paths.extend(f"/var/lib/aegis/snapshots/{mid}" for mid in manifest_ids)
        remote_paths.extend(f"/var/lib/aegis/checkpoints/{mid}" for mid in manifest_ids)
        shell = "set -eu; for p in " + " ".join(shlex.quote(path) for path in remote_paths) + "; do test ! -e \"$p\" || { echo \"leftover $p\"; exit 1; }; done"
        check = evidence.command(["ssh", "-T", args.ecs_ssh, shlex.join(["sudo", "sh", "-c", shell])], timeout=60)
        require(check.returncode == 0, f"worker resource cleanup left files: {check.stderr.strip()} {check.stdout.strip()}")
        listing = evidence.command(["ssh", "-T", args.ecs_ssh, "sudo", "runsc", "--platform=systrap", "list", "--format=json"], timeout=60)
        require(listing.returncode == 0 and actor not in listing.stdout, "runsc still lists the destroyed actor")


def task_fixtures(root: Path, evidence: Evidence) -> dict[str, tuple[str, str]]:
    tasks: dict[str, tuple[str, str]] = {}
    cases = {
        "explicit_false": {
            "config.py": b"def merge(defaults, overrides):\n    result = defaults.copy()\n    for key, value in overrides.items():\n        result[key] = value or defaults.get(key)\n    return result\n",
            "test_config.py": b"from config import merge\n\ndef test_explicit_false_overrides_default():\n    assert merge({'enabled': True}, {'enabled': False})['enabled'] is False\n\ndef test_unset_keeps_default():\n    assert merge({'enabled': True}, {})['enabled'] is True\n",
            "task": "Fix config.merge so an explicitly supplied false value overrides the default. Keep the existing behavior for omitted keys and make both tests pass.",
        },
        "query_pairs": {
            "query.py": b"from urllib.parse import parse_qsl, urlsplit\n\ndef query_pairs(url):\n    return dict(parse_qsl(urlsplit(url).query))\n",
            "test_query.py": b"from query import query_pairs\n\ndef test_repeated_query_keys_are_preserved():\n    assert query_pairs('https://example.invalid/?tag=red&tag=blue') == [('tag', 'red'), ('tag', 'blue')]\n\ndef test_blank_value_is_preserved():\n    assert query_pairs('https://example.invalid/?tag=') == [('tag', '')]\n",
            "task": "Fix query_pairs to preserve repeated URL query parameters and blank values in their original order. Make both tests pass.",
        },
        "jsonl_lines": {
            "jsonl.py": b"import json\n\ndef parse_jsonl(text):\n    rows = []\n    for line in text.splitlines():\n        if not line.strip():\n            continue\n        try:\n            rows.append(json.loads(line))\n        except json.JSONDecodeError as exc:\n            raise ValueError(f'line {len(rows) + 1}: {exc.msg}') from exc\n    return rows\n",
            "test_jsonl.py": b"import pytest\nfrom jsonl import parse_jsonl\n\ndef test_blank_lines_are_ignored():\n    assert parse_jsonl('{\"a\":1}\\n\\n{\"b\":2}\\n') == [{'a': 1}, {'b': 2}]\n\ndef test_error_reports_physical_line_number():\n    with pytest.raises(ValueError, match='line 3:'):\n        parse_jsonl('{\"a\":1}\\n\\nnot-json\\n')\n",
            "task": "Fix JSONL parsing so blank lines are ignored and malformed-record errors report the physical source line number. Make both tests pass.",
        },
    }
    for name, values in cases.items():
        repo = root / name
        init_repo(repo, evidence, {k: v for k, v in values.items() if k != "task"})
        tasks[name] = (str(values["task"]), "python3 -m pytest -q")
    return tasks


def agent_acceptance(evidence: Evidence, args: argparse.Namespace) -> None:
    require(bool(os.environ.get("AEGIS_ROUTER_URL")), "AEGIS_ROUTER_URL is required for model acceptance")
    client = env_client()
    binary = aegis_bin(args)
    with tempfile.TemporaryDirectory(prefix="aegis-agent-") as temp:
        root = Path(temp)
        tasks = task_fixtures(root, evidence)
        for name, (prompt, verify) in tasks.items():
            repo = root / name
            before_status = git(repo, evidence, "status", "--porcelain", "-z").stdout
            before_index = (repo / ".git/index").read_bytes()
            pre, _ = create_session(evidence, binary, repo)
            pretest = exec_session(evidence, binary, pre, ["python3", "-m", "pytest", "-q"])
            require(pretest.returncode != 0, f"{name}: expected failing test passed before the model run")
            deleted = cli(evidence, binary, "session", "destroy", pre, "--wait", timeout=150)
            require(deleted.returncode == 0, f"{name}: could not clean pretest session")

            result = cli(evidence, binary, "run", "--repo", str(repo), "--task", prompt, "--verify", verify, "--model", args.model, timeout=660)
            require(result.returncode == 0, f"{name}: model run or guest verification failed: {result.stderr.strip()}")
            output_match = re.search(r"^artifacts (.+)$", result.stdout, re.MULTILINE)
            require(output_match is not None, f"{name}: CLI did not report its artifact directory")
            output_dir = Path(output_match.group(1).strip())
            run_record = json.loads((output_dir / "run.json").read_text(encoding="utf-8"))
            require(run_record["model_calls"] > 0 and run_record["tool_calls"] > 0, f"{name}: no real tool loop was recorded")
            require(run_record["verified"] is True and run_record["verification"] == "passed", f"{name}: verification status is invalid")
            trace = (output_dir / "trace.jsonl").read_text(encoding="utf-8")
            require('"type":"tool"' in trace and '"type":"model"' in trace, f"{name}: model/tool trace is incomplete")

            patch = output_dir / "change.patch"
            clean = root / f"{name}-clean"
            cloned = evidence.command(["git", "clone", "-q", "--no-hardlinks", str(repo), str(clean)])
            require(cloned.returncode == 0, f"{name}: could not create clean baseline")
            check = evidence.command(["git", "-C", str(clean), "apply", "--check", str(patch)])
            require(check.returncode == 0, f"{name}: exported patch does not apply to a clean baseline")
            applied = evidence.command(["git", "-C", str(clean), "apply", str(patch)])
            require(applied.returncode == 0, f"{name}: patch application failed")
            verified = evidence.command(["python3", "-m", "pytest", "-q"], cwd=clean, timeout=60)
            require(verified.returncode == 0, f"{name}: clean-copy tests failed")
            after_status = git(repo, evidence, "status", "--porcelain", "-z").stdout
            require(after_status == before_status, f"{name}: local checkout changed during aegis run")
            require((repo / ".git/index").read_bytes() == before_index, f"{name}: local Git index changed during aegis run")
            target = evidence.directory / name
            target.mkdir()
            for source in (patch, output_dir / "run.json", output_dir / "trace.jsonl"):
                shutil.copy2(source, target / source.name)
            evidence.event({"type": "agent_task", "task": name, "actor_uid": run_record["actor_uid"], "model_calls": run_record["model_calls"], "tool_calls": run_record["tool_calls"], "verified": True})


def tar_archive(entries: list[tuple[str, bytes | None, bytes]]) -> bytes:
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name, kind, data in entries:
            info = tarfile.TarInfo(name)
            info.mode = 0o644
            if kind is None:
                info.type = tarfile.REGTYPE
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))
            else:
                info.type = kind
                info.linkname = data.decode("utf-8")
                archive.addfile(info)
    return output.getvalue()


def post_archive(evidence: Evidence, client: AegisClient, actor: str, data: bytes) -> int:
    parsed = urllib.parse.urlparse(f"{client.control_url}/v1/actors/{actor}/repo")
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=120)
    try:
        conn.putrequest("PUT", parsed.path)
        conn.putheader("Content-Type", "application/x-tar")
        conn.putheader("Content-Length", str(len(data)))
        conn.putheader("X-Aegis-Tenant", client.tenant_id)
        conn.endheaders()
        mv = memoryview(data)
        try:
            for off in range(0, len(mv), 65536):
                conn.send(mv[off : off + 65536])
        except (BrokenPipeError, ConnectionResetError):
            pass
        response = conn.getresponse()
        body = response.read()
        status = response.status
    finally:
        conn.close()
    path = evidence.directory / f"archive-rejection-{evidence.sequence + 1:03d}.body"
    path.write_bytes(body)
    evidence.event({"type": "archive_probe", "status": status, "archive_bytes": len(data), "body_file": path.name})
    return status


def repo_safety(evidence: Evidence, args: argparse.Namespace) -> None:
    client = env_client()
    binary = aegis_bin(args)
    with tempfile.TemporaryDirectory(prefix="aegis-repo-safety-") as temp:
        root = Path(temp)
        repo = root / "repo"
        init_repo(repo, evidence, {
            ".gitignore": b"ignored.txt\n",
            ".env": b"TOKEN=synthetic-test-value\n",
            "large.bin": b"x" * (8 * 1024 * 1024 + 1),
            "modified.txt": b"before\n",
            "deleted.txt": b"remove\n",
            "space name.txt": b"space\n",
            "binary.bin": bytes((0, 1, 2, 255)),
            "run.sh": b"#!/bin/sh\necho before\n",
        })
        (repo / "run.sh").chmod(0o755)
        git(repo, evidence, "add", "-A")
        git(repo, evidence, "commit", "-qm", "executable baseline")
        (repo / "modified.txt").write_bytes(b"after\n")
        (repo / "deleted.txt").unlink()
        (repo / "new file.txt").write_bytes(b"new\n")
        (repo / "binary.bin").write_bytes(bytes((0, 1, 3, 255)))
        (repo / "run.sh").chmod(0o644)
        (repo / "ignored.txt").write_text("should remain local\n", encoding="utf-8")
        git_status = git(repo, evidence, "status", "--porcelain", "-z").stdout
        index = (repo / ".git/index").read_bytes()

        actor, import_result = create_session(evidence, binary, repo)
        request = urllib.request.Request(
            f"{client.control_url}/v1/actors",
            headers={"X-Aegis-Tenant": client.tenant_id},
        )
        with urllib.request.urlopen(request, timeout=30) as response:
            listed = json.loads(response.read())
        require(any(row.get("actor_uid") == actor for row in listed), "actor list did not include imported repository")
        skipped = import_result.get("skipped", [])
        require(any(".env" in item for item in skipped) and any("large.bin" in item for item in skipped), "pack skip list omitted credential or oversize files")
        manifest_files = import_result.get("manifest", {}).get("files", [])
        uploaded = {item.get("path") for item in manifest_files}
        require({"modified.txt", "space name.txt", "binary.bin", "run.sh", "new file.txt"}.issubset(uploaded), "repository manifest omitted working-tree files")
        require("deleted.txt" not in uploaded and "ignored.txt" not in uploaded and ".env" not in uploaded and "large.bin" not in uploaded, "repository manifest includes deleted, ignored, credential, or oversize files")
        manifest_by_path = {item["path"]: item for item in manifest_files}
        require(manifest_by_path["run.sh"]["mode"] == 0o644, "repository manifest lost executable mode from the uploaded working tree")

        edits = [
            ["python3", "-c", "from pathlib import Path; Path('modified.txt').write_text('guest change\\n')"],
            ["python3", "-c", "from pathlib import Path; Path('space name.txt').unlink()"],
            ["python3", "-c", "from pathlib import Path; Path('guest added.txt').write_text('added\\n')"],
            ["python3", "-c", "from pathlib import Path; Path('binary.bin').write_bytes(bytes((0,1,4,255)))"],
            ["python3", "-c", "import os; os.chmod('run.sh',0o755)"],
        ]
        for command in edits:
            result = exec_session(evidence, binary, actor, command)
            require(result.returncode == 0, f"guest repository edit failed: {command}")

        patch_result = cli(evidence, binary, "session", "diff", actor)
        require(patch_result.returncode == 0, "repository diff failed")
        patch = root / "change.patch"
        patch.write_text(patch_result.stdout, encoding="utf-8")
        for required in ("modified.txt", "space name.txt", "guest added.txt", "binary.bin", "100644", "100755", "GIT binary patch"):
            require(required in patch_result.stdout, f"patch omitted {required}")

        canary = f"/tmp/aegis-canary-{actor}"
        seed_command = shlex.join(["sudo", "sh", "-c", f"printf canary > {shlex.quote(canary)}"])
        seeded = evidence.command(["ssh", "-T", args.ecs_ssh, seed_command], timeout=30)
        require(seeded.returncode == 0, "could not seed worker path-traversal canary")
        probes = [
            ("traversal", tar_archive([("../" + canary.lstrip("/"), None, b"escape")])),
            ("absolute", tar_archive([(canary, None, b"escape")])),
            ("symlink", tar_archive([("link", tarfile.SYMTYPE, canary.encode())])),
            ("hardlink", tar_archive([("link", tarfile.LNKTYPE, canary.encode())])),
            ("duplicate", tar_archive([("same", None, b"1"), ("same", None, b"2")])),
            ("oversize", tar_archive([("big", None, b"x" * (8 * 1024 * 1024 + 1))])),
        ]
        for name, data in probes:
            status = post_archive(evidence, client, actor, data)
            require(status in (400, 413), f"{name} archive was accepted with HTTP {status}")
        canary_read = evidence.command(["ssh", "-T", args.ecs_ssh, "sudo", "cat", canary], timeout=30)
        require(canary_read.returncode == 0 and canary_read.stdout == "canary", "host canary changed after hostile archive probes")
        evidence.command(["ssh", "-T", args.ecs_ssh, "sudo", "rm", "-f", canary], timeout=30)

        tamper = exec_session(evidence, binary, actor, ["python3", "-c", "from pathlib import Path; Path('.git/HEAD').write_text('tampered\\n')"])
        require(tamper.returncode == 0, "could not mutate guest Git metadata")
        after_tamper = cli(evidence, binary, "session", "diff", actor)
        require(after_tamper.returncode == 0 and after_tamper.stdout == patch_result.stdout, "guest Git metadata changed protected-baseline diff")

        base = repo_from_manifest(root, repo, manifest_files, evidence)
        checked = evidence.command(["git", "-C", str(base), "apply", "--check", str(patch)])
        require(checked.returncode == 0, "uploaded baseline patch does not apply cleanly")
        applied = evidence.command(["git", "-C", str(base), "apply", str(patch)])
        require(
            applied.returncode == 0
            and (base / "modified.txt").read_bytes() == b"guest change\n"
            and not (base / "space name.txt").exists()
            and (base / "guest added.txt").read_bytes() == b"added\n"
            and (base / "binary.bin").read_bytes() == bytes((0, 1, 4, 255))
            and (base / "run.sh").stat().st_mode & 0o777 == 0o755,
            "applied patch content mismatch",
        )
        require(git(repo, evidence, "status", "--porcelain", "-z").stdout == git_status, "source working tree changed during upload")
        require((repo / ".git/index").read_bytes() == index, "source Git index changed during upload")
        cli(evidence, binary, "session", "destroy", actor, "--wait", timeout=150)


def http_request(evidence: Evidence, url: str, payload: dict[str, Any] | None = None, timeout: float = 30) -> tuple[int, dict[str, str], bytes]:
    data = json.dumps(payload).encode() if payload is not None else None
    request = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"} if data else {}, method="POST" if data else "GET")
    started = time.monotonic()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            result = (response.status, dict(response.headers), response.read())
    except urllib.error.HTTPError as exc:
        result = (exc.code, dict(exc.headers), exc.read())
    except (OSError, urllib.error.URLError) as exc:
        evidence.event({"type": "http_error", "url": url, "error": str(exc)})
        raise
    evidence.event({"type": "http", "url": url, "status": result[0], "headers": result[1], "body": result[2].decode("utf-8", "replace"), "duration_seconds": round(time.monotonic() - started, 3)})
    return result


def gpu_outage(evidence: Evidence, args: argparse.Namespace) -> None:
    client = env_client()
    require(bool(client.router_url), "AEGIS_ROUTER_URL is required")
    binary = aegis_bin(args)
    ready, _, _ = http_request(evidence, client.router_url + "/readyz")
    require(ready == 200, "Router is not ready before outage injection")
    with tempfile.TemporaryDirectory(prefix="aegis-gpu-outage-") as temp:
        repo = Path(temp) / "repo"
        init_repo(repo, evidence, {"outage.txt": b"baseline\n"})
        actor, _ = create_session(evidence, binary, repo)
        edit = exec_session(evidence, binary, actor, ["python3", "-c", "open('/workspace/repo/outage.txt','a').write('preserved\\n')"])
        require(edit.returncode == 0, "session edit failed before outage")

        started = threading.Event()
        inference: dict[str, Any] = {}

        def request_ongoing() -> None:
            payload = {
                "model": args.model,
                "messages": [{"role": "user", "content": "Write a detailed numbered list with 10000 distinct items, each with several sentences."}],
                "stream": False,
                "n": 1,
                "max_tokens": 8192,
            }
            started.set()
            try:
                inference["result"] = http_request(evidence, client.router_url + "/v1/chat/completions", payload, timeout=180)
            except Exception as exc:
                inference["error"] = str(exc)
                evidence.event({"type": "inflight_inference_error", "error": str(exc)})

        thread = threading.Thread(target=request_ongoing, daemon=True)
        thread.start()
        require(started.wait(2), "inference request did not start")
        time.sleep(.5)
        try:
            stopped = evidence.command(["ssh", "-T", args.gpu_ssh, "supervisorctl", "-c", "/workspace/aegisplane/deploy/personal/supervisord.conf", "stop", "tunnel", "vllm"], timeout=30)
            require(stopped.returncode == 0, f"could not stop GPU services: {stopped.stderr.strip()}")
            thread.join(10)
            require(not thread.is_alive(), "in-flight inference did not fail within 10 seconds")
            code, headers, body = inference.get("result", (0, {}, b""))
            require(code == 503 and b"backend_unavailable" in body, f"in-flight request did not fail as backend unavailable: {code}")

            unavailable, headers, body = http_request(evidence, client.router_url + "/v1/chat/completions", {"model": args.model, "messages": [{"role": "user", "content": "health check"}], "stream": False, "n": 1})
            require(unavailable == 503 and headers.get("Retry-After"), "new inference during outage lacked 503 and Retry-After")
            for operation in (
                ["session", "list", "--json"],
                ["session", "status", actor, "--json"],
                ["session", "exec", actor, "--", "python3", "-c", "print('control alive')"],
                ["session", "suspend", actor],
                ["session", "resume", actor],
                ["session", "diff", actor],
            ):
                result = cli(evidence, binary, *operation, timeout=180)
                require(result.returncode == 0, f"Control session operation failed during GPU outage: {operation[1]}")
        finally:
            original_error = sys.exc_info()[0] is not None
            try:
                restore_gpu_services(evidence, args, client)
            except Exception as exc:
                evidence.event({"type": "gpu_recovery", "ok": False, "error": str(exc)})
                if not original_error:
                    raise
            finally:
                thread.join(190)
        probe = exec_session(evidence, binary, actor, ["python3", "-c", "print(open('/workspace/repo/outage.txt').read())"])
        require(probe.returncode == 0 and "preserved" in probe.stdout, "same session did not continue after GPU recovery")


def restore_gpu_services(evidence: Evidence, args: argparse.Namespace, client: AegisClient) -> None:
    # Attempt both programs even if starting the first fails or it is already running.
    for program in ("vllm", "tunnel"):
        try:
            result = evidence.command(["ssh", "-T", args.gpu_ssh, "supervisorctl", "-c", "/workspace/aegisplane/deploy/personal/supervisord.conf", "start", program], timeout=90)
            evidence.event({"type": "gpu_service_start", "program": program, "returncode": result.returncode})
        except Exception as exc:
            evidence.event({"type": "gpu_service_start", "program": program, "error": str(exc)})
    pod_health_start = time.monotonic()
    health_deadline = pod_health_start + 180
    while time.monotonic() < health_deadline:
        health = evidence.command(["ssh", "-T", args.gpu_ssh, "curl", "-fsS", "http://127.0.0.1:8000/health"], timeout=10)
        if health.returncode == 0:
            break
        time.sleep(1)
    else:
        raise RuntimeError("vLLM did not become healthy within 180 seconds")
    health_time = time.monotonic()
    recovered = False
    recovery_deadline = health_time + 10
    while time.monotonic() < recovery_deadline:
        try:
            ready, _, _ = http_request(evidence, client.router_url + "/readyz", timeout=5)
            if ready == 200:
                response, _, _ = http_request(evidence, client.router_url + "/v1/chat/completions", {"model": args.model, "messages": [{"role": "user", "content": "Reply with the word ready."}], "stream": False, "n": 1, "max_tokens": 8}, timeout=10)
                if response == 200:
                    recovered = True
                    break
        except (OSError, urllib.error.URLError) as exc:
            evidence.event({"type": "router_recovery_probe", "error": str(exc)})
        time.sleep(.5)
    require(recovered, "Router did not recover within 10 seconds of vLLM health returning")
    evidence.event({"type": "router_recovery", "seconds_after_vllm_health": round(time.monotonic() - health_time, 3)})
    evidence.event({"type": "gpu_recovery", "ok": True})


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="scenario", required=True)
    for name in ("lifecycle", "agent", "repo-safety", "gpu-outage"):
        sub = subparsers.add_parser(name)
        sub.add_argument("--evidence-dir", type=Path, required=True)
        sub.add_argument("--aegis", help="aegis binary, defaults to AEGIS_BIN or PATH")
        sub.add_argument("--ecs-ssh", default="aegis-ecs", help="SSH alias for ECS provenance and checks")
        sub.add_argument("--gpu-ssh", default="gpu-pod", help="SSH alias for GPU provenance and outage injection")
        if name == "lifecycle":
            sub.add_argument("--control-restart-command", required=True, help="remote argv, for example 'sudo supervisorctl restart aegis-control'")
        if name == "agent":
            sub.add_argument("--model", default="aegis-coder")
        if name == "gpu-outage":
            sub.add_argument("--model", default="aegis-coder")
    args = parser.parse_args()
    binary = aegis_bin(args)
    evidence = Evidence(args.evidence_dir, binary)
    scenarios = {"lifecycle": lifecycle, "agent": agent_acceptance, "repo-safety": repo_safety, "gpu-outage": gpu_outage}
    error = ""
    try:
        evidence.deployment = deployment_provenance(args.ecs_ssh, args.gpu_ssh)
        evidence.event({"type": "deployment_provenance", "observed": evidence.deployment})
        scenarios[args.scenario](evidence, args)
    except (Exception, KeyboardInterrupt) as exc:
        error = f"{type(exc).__name__}: {exc}"
        evidence.event({"type": "failure", "error": error})
    finally:
        for actor in sorted(evidence.sessions):
            try:
                result = cli(evidence, binary, "session", "destroy", actor, "--wait", timeout=180)
                require(result.returncode == 0, result.stderr.strip())
                evidence.event({"type": "session_cleanup", "actor_uid": actor, "ok": True})
            except Exception as exc:
                evidence.event({"type": "session_cleanup", "actor_uid": actor, "ok": False, "error": str(exc)})
                error += f" | cleanup {actor}: {exc}"
        evidence.finish(1 if error else 0, error)
    print(f"{'FAIL' if error else 'PASS'} {args.scenario} evidence written to {evidence.directory}" + (f" {error}" if error else ""))
    return 1 if error else 0


if __name__ == "__main__":
    raise SystemExit(main())

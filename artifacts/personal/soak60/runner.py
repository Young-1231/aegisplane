#!/usr/bin/env python3
"""Personal ECS experiments. All requests use an owned SSH forward, with no retries of failed samples."""

from __future__ import annotations

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import io
import json
import math
import os
from pathlib import Path
import shlex
import shutil
import socket
import statistics
import subprocess
import sys
import tarfile
import threading
import time
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]


def utc():
    return datetime.now(timezone.utc).isoformat()


def capture(argv, **kwargs):
    try:
        p = subprocess.run(argv, capture_output=True, text=True, timeout=kwargs.pop("timeout", 45), **kwargs)
        return {"argv": argv, "returncode": p.returncode, "stdout": p.stdout, "stderr": p.stderr}
    except (OSError, subprocess.TimeoutExpired) as exc:
        def text(value):
            return value.decode(errors="replace") if isinstance(value, bytes) else value or ""
        return {"argv": argv, "returncode": None, "error": str(exc), "stdout": text(getattr(exc, "stdout", "")), "stderr": text(getattr(exc, "stderr", ""))}


def source_provenance(binary=None):
    commands = {name: capture(["git", *args], cwd=ROOT) for name, args in {
        "commit": ["rev-parse", "HEAD"], "status": ["status", "--porcelain=v1", "--untracked-files=all"],
        "diff": ["diff", "--binary", "HEAD"],
    }.items()}
    result = {"git_commit": commands["commit"]["stdout"].strip(),
              "git_dirty": bool(commands["status"]["stdout"]) if commands["status"]["returncode"] == 0 else None,
              "git_status": commands["status"]["stdout"],
              "git_diff_sha256": hashlib.sha256(commands["diff"]["stdout"].encode()).hexdigest(),
              "errors": [v for v in commands.values() if v["returncode"] != 0]}
    untracked = capture(["git", "ls-files", "--others", "--exclude-standard", "-z"], cwd=ROOT)
    result["untracked_sha256"] = {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
                                  for name in untracked["stdout"].split("\0") if name and (ROOT / name).is_file()}
    if binary:
        path = shutil.which(binary) or binary
        try:
            result["binary"] = {"path": str(Path(path).resolve()), "sha256": hashlib.sha256(Path(path).read_bytes()).hexdigest(),
                                "build": capture(["go", "version", "-m", path])}
        except OSError as exc:
            result["binary"] = {"path": path, "error": str(exc)}
    return result


# Probes report observations and failed commands verbatim. Cache refs are candidates,
# never a claim that a particular model revision was loaded by an old process.
REMOTE_PROVENANCE = r'''
import hashlib,importlib.metadata,json,os,pathlib,subprocess,sys,urllib.request
role=sys.argv[1]
out={"binaries":{},"vllm_processes":[],"model_cache_refs":{},"probe_python":sys.executable}
for service in (("aegis-control","aegis-worker","aegis-router") if role=="ecs" else ()):
 p=subprocess.run(["systemctl","show",service,"--property=MainPID","--value"],capture_output=True,text=True)
 try:
  pid=int(p.stdout); exe=pathlib.Path(f"/proc/{pid}/exe")
  out["binaries"][service]={"pid":pid,"path":os.readlink(exe),"sha256":hashlib.sha256(exe.read_bytes()).hexdigest()}
  try:
   build=subprocess.run(["go","version","-m",str(exe)],capture_output=True,text=True)
   out["binaries"][service]["build"]={"returncode":build.returncode,"stdout":build.stdout,"stderr":build.stderr}
  except OSError as e: out["binaries"][service]["build"]={"error":str(e)}
 except (ValueError,OSError) as e: out["binaries"][service]={"error":str(e),"systemctl_stderr":p.stderr}
for proc in pathlib.Path('/proc').glob('[0-9]*'):
 try: argv=(proc/'cmdline').read_bytes().decode().strip('\0').split('\0')
 except (OSError,UnicodeError): continue
 if not (any(pathlib.Path(a).name=='vllm' for a in argv[:3]) and 'serve' in argv): continue
 row={'pid':int(proc.name),'argv':argv}
 out['vllm_processes'].append(row)
 try:
  executable=pathlib.Path(argv[0])
  if executable.is_file() and executable.name.startswith('python'):
   interpreter=str(executable)
  else:
   interpreter=executable.read_text().splitlines()[0].removeprefix('#!')
  versions=subprocess.run([interpreter,'-c',"import importlib.metadata,json; print(json.dumps({p:importlib.metadata.version(p) for p in ('vllm','torch','triton')}))"],capture_output=True,text=True)
  row['runtime_versions']={'returncode':versions.returncode,'stdout':versions.stdout,'stderr':versions.stderr}
 except OSError as e: row['probe_error']=str(e)
for package in ('vllm','torch','triton'):
 try: out[package]=importlib.metadata.version(package)
 except importlib.metadata.PackageNotFoundError: out[package]=None
for root in (pathlib.Path.home()/'.cache/huggingface/hub',pathlib.Path(os.environ.get('HF_HUB_CACHE','/nonexistent'))):
 for ref in root.glob('models--*/refs/*'):
  if ref.is_file(): out['model_cache_refs'][str(ref)]=ref.read_text().strip()
try:
 p=subprocess.run(['nvidia-smi','--query-gpu=name,uuid,driver_version,memory.total','--format=csv,noheader'],capture_output=True,text=True)
 out['gpu']={'returncode':p.returncode,'stdout':p.stdout,'stderr':p.stderr}
except OSError as e: out['gpu']={'error':str(e)}
try:
 with urllib.request.urlopen('http://127.0.0.1:8000/version',timeout=5) as response: out['served_version']=json.load(response)
except OSError as e: out['served_version']={'error':str(e)}
print(json.dumps(out))
'''


def deployment_provenance(ecs_ssh, gpu_ssh):
    result = {}
    for role, host in (("ecs", ecs_ssh), ("gpu", gpu_ssh)):
        probe = capture(["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host,
                         shlex.join((["sudo", "-n"] if role == "ecs" else []) + ["python3", "-c", REMOTE_PROVENANCE, role])], timeout=60)
        if probe["returncode"] == 0:
            try:
                probe["observed"] = json.loads(probe["stdout"])
            except ValueError as exc:
                probe["parse_error"] = str(exc)
        result[role] = probe
    result["requested_model"] = os.environ.get("AEGIS_MODEL", "Qwen/Qwen3.5-9B")
    result["requested_model_revision"] = os.environ.get("AEGIS_MODEL_REVISION")
    return result


class Evidence:
    def __init__(self, directory, config):
        self.source = source_provenance()
        self.directory = directory.resolve()
        self.directory.mkdir(parents=True, exist_ok=True)
        if any(self.directory.iterdir()):
            raise RuntimeError(f"evidence directory must be empty to preserve earlier runs: {self.directory}")
        shutil.copy2(__file__, self.directory / "runner.py")
        self.raw = (self.directory / "raw.jsonl").open("x", encoding="utf-8")
        self.lock = threading.Lock()
        self.sequence = 0
        self.event("run_start", config=config, source=self.source)

    def event(self, kind, **fields):
        with self.lock:
            self.sequence += 1
            row = {"seq": self.sequence, "utc": utc(), "type": kind, **fields}
            self.raw.write(json.dumps(row, sort_keys=True) + "\n")
            self.raw.flush()
            return row

    def command(self, argv, timeout=60):
        start = time.monotonic()
        result = capture(argv, timeout=timeout)
        self.event("command", **result, duration_ms=round((time.monotonic() - start) * 1000, 1))
        if result["returncode"] != 0:
            raise RuntimeError(f"command failed: {shlex.join(argv)}: {result.get('error', result['stderr'])}")
        return result["stdout"]

    def finish(self, error):
        self.event("run_end", ok=not error, error=error)
        self.raw.close()
        raw = (self.directory / "raw.jsonl").read_bytes()
        rows = [json.loads(line) for line in raw.splitlines()]
        assert [r["seq"] for r in rows] == list(range(1, len(rows) + 1))
        samples = [r for r in rows if r["type"] == "checkpoint_cycle"]
        medians = {str(size): {key: statistics.median(r[key] for r in samples if r["working_set_mib"] == size)
                              for key in ("suspend_ms", "restore_ms", "checkpoint_bytes")}
                   for size in sorted({r["working_set_mib"] for r in samples})}
        summary = {"ok": not error, "error": error, "raw_sha256": hashlib.sha256(raw).hexdigest(),
                   "record_count": len(rows), "working_set_medians": medians, "records": rows}
        (self.directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        sums = [f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}" for p in sorted(self.directory.iterdir())
                if p.is_file() and p.name != "SHA256SUMS.txt"]
        (self.directory / "SHA256SUMS.txt").write_text("\n".join(sums) + "\n")


TELEMETRY = r'''
import json,os,pathlib,re,subprocess,sys,time,urllib.request
root=pathlib.Path(sys.argv[1]); retention=float(sys.argv[2]); backend=sys.argv[3]
def command(argv): return subprocess.check_output(argv,text=True).strip()
def process(pid):
 try:
  status=pathlib.Path(f'/proc/{pid}/status').read_text().splitlines()
  return {'pid':pid,'rss_kib':int(next(x.split()[1] for x in status if x.startswith('VmRSS:'))),'fds':len(list(pathlib.Path(f'/proc/{pid}/fd').iterdir()))}
 except FileNotFoundError: return {'pid':pid,'exited_during_sample':True}
services={}
for service in ('aegis-control','aegis-worker','aegis-router'):
 values=dict(line.split('=',1) for line in command(['systemctl','show',service,'-p','MainPID','-p','NRestarts','-p','ExecMainStartTimestampMonotonic']).splitlines())
 services[service]={**process(int(values['MainPID'])),'restarts':int(values['NRestarts']),'start_monotonic':values['ExecMainStartTimestampMonotonic']}
 argv=pathlib.Path('/proc/'+values['MainPID']+'/cmdline').read_bytes().decode().strip('\0').split('\0')
 selected={}
 for i,arg in enumerate(argv):
  name,_,value=arg.lstrip('-').partition('=')
  if name in ('gc-interval','ops-retention','auto-hibernate'):
   selected[name]=value or (argv[i+1] if i+1<len(argv) else '')
 services[service]['configuration']=selected
 if service=='aegis-worker':
  duration=selected.get('ops-retention','15m')
  units={'h':3600,'m':60,'s':1,'ms':.001,'us':.000001,'ns':.000000001}
  parts=re.findall(r'([0-9.]+)(ms|us|ns|h|m|s)',duration)
  if ''.join(n+unit for n,unit in parts)!=duration: raise ValueError('unsupported ops-retention '+duration)
  services[service]['ops_retention_seconds']=sum(float(n)*units[unit] for n,unit in parts)
def file_stats(paths):
 result=[]
 for path in paths:
  try: result.append(path.stat())
  except FileNotFoundError: pass
 return result
markers={}
for kind,pattern in (('operations','*.json'),('snapshots','snapshot-*.json')):
 paths=[p for p in (root/'operations').glob(pattern) if kind=='snapshots' or not p.name.startswith('snapshot-')]
 stats=file_stats(paths)
 markers[kind]={'count':len(stats),'bytes':sum(p.st_size for p in stats),'expired':sum(time.time()-p.st_mtime>retention+65 for p in stats)}
containers=json.loads(command(['runsc','--platform=systrap','list','--format=json'])) or []
for row in containers:
 if row.get('pid',0)>0:
  row['host_process']=process(row['pid'])
mem=dict((line.split(':')[0],int(line.split()[1])) for line in pathlib.Path('/proc/meminfo').read_text().splitlines() if line.startswith(('MemAvailable:','MemTotal:')))
disk_root=root/'btrfs' if (root/'btrfs').exists() else root
ws_dir=root/'btrfs/workspaces' if (root/'btrfs/workspaces').exists() else root/'workspaces'
repo_dir=root/'btrfs/repositories' if (root/'btrfs/repositories').exists() else root/'operations/repositories'
fs=os.statvfs(disk_root)
with urllib.request.urlopen(backend+'/health',timeout=5) as response: tunnel_status=response.status
print(json.dumps({'services':services,'markers':markers,'resources':{name:len(list(path.iterdir())) if path.exists() else 0 for name,path in {'workspaces':ws_dir,'checkpoints':root/'checkpoints','repositories':repo_dir}.items()},'runsc':containers,'disk_available_bytes':fs.f_bavail*fs.f_frsize,'memory_available_bytes':mem['MemAvailable']*1024,'pg_connections':int(command(['sudo','-n','-u','postgres','psql','-At','-d','postgres','-c','SELECT count(*) FROM pg_stat_activity'])),'tunnel_status':tunnel_status}))
'''


class Runner:
    def __init__(self, args, evidence):
        self.args, self.evidence = args, evidence
        self.stop = threading.Event()
        self.anomaly = ""
        self.thread = None
        self.tunnel = None
        self.sessions = set()
        self.baseline = None
        self.tenant = os.environ.get("AEGIS_TENANT", "personal")

    def ssh(self, *argv, timeout=60):
        return self.evidence.command(["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", self.args.ecs_ssh, shlex.join(argv)], timeout)

    def open_tunnel(self):
        ports = []
        for _ in range(2):
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                ports.append(sock.getsockname()[1])
        self.control, self.router = [f"http://127.0.0.1:{port}" for port in ports]
        argv = ["ssh", "-NT", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=10",
                "-o", "ExitOnForwardFailure=yes", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=2",
                "-L", f"127.0.0.1:{ports[0]}:127.0.0.1:{self.args.control_port}",
                "-L", f"127.0.0.1:{ports[1]}:127.0.0.1:{self.args.router_port}", self.args.ecs_ssh]
        self.tunnel_log = (self.evidence.directory / "ssh.stderr.txt").open("w")
        self.tunnel = subprocess.Popen(argv, stdout=subprocess.DEVNULL, stderr=self.tunnel_log)
        self.evidence.event("forward_start", argv=argv, pid=self.tunnel.pid)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            self.check()
            try:
                with socket.create_connection(("127.0.0.1", ports[0]), timeout=.2):
                    break
            except OSError:
                time.sleep(.1)
        else:
            raise RuntimeError("SSH forward did not open within 20 seconds")
        self.request("GET", "/healthz")

    def check(self):
        if self.anomaly:
            raise RuntimeError(self.anomaly)
        if self.tunnel and self.tunnel.poll() is not None:
            raise RuntimeError(f"SSH forward exited with status {self.tunnel.returncode}")

    def wait(self, seconds):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            self.check()
            time.sleep(min(1, max(0, deadline - time.monotonic())))

    def request(self, method, path, body=None, *, router=False, raw=False):
        headers = {"X-Aegis-Tenant": self.tenant}
        if body is not None:
            headers["Content-Type"] = "application/x-tar" if isinstance(body, bytes) else "application/json"
            body = body if isinstance(body, bytes) else json.dumps(body).encode()
        start = time.monotonic()
        url = (self.router if router else self.control) + path
        req = urllib.request.Request(url, data=body, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=180) as response:
                data, status = response.read(), response.status
        except urllib.error.HTTPError as exc:
            data, status = exc.read(), exc.code
        except Exception as exc:
            self.evidence.event("http", method=method, path=path, error=str(exc), ok=False)
            raise
        self.evidence.event("http", method=method, path=path, status=status, body=data.decode(errors="replace"),
                            duration_ms=round((time.monotonic() - start) * 1000, 1), ok=200 <= status < 300)
        if not 200 <= status < 300:
            raise RuntimeError(f"{method} {path}: HTTP {status}: {data.decode(errors='replace')}")
        return data if raw else json.loads(data) if data else None

    def create(self):
        result = self.request("POST", "/v1/actors", {"tenant_id": self.tenant})
        uid = str(uuid.UUID(result["actor_uid"]))
        self.sessions.add(uid)
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w") as tar:
            data = b"fixed repository baseline\n" + b"x" * 4096
            item = tarfile.TarInfo("seed.txt")
            item.mode, item.size = 0o644, len(data)
            tar.addfile(item, io.BytesIO(data))
        self.request("PUT", f"/v1/actors/{uid}/repo", archive.getvalue())
        self.evidence.event("session_created", actor_uid=uid, repository_file_bytes=len(data), archive_bytes=len(archive.getvalue()))
        return uid

    def execute(self, uid, program):
        result = self.request("POST", f"/v1/actors/{uid}/exec", {"Argv": ["python3", "-c", program], "TimeoutMs": 60000})
        if result.get("ExitCode") or result.get("TimedOut") or result.get("Truncated"):
            raise RuntimeError(f"guest exec failed: {result}")
        return base64.b64decode(result.get("Stdout") or "", validate=True).decode()

    def destroy(self, uid):
        self.request("DELETE", f"/v1/actors/{uid}")
        deadline = time.monotonic() + 180
        terminated = False
        while time.monotonic() < deadline:
            actor = self.request("GET", f"/v1/actors/{uid}")
            if actor["state"] == "TERMINATED":
                if not terminated:
                    self.evidence.event("actor_terminated", actor_uid=uid)
                    terminated = True
                cleanup = self.request("GET", f"/v1/actors/{uid}/cleanup")
                if cleanup["complete"]:
                    self.sessions.discard(uid)
                    self.evidence.event("actor_cleanup_complete", actor_uid=uid)
                    return
            time.sleep(1)
        raise RuntimeError(f"destroy cleanup timed out for {uid}")

    def telemetry(self):
        value = json.loads(self.ssh("sudo", "-n", "python3", "-c", TELEMETRY, self.args.storage_root,
                                    str(self.args.ops_retention_seconds), self.args.backend_url))
        self.evidence.event("telemetry", **value)
        a = self.args
        gc = value["services"]["aegis-control"]["configuration"].get("gc-interval", "1m")
        if gc not in ("1m", "1m0s", "60s", "60000ms"):
            raise RuntimeError(f"runner requires the default 60-second Control GC interval, observed {gc}")
        if value["disk_available_bytes"] < a.min_disk_gib * (1 << 30) or value["memory_available_bytes"] < a.min_ram_mib * (1 << 20):
            raise RuntimeError("disk or memory safety threshold reached")
        observed_retention = value["services"]["aegis-worker"]["ops_retention_seconds"]
        if abs(observed_retention - a.ops_retention_seconds) > .001:
            raise RuntimeError(f"Worker retention differs from experiment configuration: {observed_retention}")
        if self.baseline:
            for name, count in value["resources"].items():
                if count > self.baseline["resources"][name] + 4:
                    raise RuntimeError(f"resource count threshold reached: {name}")
            if len(value["runsc"]) > len(self.baseline["runsc"]) + 2:
                raise RuntimeError("runsc count threshold reached")
        if value["pg_connections"] > a.max_pg_connections:
            raise RuntimeError("PostgreSQL connection threshold reached")
        if value["tunnel_status"] != 200:
            raise RuntimeError("reverse tunnel health failed")
        for name, service in value["services"].items():
            if service["rss_kib"] > a.max_service_rss_mib * 1024 or service["fds"] > a.max_fds:
                raise RuntimeError(f"service resource threshold reached: {name}")
            if self.baseline and a.scenario == "soak" and any(service[k] != self.baseline["services"][name][k] for k in ("restarts", "start_monotonic")):
                raise RuntimeError(f"unexpected service restart: {name}")
        bound = 8 * (math.ceil((a.ops_retention_seconds + 60) / 120) + 2)
        for kind, marker in value["markers"].items():
            initial = self.baseline["markers"][kind]["count"] if self.baseline else marker["count"]
            if marker["expired"] or marker["count"] > initial + bound or marker["bytes"] > a.max_marker_mib * (1 << 20):
                raise RuntimeError(f"marker retention threshold reached: {kind}")
        return value

    def start_sampling(self):
        self.baseline = self.telemetry()
        def sample():
            while not self.stop.wait(60):
                try:
                    self.telemetry()
                    self.check()
                except Exception as exc:
                    self.anomaly = str(exc)
                    self.evidence.event("anomaly", error=self.anomaly, ok=False)
                    return
        if self.args.scenario == "worker-restart":
            return
        self.thread = threading.Thread(target=sample, daemon=True)
        self.thread.start()

    def probe(self, uid):
        return json.loads(self.execute(uid, "import socket; s=socket.socket(socket.AF_UNIX); s.connect('/tmp/aegis-soak.sock'); print(s.recv(4096).decode()); s.close()"))

    def seed(self, uid, size=0):
        nonce = uuid.uuid4().hex
        program = f'''import hashlib,json,os,socket
nonce={nonce!r}
memory=bytearray({size}*1024*1024)
for i in range(0,len(memory),4096): memory[i]=(i//4096)%251
s=socket.socket(socket.AF_UNIX); s.bind('/tmp/aegis-soak.sock'); s.listen(4)
while True:
 c,_=s.accept()
 rss=int(next(x.split()[1] for x in open('/proc/self/status') if x.startswith('VmRSS:')))
 c.sendall(json.dumps(dict(nonce=nonce,pid=os.getpid(),guest_rss_kib=rss,ram_sha256=hashlib.sha256(memory).hexdigest(),file_sha256=hashlib.sha256(open('/workspace/repo/state.txt','rb').read()).hexdigest())).encode()); c.close()
'''
        wrapper = "#!/bin/sh\nexec python3 /tmp/aegis-soak.py >/tmp/aegis-soak.log 2>&1 </dev/null\n"
        bootstrap = f'''from pathlib import Path
import os,time
Path('state.txt').write_text({nonce!r})
Path('/tmp/aegis-soak.py').write_text({program!r})
Path('/tmp/aegis-jobs').mkdir(exist_ok=True)
p=Path('/tmp/aegis-soak-job'); p.write_text({wrapper!r}); p.chmod(0o755); p.rename('/tmp/aegis-jobs/soak.sh')
deadline=time.monotonic()+30
while not Path('/tmp/aegis-soak.sock').exists() and time.monotonic()<deadline: time.sleep(.1)
'''
        self.execute(uid, bootstrap)
        value = self.probe(uid)
        if value["nonce"] != nonce or value["file_sha256"] != hashlib.sha256(nonce.encode()).hexdigest():
            raise RuntimeError("initial nonce/file mismatch")
        self.evidence.event("state_seeded", actor_uid=uid, working_set_mib=size, **value)
        return value

    def verify(self, uid, expected):
        actual = self.probe(uid)
        self.evidence.event("state_verified", actor_uid=uid, **actual)
        if any(actual[k] != expected[k] for k in ("nonce", "pid", "ram_sha256", "file_sha256")):
            raise RuntimeError("restored nonce, PID, memory or file hash changed")
        return actual

    def checkpoint_cycle(self, uid, expected, size, cycle):
        self.check()
        self.telemetry()
        start = time.monotonic()
        suspended = self.request("POST", f"/v1/actors/{uid}/suspend")
        suspend_ms = (time.monotonic() - start) * 1000
        self.check()
        start = time.monotonic()
        restored = self.request("POST", f"/v1/actors/{uid}/restore")
        restore_ms = (time.monotonic() - start) * 1000
        state = self.verify(uid, expected)
        patch = self.request("GET", f"/v1/actors/{uid}/diff", raw=True)
        if expected["nonce"].encode() not in patch:
            raise RuntimeError("diff omitted session nonce")
        metrics = self.telemetry()
        self.evidence.event("checkpoint_cycle", actor_uid=uid, working_set_mib=size, cycle=cycle,
                            suspend_ms=round(suspend_ms, 1), restore_ms=round(restore_ms, 1),
                            checkpoint_bytes=suspended["size_bytes"], suspend=suspended, restore=restored,
                            disk_available_bytes=metrics["disk_available_bytes"], **state)

    def inference_check(self):
        self.check()
        self.request("GET", "/readyz", router=True)
        result = self.request("POST", "/v1/chat/completions", {"model": self.args.model, "messages": [{"role": "user", "content": "Reply with the word ready."}], "stream": False, "n": 1, "max_tokens": 16, "chat_template_kwargs": {"enable_thinking": False}}, router=True)
        if not result.get("choices") or not result["choices"][0].get("message", {}).get("content"):
            raise RuntimeError("inference returned no content")
        uid = self.create()
        nonce = uuid.uuid4().hex
        if self.execute(uid, f"print({nonce!r})").strip() != nonce:
            raise RuntimeError("forwarded session check failed")
        self.destroy(uid)
        self.evidence.event("forwarded_inference_session_check", ok=True, actor_uid=uid)

    def run(self):
        self.open_tunnel()
        self.evidence.event("deployment_provenance", observed=deployment_provenance(self.args.ecs_ssh, self.args.gpu_ssh))
        self.start_sampling()
        if self.args.scenario == "soak":
            start = time.monotonic()
            end = start + self.args.duration_minutes * 60
            next_cycle, next_inference, cycle = start, start, 0
            while time.monotonic() < end:
                self.check()
                if time.monotonic() >= next_inference:
                    self.inference_check()
                    next_inference += 600
                if time.monotonic() >= next_cycle:
                    cycle += 1
                    uid = self.create()
                    state = self.seed(uid)
                    self.checkpoint_cycle(uid, state, 0, cycle)
                    self.destroy(uid)
                    next_cycle += 120
                self.wait(max(0, min(next_cycle, next_inference, end) - time.monotonic()))
        elif self.args.scenario == "workingset":
            for size in (64, 256, 512):
                self.telemetry()
                uid = self.create()
                state = self.seed(uid, size)
                for cycle in range(1, 4):
                    self.checkpoint_cycle(uid, state, size, cycle)
                self.destroy(uid)
        else:
            uid = self.create()
            state = self.seed(uid)
            self.ssh("sudo", "-n", "systemctl", "restart", "aegis-worker", timeout=120)
            # systemctl's simple service can return before the HTTP listener opens.
            ready = r"""import time,urllib.request
for attempt in range(30):
 try:
  with urllib.request.urlopen('http://127.0.0.1:8081/healthz',timeout=1) as response:
   if response.status==200: break
 except OSError as e: print(str(e),flush=True)
 time.sleep(1)
else: raise RuntimeError('worker did not become healthy after restart')
"""
            self.ssh("python3", "-c", ready)
            self.verify(uid, state)
            patch = self.request("GET", f"/v1/actors/{uid}/diff", raw=True)
            if state["nonce"].encode() not in patch:
                raise RuntimeError("diff after Worker restart omitted nonce")
            self.checkpoint_cycle(uid, state, 0, 1)
            self.destroy(uid)
        self.check()

    def close(self):
        errors = []
        self.stop.set()
        if self.thread:
            self.thread.join(70)
            if self.thread.is_alive():
                errors.append("telemetry thread did not stop")
        if self.anomaly:
            errors.append(self.anomaly)
        for uid in sorted(self.sessions):
            try:
                self.destroy(uid)
                self.evidence.event("cleanup", actor_uid=uid, ok=True)
            except (Exception, KeyboardInterrupt) as exc:
                self.evidence.event("cleanup", actor_uid=uid, ok=False, error=str(exc))
                errors.append(f"cleanup {uid}: {exc}")
        if self.baseline and self.tunnel and self.tunnel.poll() is None:
            try:
                # Control uses its unchanged default 60-second manifest GC interval.
                # Waiting 65 seconds crosses at least one full collection interval.
                self.evidence.event("final_gc_wait", seconds=65)
                time.sleep(65)
                final = self.telemetry()
                if final["resources"] != self.baseline["resources"] or len(final["runsc"]) != len(self.baseline["runsc"]):
                    raise RuntimeError("post-GC resources differ from the initial baseline")
            except (Exception, KeyboardInterrupt) as exc:
                self.evidence.event("final_gc_check", ok=False, error=str(exc))
                errors.append(str(exc))
        if self.tunnel:
            if self.tunnel.poll() is not None:
                errors.append(f"SSH forward exited before cleanup completed: {self.tunnel.returncode}")
            if self.tunnel.poll() is None:
                self.tunnel.terminate()
            try:
                self.tunnel.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.tunnel.kill()
                self.tunnel.wait()
            self.tunnel_log.close()
            self.evidence.event("forward_stop", returncode=self.tunnel.returncode)
        return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="scenario", required=True)
    for name in ("soak", "workingset", "worker-restart"):
        p = sub.add_parser(name)
        p.add_argument("--ecs-ssh", default="aegis-ecs")
        p.add_argument("--gpu-ssh", default="gpu-pod")
        p.add_argument("--evidence-dir", type=Path, required=True)
        p.add_argument("--control-port", type=int, default=8080)
        p.add_argument("--router-port", type=int, default=8082)
        p.add_argument("--backend-url", default="http://127.0.0.1:18000")
        p.add_argument("--storage-root", default="/var/lib/aegis")
        p.add_argument("--model", default="aegis-coder")
        p.add_argument("--min-disk-gib", type=float, default=3)
        p.add_argument("--min-ram-mib", type=float, default=1024)
        p.add_argument("--max-service-rss-mib", type=float, default=512)
        p.add_argument("--max-fds", type=int, default=1024)
        p.add_argument("--max-pg-connections", type=int, default=64)
        p.add_argument("--max-marker-mib", type=float, default=64)
        p.add_argument("--ops-retention-seconds", type=float, default=900)
        if name == "soak":
            p.add_argument("--duration-minutes", type=float, default=60)
    args = parser.parse_args()
    if any(value <= 0 for key, value in vars(args).items() if key.startswith(("min_", "max_", "duration_", "ops_retention"))):
        parser.error("duration and guardrail values must be positive")
    evidence = Evidence(args.evidence_dir, {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()})
    runner = Runner(args, evidence)
    error = ""
    try:
        runner.run()
    except (Exception, KeyboardInterrupt) as exc:
        error = f"{type(exc).__name__}: {exc}"
        evidence.event("failure", error=error, ok=False)
    finally:
        try:
            cleanup_errors = runner.close()
        except (Exception, KeyboardInterrupt) as exc:
            cleanup_errors = [f"cleanup interrupted: {exc}"]
            evidence.event("cleanup_failure", error=str(exc), ok=False)
        if cleanup_errors:
            error = " | ".join(filter(None, [error, *cleanup_errors]))
        evidence.finish(error)
    print(f"{'FAIL' if error else 'PASS'} {args.scenario} {args.evidence_dir}" + (f" {error}" if error else ""))
    return 1 if error else 0


if __name__ == "__main__":
    raise SystemExit(main())

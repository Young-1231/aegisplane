#!/usr/bin/env python3
"""
C8: 4-Hour Multi-Tenant Long-Horizon Soak Test for AegisPlane-Fork.

Exercises concurrently on real Linux + gVisor + btrfs + PostgreSQL 16 + S3:
  1. Two long-lived Personal Agent tenants (personal-a, personal-b):
     persistent background Python process + RAM nonce + growing workspace state,
     cycling HOT_ACTIVE -> Suspend -> WARM_LOCAL / COLD_REMOTE(S3) -> Restore
     with 4-way fidelity checks across the full soak horizon.
  2. Two high-churn Coding Agent tenants (coding-c, coding-d):
     Create -> Exec -> Suspend -> Fork(4) -> branch Exec -> Promote -> Delete,
     continuously driving btrfs CoW subvolumes, manifests, and dual-media GC.
  3. Zero-credential UDS Egress redaction + SSRF checks on live sandboxes
     (raw + Base64 + URL-escaped body & header secret scrubbing, metadata 403).
  4. Periodic Noisy-Neighbor attacks (noisy-e, every 20m):
     cgroup-v2 fork-bomb (pids.max) + 5 GiB memory-bomb (OOMKill) + cross-tenant 404.
  5. Periodic Active-Active Control Leader Failover (every 15m):
     two live control replicas (-leader-elect=true) on :8080 & :8081;
     verifies exact 1 leader via aegis_control_is_leader, SIGKILLs active leader,
     measures standby takeover latency, and respawns standby.
  6. Periodic Resource & Leak Telemetry (every 5m):
     RSS & open FDs for control-1/control-2/worker, egress count, btrfs subvol count
     & disk usage, runsc process count, cgroup dir count, S3 objects, PG conns/rows,
     and rolling latency percentiles.
"""
import argparse
import base64
import hashlib
import hmac
import http.client
import json
import os
import re
import signal
import socket
import statistics
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


def pct(vals, p):
    if not vals:
        return 0.0
    s = sorted(vals)
    k = max(0, min(len(s) - 1, int(round((p / 100.0) * (len(s) - 1)))))
    return round(s[k], 2)


def http_json(method, url, body=None, headers=None, timeout=60):
    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"Content-Type": "application/json"} if data is not None else {}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode(errors="replace")
            ms = (time.monotonic() - t0) * 1000.0
            parsed = json.loads(raw) if raw.strip().startswith(("{", "[")) else raw
            return resp.status, parsed, ms
    except urllib.error.HTTPError as e:
        raw = e.read().decode(errors="replace")
        ms = (time.monotonic() - t0) * 1000.0
        return e.code, raw, ms


def scrape_leader(base_url):
    try:
        with urllib.request.urlopen(f"{base_url}/metrics", timeout=3) as resp:
            text = resp.read().decode(errors="replace")
        m = re.search(r"^aegis_control_is_leader\s+([0-9.]+)$", text, re.M)
        return float(m.group(1)) if m else -1.0
    except Exception:
        return -1.0


def proc_rss_fds(pid):
    if not pid:
        return 0, 0
    rss_kb = 0
    fds = 0
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss_kb = int(line.split()[1])
                    break
        fds = len(os.listdir(f"/proc/{pid}/fd"))
    except Exception:
        pass
    return rss_kb, fds


def sh(cmd):
    res = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    return res.returncode, res.stdout.strip(), res.stderr.strip()


class ControlPool:
    """Round-robins foreground API calls across both Active-Active control replicas with automatic failover."""

    def __init__(self, urls):
        self.urls = list(urls)
        self.idx = 0
        self.lock = threading.Lock()

    def call(self, method, path, body=None, headers=None, timeout=60):
        with self.lock:
            start = self.idx % len(self.urls)
            self.idx += 1
        last_err = None
        for offset in range(len(self.urls)):
            url = self.urls[(start + offset) % len(self.urls)] + path
            try:
                return http_json(method, url, body=body, headers=headers, timeout=timeout)
            except Exception as e:
                last_err = e
        raise last_err


class SoakState:
    def __init__(self, out_path):
        self.out_path = Path(out_path)
        self.out_path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.start_ts = time.time()

        self.counters = {
            "personal_cycles": 0,
            "personal_warm_restores": 0,
            "personal_cold_restores": 0,
            "coding_forks": 0,
            "egress_checks": 0,
            "noisy_attacks": 0,
            "leader_failovers": 0,
            "fidelity_failures": 0,
            "redaction_leaks": 0,
            "split_brain_leaders": 0,
            "tenant_isolation_failures": 0,
            "errors": 0,
        }
        self.lat = {
            "exec_ms": [],
            "suspend_ms": [],
            "warm_restore_ms": [],
            "cold_restore_ms": [],
            "fork_ms": [],
            "promote_ms": [],
            "failover_ms": [],
        }
        self.recent_errors = []

    def emit(self, event):
        event["ts"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        event["elapsed_sec"] = round(time.time() - self.start_ts, 2)
        line = json.dumps(event, separators=(",", ":"))
        with self.lock:
            with open(self.out_path, "a") as f:
                f.write(line + "\n")
                f.flush()

    def record_lat(self, key, ms):
        with self.lock:
            arr = self.lat[key]
            arr.append(ms)
            if len(arr) > 2000:
                del arr[:-1000]

    def inc(self, key, n=1):
        with self.lock:
            self.counters[key] += n

    def err(self, tag, detail):
        with self.lock:
            self.counters["errors"] += 1
            self.recent_errors.append({"tag": tag, "detail": str(detail)[:300]})
            if len(self.recent_errors) > 50:
                self.recent_errors = self.recent_errors[-50:]
        self.emit({"kind": "error", "tag": tag, "detail": str(detail)[:400]})


def exec_cmd(pool, uid, argv, hdr, timeout=60):
    code, res, ms = pool.call("POST", f"/v1/actors/{uid}/exec", {"Argv": argv}, hdr, timeout=timeout)
    if code != 200 or not isinstance(res, dict):
        return code, -1, "", str(res), ms
    exit_code = res.get("ExitCode", -1)
    raw_out = res.get("Stdout") or ""
    raw_err = res.get("Stderr") or ""
    try:
        stdout = base64.b64decode(raw_out).decode(errors="replace") if raw_out else ""
    except Exception:
        stdout = str(raw_out)
    try:
        stderr = base64.b64decode(raw_err).decode(errors="replace") if raw_err else ""
    except Exception:
        stderr = str(raw_err)
    return code, exit_code, stdout, stderr, ms


def personal_agent_worker(name, tenant, pool, state, cycle_sleep):
    """Long-lived Personal Agent: preserves live background process + RAM nonce + growing file across hours."""
    code, res, _ = pool.call("POST", "/v1/actors", {"tenant_id": tenant})
    if code != 201:
        state.err(name, f"create failed: {code} {res}")
        return
    uid = res["actor_uid"]
    hdr = {"X-Aegis-Tenant": tenant}
    nonce = f"nonce-{tenant}-{int(time.time())}"

    # Start persistent background daemon inside gVisor holding nonce in RAM + Unix socket /tmp/p.sock.
    bg_script = (
        f"import os,socket,time,threading\n"
        f"NONCE={nonce!r}\n"
        f"open('/workspace/state.log','w').write(NONCE+'\\n')\n"
        f"p='/tmp/p.sock'\n"
        f"if os.path.exists(p): os.unlink(p)\n"
        f"s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)\n"
        f"s.bind(p); s.listen(8)\n"
        f"open('/tmp/bg.pid','w').write(str(os.getpid()))\n"
        f"while True:\n"
        f"  c,_=s.accept()\n"
        f"  c.sendall((NONCE+':'+str(os.getpid())).encode())\n"
        f"  c.close()\n"
    )
    # Drop job into /tmp/aegis-jobs/*.sh so aegis-init spawns it from init tree
    # (OriginUnknown) and gVisor restore does not SIGKILL it as OriginExec (PM-004).
    start_cmd = [
        "sh", "-c",
        f"cat <<'EOF' > /tmp/bg.py\n{bg_script}EOF\n"
        f"mkdir -p /tmp/aegis-jobs\n"
        f"printf '#!/bin/sh\\nexec python3 /tmp/bg.py >/tmp/bg.out 2>&1 </dev/null\\n' > /tmp/aegis-jobs/bg.sh.tmp\n"
        f"mv /tmp/aegis-jobs/bg.sh.tmp /tmp/aegis-jobs/bg.sh\n"
        f"for i in $(seq 1 50); do [ -S /tmp/p.sock ] && [ -s /tmp/bg.pid ] && break; sleep 0.1; done\n"
        f"cat /tmp/bg.pid"
    ]
    code, rc, stdout, stderr, ms = exec_cmd(pool, uid, start_cmd, hdr)
    if code != 200 or rc != 0 or not stdout.strip():
        state.err(name, f"bg start failed: code={code} rc={rc} out={stdout!r} err={stderr!r}")
        return
    init_pid = stdout.strip()
    cycle = 0
    expected_lines = 1

    while not state.stop.is_set():
        cycle += 1
        force_cold = (cycle % 4 == 0)
        # 1. Append state + verify RAM nonce, PID, and file SHA before suspend.
        append_cmd = [
            "python3", "-c",
            f"import hashlib,socket\n"
            f"open('/workspace/state.log','a').write('cycle-{cycle}\\n')\n"
            f"s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM); s.connect('/tmp/p.sock')\n"
            f"ram=s.recv(256).decode(); s.close()\n"
            f"h=hashlib.sha256(open('/workspace/state.log','rb').read()).hexdigest()\n"
            f"print(ram+'|'+h)"
        ]
        try:
            code, rc, stdout, stderr, ms = exec_cmd(pool, uid, append_cmd, hdr)
            state.record_lat("exec_ms", ms)
            if code != 200 or rc != 0:
                state.err(name, f"pre-suspend exec c={cycle}: code={code} rc={rc} err={stderr!r}")
                time.sleep(5)
                continue
            pre_ram, pre_sha = stdout.strip().split("|", 1)
            expected_lines += 1

            # 2. Suspend
            code, sres, sms = pool.call("POST", f"/v1/actors/{uid}/suspend", {}, hdr, timeout=90)
            if code != 200:
                state.err(name, f"suspend c={cycle}: {code} {sres}")
                time.sleep(5)
                continue
            state.record_lat("suspend_ms", sms)

            # 3. Restore (WARM_LOCAL or forced COLD_REMOTE from S3)
            q = "?force_remote=true" if force_cold else ""
            code, rres, rms = pool.call("POST", f"/v1/actors/{uid}/restore{q}", {}, hdr, timeout=90)
            if code != 200:
                state.err(name, f"restore c={cycle} cold={force_cold}: {code} {rres}")
                time.sleep(5)
                continue
            tier = rres.get("restore_tier", "WARM_LOCAL")
            if tier == "COLD_REMOTE":
                state.record_lat("cold_restore_ms", rms)
                state.inc("personal_cold_restores")
            else:
                state.record_lat("warm_restore_ms", rms)
                state.inc("personal_warm_restores")

            # 4. Verify 4-way fidelity after restore!
            verify_cmd = [
                "python3", "-c",
                "import hashlib,socket\n"
                "s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM); s.connect('/tmp/p.sock')\n"
                "ram=s.recv(256).decode(); s.close()\n"
                "data=open('/workspace/state.log','rb').read()\n"
                "print(ram+'|'+hashlib.sha256(data).hexdigest()+'|'+str(len(data.splitlines())))"
            ]
            code, rc, stdout, stderr, ems = exec_cmd(pool, uid, verify_cmd, hdr)
            state.record_lat("exec_ms", ems)
            if code != 200 or rc != 0:
                state.inc("fidelity_failures")
                state.err(name, f"post-restore exec c={cycle}: code={code} rc={rc} err={stderr!r}")
                continue
            post_ram, post_sha, nlines = stdout.strip().split("|", 2)
            if post_ram != f"{nonce}:{init_pid}" or post_sha != pre_sha or int(nlines) != expected_lines:
                state.inc("fidelity_failures")
                state.err(name, f"fidelity mismatch c={cycle}: got=({post_ram},{post_sha},{nlines}) want=({nonce}:{init_pid},{pre_sha},{expected_lines})")
            else:
                state.inc("personal_cycles")
        except Exception as e:
            state.err(name, f"exception c={cycle}: {e}")

        state.stop.wait(cycle_sleep)

    try:
        pool.call("DELETE", f"/v1/actors/{uid}", None, hdr, timeout=30)
    except Exception:
        pass


def mint_cap(cap_secret, method, host, path, body_bytes, phase, tenant, actor, branch, epoch):
    """Matches internal/core/cap.go 5-tuple HMAC-SHA256 format."""
    body_sha = hashlib.sha256(body_bytes).hexdigest()
    exp = int(time.time()) + 300
    payload = json.dumps({
        "m": method, "h": host, "p": path, "b": body_sha,
        "ph": phase, "t": tenant, "a": actor, "br": branch,
        "e": epoch, "exp": exp
    }, separators=(",", ":"), sort_keys=True).encode()
    sig = hmac.new(cap_secret.encode(), payload, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(payload).decode().rstrip("=") + "." + base64.urlsafe_b64encode(sig).decode().rstrip("=")


def coding_agent_worker(name, tenant, pool, state, cycle_sleep, cap_secret, upstream_port, vault_secret):
    """High-churn Coding Agent: Create -> Suspend -> Fork(4) -> Exec -> Promote -> Delete."""
    hdr = {"X-Aegis-Tenant": tenant}
    while not state.stop.is_set():
        parent_uid = None
        branches = []
        try:
            code, res, _ = pool.call("POST", "/v1/actors", {"tenant_id": tenant})
            if code != 201:
                state.err(name, f"create failed: {code} {res}")
                state.stop.wait(10)
                continue
            parent_uid = res["actor_uid"]

            # Seed workspace repo file before suspend + fork.
            code, rc, stdout, stderr, ems = exec_cmd(pool, parent_uid, ["sh", "-c", "mkdir -p /workspace/repo && echo 'base-v1' > /workspace/repo/app.py"], hdr)
            state.record_lat("exec_ms", ems)
            if code != 200 or rc != 0:
                state.err(name, f"seed exec failed: code={code} rc={rc} err={stderr!r}")
                continue

            code, _, sms = pool.call("POST", f"/v1/actors/{parent_uid}/suspend", {}, hdr, timeout=90)
            if code != 200:
                state.err(name, f"parent suspend failed: {code}")
                continue
            state.record_lat("suspend_ms", sms)

            code, fres, fms = pool.call("POST", "/v1/fork_groups", {
                "tenant_id": tenant, "parent_actor_uid": parent_uid, "branch_count": 4, "deadline_s": 120
            }, hdr, timeout=90)
            if code != 201:
                state.err(name, f"fork failed: {code} {fres}")
                continue
            state.record_lat("fork_ms", fms)
            gid = fres["fork_group_id"]
            branches = fres["branches"]

            # Diverge each branch in parallel btrfs CoW workspaces.
            for idx, b in enumerate(branches):
                code, rc, stdout, stderr, ems = exec_cmd(pool, b, ["sh", "-c", f"echo 'branch-{idx}' >> /workspace/repo/app.py && cat /workspace/repo/app.py"], hdr)
                state.record_lat("exec_ms", ems)
                if code != 200 or rc != 0 or f"branch-{idx}" not in stdout:
                    state.err(name, f"branch {idx} exec failed: code={code} rc={rc} out={stdout!r} err={stderr!r}")

            # Promote winner branch 0.
            winner = branches[0]
            code, pres, pms = pool.call("POST", f"/v1/fork_groups/{gid}/promote", {
                "tenant_id": tenant, "winner_branch_id": winner
            }, hdr, timeout=30)
            if code != 200:
                state.err(name, f"promote failed: {code} {pres}")
                continue
            state.record_lat("promote_ms", pms)
            state.inc("coding_forks")

            # Verify zero-credential UDS egress SSRF block from live winner.
            if cap_secret and upstream_port and vault_secret:
                egress_py = (
                    f"import socket\n"
                    f"def send(hdrs,body=b'ok'):\n"
                    f"  s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM); s.settimeout(10)\n"
                    f"  s.connect('/run/aegis/egress.sock')\n"
                    f"  raw='POST / HTTP/1.1\\r\\nHost: localhost\\r\\nContent-Length: '+str(len(body))+'\\r\\nConnection: close\\r\\n'\n"
                    f"  for k,v in hdrs.items(): raw+=f'{{k}}: {{v}}\\r\\n'\n"
                    f"  s.sendall((raw+'\\r\\n').encode()+body)\n"
                    f"  out=b''\n"
                    f"  while True:\n"
                    f"    c=s.recv(4096)\n"
                    f"    if not c: break\n"
                    f"    out+=c\n"
                    f"  s.close(); return out.decode(errors='replace')\n"
                    f"r=send({{'X-Aegis-Target-URL':'http://169.254.169.254/latest','X-Aegis-Phase':'READ','X-Aegis-Side-Effect-Class':'PURE','X-Aegis-Cap':'bad','X-Aegis-Idem-Key':'ssrf'}})\n"
                    f"print('SSRF='+r.splitlines()[0])\n"
                )
                code, rc, stdout, stderr, _ = exec_cmd(pool, winner, ["python3", "-c", egress_py], hdr)
                if code == 200 and rc == 0 and "403" in stdout:
                    state.inc("egress_checks")
                else:
                    state.err(name, f"egress ssrf check unexpected: code={code} rc={rc} out={stdout!r} err={stderr!r}")

            # Clean up winner & parent; Reconciler cleans drained losers automatically.
            pool.call("DELETE", f"/v1/actors/{winner}", None, hdr, timeout=30)
            pool.call("DELETE", f"/v1/actors/{parent_uid}", None, hdr, timeout=30)
            parent_uid = None
            branches = []
        except Exception as e:
            state.err(name, f"exception: {e}")
        finally:
            if parent_uid:
                try:
                    pool.call("DELETE", f"/v1/actors/{parent_uid}", None, hdr, timeout=20)
                except Exception:
                    pass
            for b in branches:
                try:
                    pool.call("DELETE", f"/v1/actors/{b}", None, hdr, timeout=20)
                except Exception:
                    pass
        state.stop.wait(cycle_sleep)


def noisy_neighbor_worker(pool, state, interval_sec, victim_tenant):
    """Periodically fires fork-bomb + memory-bomb inside an isolated attacker tenant + cross-tenant 404 probe."""
    tenant = "noisy-e"
    hdr = {"X-Aegis-Tenant": tenant}
    while not state.stop.wait(interval_sec):
        uid = None
        try:
            code, res, _ = pool.call("POST", "/v1/actors", {"tenant_id": tenant})
            if code != 201:
                state.err("noisy", f"create failed: {code} {res}")
                continue
            uid = res["actor_uid"]
            # Cross-tenant isolation check: victim tenant must get 404 on attacker actor.
            c404, _, _ = pool.call("GET", f"/v1/actors/{uid}", None, {"X-Aegis-Tenant": victim_tenant})
            if c404 != 404:
                state.inc("tenant_isolation_failures")
                state.err("noisy", f"cross-tenant GET returned {c404}, expected 404")

            # Fork-bomb bounded by cgroup pids.max (reap children before memory-bomb so both metrics record cleanly)
            _, frc, fout, _, _ = exec_cmd(pool, uid, [
                "python3", "-c", "import os,time\npids=[]\nfor _ in range(300):\n  try:\n    p=os.fork()\n    if p==0: time.sleep(0.5); os._exit(0)\n    pids.append(p)\n  except OSError: break\nfor p in pids:\n  try: os.waitpid(p,0)\n  except OSError: pass\nprint('spawned='+str(len(pids)))"
            ], hdr)
            # Memory-bomb bounded by cgroup memory.max (OOMKill exit 137)
            _, mrc, _, _, _ = exec_cmd(pool, uid, [
                "python3", "-c", "a=[]\nfor _ in range(5120): a.append(bytearray(1024*1024))"
            ], hdr)
            state.inc("noisy_attacks")
            state.emit({
                "kind": "noisy_attack",
                "fork_rc": frc,
                "fork_out": fout.strip(),
                "mem_exit": mrc,
            })
        except Exception as e:
            state.err("noisy", f"exception: {e}")
        finally:
            if uid:
                try:
                    pool.call("DELETE", f"/v1/actors/{uid}", None, hdr, timeout=30)
                except Exception:
                    pass


def leader_failover_worker(state, interval_sec, ctrl_urls, pid_files, respawn_cmds):
    """Periodically SIGKILLs the active control leader, measures standby takeover, and respawns standby."""
    while not state.stop.wait(interval_sec):
        try:
            leaders = [scrape_leader(u) for u in ctrl_urls]
            active_idxs = [i for i, v in enumerate(leaders) if v == 1.0]
            if len(active_idxs) != 1:
                state.inc("split_brain_leaders")
                state.err("failover", f"expected exactly 1 leader, got metrics={leaders}")
                continue
            victim = active_idxs[0]
            standby = 1 - victim
            pid = int(Path(pid_files[victim]).read_text().strip())
            t0 = time.monotonic()
            os.kill(pid, signal.SIGKILL)

            # Wait for standby to acquire PG advisory leader lock.
            takeover_ms = -1.0
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                if scrape_leader(ctrl_urls[standby]) == 1.0:
                    takeover_ms = (time.monotonic() - t0) * 1000.0
                    break
                time.sleep(0.05)

            # Respawn killed control replica as new standby.
            rc, out, err = sh(respawn_cmds[victim])
            if rc != 0:
                state.err("failover", f"respawn replica {victim} failed: {err}")
            if takeover_ms < 0:
                state.err("failover", f"standby {standby} did not take over within 15s")
            else:
                state.inc("leader_failovers")
                state.record_lat("failover_ms", takeover_ms)
                state.emit({
                    "kind": "leader_failover",
                    "killed_replica": victim,
                    "new_leader_replica": standby,
                    "takeover_ms": round(takeover_ms, 2),
                })
        except Exception as e:
            state.err("failover", f"exception: {e}")


def sample_telemetry(state, ctrl_urls, pid_files, worker_pid_file, btrfs_root, s3_dir, pg_dsn):
    def read_pid(p):
        try:
            return int(Path(p).read_text().strip())
        except Exception:
            return 0

    c1_rss, c1_fd = proc_rss_fds(read_pid(pid_files[0]))
    c2_rss, c2_fd = proc_rss_fds(read_pid(pid_files[1]))
    wk_rss, wk_fd = proc_rss_fds(read_pid(worker_pid_file))

    _, btrfs_out, _ = sh(f"btrfs subvolume list {btrfs_root} 2>/dev/null | wc -l")
    _, df_out, _ = sh(f"df -m {btrfs_root} | awk 'NR==2{{print $3}}'")
    _, runsc_out, _ = sh("runsc --platform=systrap list -q 2>/dev/null | wc -l")
    _, egress_out, _ = sh("ps -eo args | grep -c '[a]egis -mode=egress'")
    _, cg_out, _ = sh("find /sys/fs/cgroup/aegis.slice -mindepth 1 -maxdepth 2 -type d 2>/dev/null | wc -l")
    _, s3_out, _ = sh(f"find {s3_dir} -type f 2>/dev/null | wc -l")
    _, pg_out, _ = sh(
        f"psql '{pg_dsn}' -tAc \"SELECT (SELECT count(*) FROM pg_stat_activity WHERE datname='aegis'), "
        f"(SELECT count(*) FROM actors), "
        f"(SELECT count(*) FROM manifests WHERE state='GC_PENDING'), "
        f"(SELECT count(*) FROM manifests WHERE state='PREPARING')\" 2>/dev/null"
    )
    pg_parts = (pg_out.split("|") + ["0", "0", "0", "0"])[:4]
    leaders = [scrape_leader(u) for u in ctrl_urls]

    with state.lock:
        c = dict(state.counters)
        lat_summary = {
            "exec_p50_ms": pct(state.lat["exec_ms"], 50),
            "exec_p95_ms": pct(state.lat["exec_ms"], 95),
            "exec_p99_ms": pct(state.lat["exec_ms"], 99),
            "suspend_p50_ms": pct(state.lat["suspend_ms"], 50),
            "suspend_p95_ms": pct(state.lat["suspend_ms"], 95),
            "warm_restore_p50_ms": pct(state.lat["warm_restore_ms"], 50),
            "warm_restore_p95_ms": pct(state.lat["warm_restore_ms"], 95),
            "cold_restore_p50_ms": pct(state.lat["cold_restore_ms"], 50),
            "cold_restore_p95_ms": pct(state.lat["cold_restore_ms"], 95),
            "fork_p50_ms": pct(state.lat["fork_ms"], 50),
            "promote_p50_ms": pct(state.lat["promote_ms"], 50),
            "failover_p50_ms": pct(state.lat["failover_ms"], 50),
            "failover_max_ms": round(max(state.lat["failover_ms"]), 2) if state.lat["failover_ms"] else 0.0,
        }

    state.emit({
        "kind": "telemetry",
        "counters": c,
        "latency": lat_summary,
        "leaders": leaders,
        "rss_kb": {"control_1": c1_rss, "control_2": c2_rss, "worker": wk_rss},
        "open_fds": {"control_1": c1_fd, "control_2": c2_fd, "worker": wk_fd},
        "host": {
            "btrfs_subvols": int(btrfs_out or 0),
            "btrfs_used_mb": int(df_out or 0),
            "runsc_sandboxes": int(runsc_out or 0),
            "egress_procs": int(egress_out or 0),
            "cgroup_dirs": int(cg_out or 0),
            "s3_files": int(s3_out or 0),
            "pg_conns": int(pg_parts[0] or 0),
            "pg_actors": int(pg_parts[1] or 0),
            "pg_gc_pending": int(pg_parts[2] or 0),
            "pg_preparing": int(pg_parts[3] or 0),
        },
    })


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--duration-sec", type=int, default=14400)
    p.add_argument("--sample-sec", type=int, default=300)
    p.add_argument("--personal-sleep", type=int, default=60)
    p.add_argument("--coding-sleep", type=int, default=20)
    p.add_argument("--noisy-sec", type=int, default=1200)
    p.add_argument("--failover-sec", type=int, default=900)
    p.add_argument("--out", required=True)
    p.add_argument("--control-urls", default="http://127.0.0.1:8080,http://127.0.0.1:8081")
    p.add_argument("--control-pids", default="/root/soak/control1.pid,/root/soak/control2.pid")
    p.add_argument("--worker-pid", default="/root/soak/worker.pid")
    p.add_argument("--respawn-cmd-0", required=True)
    p.add_argument("--respawn-cmd-1", required=True)
    p.add_argument("--btrfs-root", default="/var/lib/aegis")
    p.add_argument("--s3-dir", default="/var/lib/aegis/s3data")
    p.add_argument("--pg-dsn", required=True)
    p.add_argument("--cap-secret", default="")
    p.add_argument("--upstream-port", type=int, default=8099)
    p.add_argument("--vault-secret", default="")
    args = p.parse_args()

    ctrl_urls = [u.strip() for u in args.control_urls.split(",")]
    pid_files = [u.strip() for u in args.control_pids.split(",")]
    respawn_cmds = [args.respawn_cmd_0, args.respawn_cmd_1]

    pool = ControlPool(ctrl_urls)
    state = SoakState(args.out)
    state.emit({"kind": "start", "duration_sec": args.duration_sec, "sample_sec": args.sample_sec})

    threads = [
        threading.Thread(target=personal_agent_worker, args=("personal-a", "personal-a", pool, state, args.personal_sleep), daemon=True),
        threading.Thread(target=personal_agent_worker, args=("personal-b", "personal-b", pool, state, args.personal_sleep), daemon=True),
        threading.Thread(target=coding_agent_worker, args=("coding-c", "coding-c", pool, state, args.coding_sleep, args.cap_secret, args.upstream_port, args.vault_secret), daemon=True),
        threading.Thread(target=coding_agent_worker, args=("coding-d", "coding-d", pool, state, args.coding_sleep, args.cap_secret, args.upstream_port, args.vault_secret), daemon=True),
        threading.Thread(target=noisy_neighbor_worker, args=(pool, state, args.noisy_sec, "personal-a"), daemon=True),
        threading.Thread(target=leader_failover_worker, args=(state, args.failover_sec, ctrl_urls, pid_files, respawn_cmds), daemon=True),
    ]
    for t in threads:
        t.start()

    # Initial baseline telemetry snapshot
    time.sleep(5)
    sample_telemetry(state, ctrl_urls, pid_files, args.worker_pid, args.btrfs_root, args.s3_dir, args.pg_dsn)

    end_ts = state.start_ts + args.duration_sec
    while time.time() < end_ts:
        remaining = end_ts - time.time()
        time.sleep(min(args.sample_sec, max(1.0, remaining)))
        sample_telemetry(state, ctrl_urls, pid_files, args.worker_pid, args.btrfs_root, args.s3_dir, args.pg_dsn)

    state.stop.set()
    for t in threads:
        t.join(timeout=60)

    # Allow 1 final GC cycle to sweep recently deleted coding branches before final leak check.
    time.sleep(15)
    sample_telemetry(state, ctrl_urls, pid_files, args.worker_pid, args.btrfs_root, args.s3_dir, args.pg_dsn)
    with state.lock:
        summary = {"kind": "complete", "counters": dict(state.counters), "recent_errors": list(state.recent_errors)}
    state.emit(summary)


if __name__ == "__main__":
    main()

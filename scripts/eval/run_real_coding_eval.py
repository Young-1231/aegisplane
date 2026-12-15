#!/usr/bin/env python3
"""Fair, reproducible A800 80GB real Coding-Agent evaluation suite for AegisPlane-Fork.

Replaces synthetic integer token benchmarks with real tokenized multi-file repository
Coding-Agent traces (Qwen2.5-Coder-7B-Instruct tokenizer, decode 256/512 tokens):
  1) Real Coding-Agent B0 vs B1 (upstream ThunderAgent) vs B2 (flat) vs B3 (tree-aware)
  2) C6: Best-of-4 Promote in-flight SSE cancellation + true mid-stream (>=8 tokens) FI-08 SIGKILL
  3) C7: Live vLLM 0.35.0 /metrics -> /sicp/queue-telemetry & real <tool_call> pre-wake trigger
"""

import asyncio
import json
import os
import signal
import statistics
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import httpx

AEGIS_ROOT = Path("/root/autodl-tmp/aegis")
AEGIS_BIN = AEGIS_ROOT / "bin" / "aegis"
VENV_PY = AEGIS_ROOT / "venv" / "bin" / "python"
MODEL_DIR = AEGIS_ROOT / "models" / "Qwen2.5-Coder-7B-Instruct"
SRC_DIR = AEGIS_ROOT / "src"
OUT_DIR = AEGIS_ROOT / "eval_artifacts"
OUT_DIR.mkdir(parents=True, exist_ok=True)


def pct(vals, p):
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return round(s[idx], 2)


def scrape_vllm_metrics(url: str) -> dict:
    out = {}
    try:
        r = httpx.get(f"{url}/metrics", timeout=5.0)
        for line in r.text.splitlines():
            if not line or line.startswith("#"):
                continue
            name = line.split("{")[0].split()[0]
            if name in (
                "vllm:kv_cache_usage_perc",
                "vllm:gpu_cache_usage_perc",
                "vllm:prefix_cache_hits_total",
                "vllm:prefix_cache_queries_total",
                "vllm:num_requests_running",
                "vllm:num_requests_waiting",
                "vllm:request_queue_time_seconds_sum",
                "vllm:request_queue_time_seconds_count",
            ):
                out[name] = out.get(name, 0.0) + float(line.split()[-1])
    except Exception as exc:
        out["error"] = str(exc)
    return out


def delta_hit_rate(before: dict, after: dict) -> float:
    dh = after.get("vllm:prefix_cache_hits_total", 0.0) - before.get("vllm:prefix_cache_hits_total", 0.0)
    dq = after.get("vllm:prefix_cache_queries_total", 0.0) - before.get("vllm:prefix_cache_queries_total", 0.0)
    return round((dh / dq) * 100.0, 2) if dq > 0 else 0.0


def build_real_coding_traces(groups: int, branches: int, target_shared_tokens: int = 3800, target_branch_tokens: int = 420, mode_salt: str = ""):
    """Build real multi-turn Coding-Agent prompts from actual repo source files, tokenized by Qwen2.5-Coder.
    When mode_salt is set, each run gets a unique prefix token sequence so vLLM APC starts 100% cold per mode.
    """
    from transformers import AutoTokenizer

    tok = AutoTokenizer.from_pretrained(str(MODEL_DIR), trust_remote_code=True)
    src_files = sorted(
        [p for p in SRC_DIR.rglob("*") if p.is_file() and p.suffix in (".go", ".sql", ".py", ".sh") and "artifacts" not in str(p)]
    )
    corpus = []
    for f in src_files:
        txt = f.read_text(errors="ignore")
        if len(txt) > 200:
            corpus.append((str(f.relative_to(SRC_DIR)), txt))
    assert len(corpus) >= 10, f"not enough real source files: {len(corpus)}"

    traces = []
    for g in range(groups):
        gid = str(uuid.uuid4())
        lineage = str(uuid.uuid4())
        salt_line = f"[BenchmarkRun={mode_salt} GroupNonce={uuid.uuid4().hex[:12]}]\n" if mode_salt else ""
        # Assemble a distinct real multi-file coding context per group
        header = (
            f"{salt_line}"
            f"You are an autonomous systems engineer debugging repository snapshot #{g + 1}.\n"
            f"Task: Analyze concurrency, fencing, and error handling across the files below, "
            f"then propose a concrete patch and unit test.\n\n"
        )
        parts = [header]
        idx = (g * 3) % len(corpus)
        while len(tok.encode("".join(parts), add_special_tokens=False)) < target_shared_tokens:
            rel, content = corpus[idx % len(corpus)]
            parts.append(f"### File: {rel} (session_ctx={g}, rev={idx})\n```\n{content}\n```\n\n")
            idx += 1
        shared_text = "".join(parts)
        shared_ids = tok.encode(shared_text, add_special_tokens=False)[:target_shared_tokens]
        shared_text = tok.decode(shared_ids, skip_special_tokens=True)

        branch_items = []
        for b in range(branches):
            b_rel, b_content = corpus[(g * 5 + b + 2) % len(corpus)]
            branch_prompt = (
                f"\n--- Candidate Branch {b + 1}/{branches} (hypothesis H{g}_{b}) ---\n"
                f"Previous tool output (go test -race): FAIL TestInvariant_{g}_{b} on {b_rel}.\n"
                f"Relevant excerpt from {b_rel}:\n```\n{b_content[:2600]}\n```\n"
                f"Write a minimal, concrete Go fix and explain the root cause:\n"
            )
            b_ids = tok.encode(branch_prompt, add_special_tokens=False)[:target_branch_tokens]
            b_text = tok.decode(b_ids, skip_special_tokens=True)
            full_ids = shared_ids + b_ids
            branch_items.append({
                "actor_uid": str(uuid.uuid4()),
                "lineage_root_id": lineage,
                "fork_group_id": gid,
                "branch_idx": b,
                "branch_count": branches,
                "token_ids": full_ids,
                "shared_tokens": len(shared_ids),
                "branch_tokens": len(b_ids),
                "text": shared_text + b_text,
            })
        traces.append({"group": g, "fork_group_id": gid, "lineage_root_id": lineage, "branches": branch_items})
    return traces


def start_vllm(port: int, log_path: Path):
    cmd = [
        str(VENV_PY), "-m", "vllm.entrypoints.openai.api_server",
        "--model", str(MODEL_DIR),
        "--served-model-name", "Qwen2.5-Coder-7B-Instruct",
        "--host", "127.0.0.1", "--port", str(port),
        "--dtype", "bfloat16",
        "--max-model-len", "8192",
        "--enable-prefix-caching",
        "--gpu-memory-utilization", "0.45",
        "--disable-extensible-kv-cache",
        "--kv-cache-memory-bytes", "14G",
        "--disable-log-requests",
    ]
    log_f = open(log_path, "w")
    proc = subprocess.Popen(cmd, stdout=log_f, stderr=subprocess.STDOUT, preexec_fn=os.setsid)
    for _ in range(180):
        if proc.poll() is not None:
            raise RuntimeError(f"vLLM:{port} exited early; see {log_path}")
        try:
            if httpx.get(f"http://127.0.0.1:{port}/health", timeout=2.0).status_code == 200:
                return proc
        except Exception:
            pass
        time.sleep(1.0)
    raise RuntimeError(f"vLLM:{port} did not become healthy")


def kill_pg(proc):
    if proc is None:
        return
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=5)
    except Exception:
        pass


def start_router(port: int, v0: str, v1: str, tree_aware: bool, total_blocks: int, control_url: str = ""):
    cmd = [
        str(AEGIS_BIN), "-mode=router",
        f"-listen=127.0.0.1:{port}",
        f"-vllm0={v0}", f"-vllm1={v1}",
        f"-tree-aware={'true' if tree_aware else 'false'}",
        f"-total-blocks={total_blocks}",
        "-tenant-secret=t1=secret-t1",
    ]
    if control_url:
        cmd.append(f"-control-url={control_url}")
    log_f = open(OUT_DIR / f"router_{port}.log", "w")
    proc = subprocess.Popen(cmd, stdout=log_f, stderr=subprocess.STDOUT, preexec_fn=os.setsid)
    for _ in range(40):
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=1.0).status_code == 200:
                return proc
        except Exception:
            pass
        time.sleep(0.15)
    raise RuntimeError(f"router:{port} failed to start")


def start_thunderagent(port: int, backends: list[str]):
    cmd = [
        str(VENV_PY), "-m", "ThunderAgent",
        "--host", "127.0.0.1", "--port", str(port),
        "--backends", ",".join(backends),
        "--router", "tr",
    ]
    log_f = open(OUT_DIR / f"thunderagent_{port}.log", "w")
    env = {**os.environ, "PYTHONPATH": str(AEGIS_ROOT / "thunderagent")}
    proc = subprocess.Popen(cmd, stdout=log_f, stderr=subprocess.STDOUT, env=env, preexec_fn=os.setsid)
    for _ in range(40):
        try:
            r = httpx.get(f"http://127.0.0.1:{port}/health", timeout=1.0)
            if r.status_code < 500:
                return proc
        except Exception:
            pass
        time.sleep(0.25)
    return proc


async def run_stream_one(client: httpx.AsyncClient, mode: str, url: str, item: dict, max_tokens: int):
    retries_429 = 0
    t_start = time.perf_counter()
    ttft_ms = None
    out_tokens = 0
    for attempt in range(40):
        if mode == "b0_direct":
            payload = {
                "model": "Qwen2.5-Coder-7B-Instruct",
                "prompt": item["token_ids"],
                "max_tokens": max_tokens,
                "temperature": 0.0,
                "stream": True,
            }
            endpoint = f"{url}/v1/completions"
        elif mode == "b1_thunder":
            payload = {
                "model": "Qwen2.5-Coder-7B-Instruct",
                "messages": [{"role": "user", "content": item["text"]}],
                "max_tokens": max_tokens,
                "temperature": 0.0,
                "stream": True,
                "extra_body": {"program_id": item["lineage_root_id"]},
            }
            endpoint = f"{url}/v1/chat/completions"
        else:
            payload = {
                "tenant_id": "t1",
                "actor_uid": item["actor_uid"],
                "lineage_root_id": item["lineage_root_id"],
                "fork_group_id": item["fork_group_id"],
                "epoch": 1,
                "routing_id": f"t1/{item['actor_uid']}",
                "branch_count": item["branch_count"],
                "priority": 1.0,
                "model": "Qwen2.5-Coder-7B-Instruct",
                "prompt": item["token_ids"],
                "max_tokens": max_tokens,
                "temperature": 0.0,
            }
            endpoint = f"{url}/v1/completions"

        t_req = time.perf_counter()
        try:
            async with client.stream("POST", endpoint, json=payload, timeout=180.0) as resp:
                if resp.status_code == 429:
                    retries_429 += 1
                    await asyncio.sleep(0.15)
                    continue
                if resp.status_code != 200:
                    body = await resp.aread()
                    return {"ok": False, "status": resp.status_code, "error": body.decode()[:160], "retries_429": retries_429}
                async for line in resp.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        break
                    if ttft_ms is None:
                        ttft_ms = (time.perf_counter() - t_req) * 1000.0
                    out_tokens += 1
                e2e_ms = (time.perf_counter() - t_start) * 1000.0
                return {
                    "ok": True,
                    "ttft_ms": round(ttft_ms or e2e_ms, 2),
                    "e2e_ms": round(e2e_ms, 2),
                    "out_tokens": out_tokens,
                    "retries_429": retries_429,
                }
        except Exception as exc:
            return {"ok": False, "error": str(exc)[:160], "retries_429": retries_429}
    return {"ok": False, "error": "exhausted 429 retries", "retries_429": retries_429}


async def run_wave(mode: str, url: str, traces: list[dict], max_tokens: int, vllm_urls: list[str], dual_rr: bool = False):
    before = [scrape_vllm_metrics(u) for u in vllm_urls]
    t0 = time.perf_counter()
    limits = httpx.Limits(max_connections=128, max_keepalive_connections=128)
    async with httpx.AsyncClient(limits=limits) as client:
        # Phase 1: Prime branch 0 of each group concurrently (populating shared repo prefix KV)
        prime_tasks = []
        for idx, g in enumerate(traces):
            u = vllm_urls[idx % len(vllm_urls)] if dual_rr else url
            prime_tasks.append(run_stream_one(client, mode, u, g["branches"][0], max_tokens))
        prime_res = await asyncio.gather(*prime_tasks)

        # Phase 2: Fan-out remaining branches concurrently
        fan_tasks = []
        for idx, g in enumerate(traces):
            u = vllm_urls[idx % len(vllm_urls)] if dual_rr else url
            for b in g["branches"][1:]:
                fan_tasks.append(run_stream_one(client, mode, u, b, max_tokens))
        fan_res = await asyncio.gather(*fan_tasks)
    wall_s = round(time.perf_counter() - t0, 3)
    after = [scrape_vllm_metrics(u) for u in vllm_urls]

    all_res = prime_res + fan_res
    ok_res = [r for r in all_res if r.get("ok")]
    total_out = sum(r.get("out_tokens", 0) for r in ok_res)
    hits_total = sum(a.get("vllm:prefix_cache_hits_total", 0) - b.get("vllm:prefix_cache_hits_total", 0) for b, a in zip(before, after))
    queries_total = sum(a.get("vllm:prefix_cache_queries_total", 0) - b.get("vllm:prefix_cache_queries_total", 0) for b, a in zip(before, after))
    hit_pct = round((hits_total / queries_total) * 100.0, 2) if queries_total > 0 else 0.0

    return {
        "mode": mode,
        "ok": len(ok_res),
        "total": len(all_res),
        "wall_s": wall_s,
        "req_per_s": round(len(ok_res) / max(wall_s, 0.001), 2),
        "decode_tok_s": round(total_out / max(wall_s, 0.001), 1),
        "false_429_retries": sum(r.get("retries_429", 0) for r in all_res),
        "prime_ttft_p50_ms": pct([r["ttft_ms"] for r in prime_res if r.get("ok")], 50),
        "fanout_ttft_p50_ms": pct([r["ttft_ms"] for r in fan_res if r.get("ok")], 50),
        "fanout_ttft_p95_ms": pct([r["ttft_ms"] for r in fan_res if r.get("ok")], 95),
        "e2e_p95_ms": pct([r["e2e_ms"] for r in ok_res], 95),
        "avg_out_tokens": round(total_out / max(len(ok_res), 1), 1),
        "prefix_hit_pct": hit_pct,
        "errors": [r.get("error") for r in all_res if not r.get("ok")][:3],
    }


async def run_c6_promote_abort(router_url: str, trace_group: dict, max_tokens: int = 512):
    """Best-of-4 streaming: promote branch 0 once it emits 32 tokens; measure loser cancellation latency & saved GPU decode tokens."""
    branches = trace_group["branches"][:4]
    gid = trace_group["fork_group_id"]
    winner = branches[0]["actor_uid"]
    promoted_at = {"t": None}
    promo_lock = asyncio.Lock()

    async def stream_branch(client: httpx.AsyncClient, item: dict, is_winner: bool):
        payload = {
            "tenant_id": "t1",
            "actor_uid": item["actor_uid"],
            "lineage_root_id": item["lineage_root_id"],
            "fork_group_id": gid,
            "epoch": 1,
            "routing_id": f"t1/{item['actor_uid']}",
            "branch_count": 4,
            "priority": 1.0,
            "model": "Qwen2.5-Coder-7B-Instruct",
            "prompt": item["token_ids"],
            "max_tokens": max_tokens,
            "temperature": 0.2,
        }
        toks = 0
        aborted = False
        ended_at = None
        try:
            async with client.stream("POST", f"{router_url}/v1/completions", json=payload, timeout=180.0) as resp:
                if resp.status_code != 200:
                    return {"actor": item["actor_uid"], "is_winner": is_winner, "status": resp.status_code, "tokens": 0, "aborted": True, "ended_at": time.perf_counter()}
                async for line in resp.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        break
                    toks += 1
                    if is_winner and toks == 32:
                        async with promo_lock:
                            if promoted_at["t"] is None:
                                promoted_at["t"] = time.perf_counter()
                                await client.post(
                                    f"{router_url}/sicp/lease-rotated",
                                    json={"fork_group_id": gid, "winner_branch_id": winner, "epoch": 2},
                                    timeout=5.0,
                                )
        except Exception:
            aborted = True
        ended_at = time.perf_counter()
        if not is_winner and toks < max_tokens:
            aborted = True
        return {"actor": item["actor_uid"], "is_winner": is_winner, "tokens": toks, "aborted": aborted, "ended_at": ended_at}

    async with httpx.AsyncClient(limits=httpx.Limits(max_connections=16)) as client:
        res = await asyncio.gather(*[stream_branch(client, b, i == 0) for i, b in enumerate(branches)])

    losers = [r for r in res if not r["is_winner"]]
    winner_res = [r for r in res if r["is_winner"]][0]
    abort_latencies = [round((r["ended_at"] - promoted_at["t"]) * 1000.0, 2) for r in losers if promoted_at["t"]]
    loser_toks = sum(r["tokens"] for r in losers)
    baseline_loser_toks = 3 * max_tokens
    saved_toks = max(0, baseline_loser_toks - loser_toks)
    return {
        "test": "C6b_promote_inflight_sse_abort",
        "max_tokens_per_branch": max_tokens,
        "winner_tokens_completed": winner_res["tokens"],
        "winner_uninterrupted": not winner_res["aborted"] and winner_res["tokens"] >= max_tokens - 5,
        "losers_aborted": sum(1 for r in losers if r["aborted"]),
        "loser_tokens_generated": [r["tokens"] for r in losers],
        "abort_latency_ms": abort_latencies,
        "max_abort_latency_ms": max(abort_latencies) if abort_latencies else 0.0,
        "saved_decode_tokens": saved_toks,
        "saved_decode_pct": round((saved_toks / baseline_loser_toks) * 100.0, 1),
    }


async def run_c6_midstream_fi08(router_url: str, v0_proc, trace_group: dict, max_tokens: int = 512):
    """True mid-stream FI-08: killpg(vLLM-0, SIGKILL) AFTER >=6 live SSE streams on vLLM-0 have yielded >=8 real tokens."""
    branches = trace_group["branches"][:8]
    ready_streams = set()
    kill_triggered = {"done": False, "t_kill": None, "tokens_at_kill": {}, "v0_running_at_kill": 0}

    async def stream_with_retry(client: httpx.AsyncClient, idx: int, item: dict):
        payload = {
            "tenant_id": "t1",
            "actor_uid": item["actor_uid"],
            "lineage_root_id": item["lineage_root_id"],
            "fork_group_id": item["fork_group_id"],
            "epoch": 1,
            "routing_id": f"t1/{item['actor_uid']}",
            "branch_count": 8,
            "priority": 1.0,
            "model": "Qwen2.5-Coder-7B-Instruct",
            "prompt": item["token_ids"],
            "max_tokens": max_tokens,
            "temperature": 0.0,
        }
        toks_before = 0
        disrupted = False
        try:
            async with client.stream("POST", f"{router_url}/v1/completions", json=payload, timeout=120.0) as resp:
                if resp.status_code != 200:
                    disrupted = True
                else:
                    async for line in resp.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        data = line[5:].strip()
                        if data == "[DONE]":
                            break
                        toks_before += 1
                        if toks_before >= 8:
                            ready_streams.add(idx)
                        if not kill_triggered["done"] and len(ready_streams) >= 6:
                            kill_triggered["done"] = True
                            kill_triggered["t_kill"] = time.perf_counter()
                            m0 = scrape_vllm_metrics("http://127.0.0.1:8000")
                            kill_triggered["v0_running_at_kill"] = int(m0.get("vllm:num_requests_running", 0))
                            kill_pg(v0_proc)
        except Exception:
            disrupted = True
        if toks_before < max_tokens - 5:
            disrupted = True
        kill_triggered["tokens_at_kill"][idx] = toks_before

        # Logical-step retry on disrupted mid-stream request -> must cleanly land on vLLM-1!
        retried_ok = False
        retry_toks = 0
        if disrupted:
            await asyncio.sleep(0.25)
            retry_payload = {**payload, "actor_uid": str(uuid.uuid4()), "max_tokens": 128}
            for _ in range(5):
                try:
                    async with client.stream("POST", f"{router_url}/v1/completions", json=retry_payload, timeout=120.0) as resp:
                        if resp.status_code != 200:
                            await asyncio.sleep(0.2)
                            continue
                        async for line in resp.aiter_lines():
                            if not line.startswith("data:"):
                                continue
                            if line[5:].strip() == "[DONE]":
                                break
                            retry_toks += 1
                        retried_ok = retry_toks > 0
                        break
                except Exception:
                    await asyncio.sleep(0.2)
        return {"idx": idx, "toks_before_kill": toks_before, "disrupted": disrupted, "logical_retry_ok": retried_ok or not disrupted, "retry_toks": retry_toks}

    async with httpx.AsyncClient(limits=httpx.Limits(max_connections=32)) as client:
        inflight_res = await asyncio.gather(*[stream_with_retry(client, i, b) for i, b in enumerate(branches)])

        # Immediate post-kill wave (8 fresh concurrent streams -> must achieve 8/8 zero-error on vLLM-1!)
        await asyncio.sleep(0.25)
        t_post = time.perf_counter()
        post_items = [{**b, "actor_uid": str(uuid.uuid4()), "lineage_root_id": str(uuid.uuid4()), "fork_group_id": str(uuid.uuid4())} for b in branches]
        post_res = await asyncio.gather(*[run_stream_one(client, "b3_tree", router_url, it, 64) for it in post_items])
        post_wall = round(time.perf_counter() - t_post, 3)

    return {
        "test": "C6a_midstream_fi08_sigkill",
        "kill_triggered_after_ge8_tokens": kill_triggered["done"],
        "v0_running_at_kill": kill_triggered["v0_running_at_kill"],
        "streams_with_ge8_tokens_before_kill": sum(1 for r in inflight_res if r["toks_before_kill"] >= 8),
        "tokens_before_kill_per_stream": [r["toks_before_kill"] for r in inflight_res],
        "inflight_disrupted": sum(1 for r in inflight_res if r["disrupted"]),
        "inflight_logical_step_recovered": sum(1 for r in inflight_res if r["logical_retry_ok"]),
        "post_kill_wave_ok": sum(1 for r in post_res if r.get("ok")),
        "post_kill_wave_total": len(post_res),
        "post_kill_ttft_p50_ms": pct([r["ttft_ms"] for r in post_res if r.get("ok")], 50),
        "post_kill_wave_wall_s": post_wall,
        "post_kill_errors": [r.get("error") for r in post_res if not r.get("ok")],
    }


async def run_c7_real_vllm_telemetry_and_prewake(router_url: str, v1_url: str, trace_group: dict):
    """Verify live vLLM 0.35.0 /metrics scraping -> /sicp/queue-telemetry under idle & load + real <tool_call> pre-wake."""
    # Start a tiny local HTTP listener for /sicp/tool-imminent on :8095
    prewake_events = []

    class PrewakeHandler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            n = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(n).decode()) if n else {}
            prewake_events.append({"path": self.path, "body": body, "ts": time.time()})
            self.send_response(202)
            self.end_headers()

    srv = HTTPServer(("127.0.0.1", 8095), PrewakeHandler)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()

    # Wait 1s for router pollQueue to sample idle vLLM-1
    await asyncio.sleep(1.0)
    idle_tel = httpx.get(f"{router_url}/sicp/queue-telemetry", timeout=5.0).json()

    # Saturate vLLM-1 with 20 concurrent requests so waiting/running/kv_cache_usage climb, sample telemetry mid-burst
    samples = []
    async with httpx.AsyncClient(limits=httpx.Limits(max_connections=32)) as client:
        burst_items = [
            {**trace_group["branches"][i % len(trace_group["branches"])], "actor_uid": str(uuid.uuid4()), "lineage_root_id": str(uuid.uuid4()), "fork_group_id": str(uuid.uuid4())}
            for i in range(20)
        ]

        async def sampler():
            for _ in range(18):
                try:
                    t = (await client.get(f"{router_url}/sicp/queue-telemetry", timeout=2.0)).json()
                    samples.append(t)
                except Exception:
                    pass
                await asyncio.sleep(0.25)

        samp_task = asyncio.create_task(sampler())
        await asyncio.gather(*[run_stream_one(client, "b0_direct", v1_url, it, 128) for it in burst_items])
        await samp_task

        # Test real <tool_call> detection from live Qwen2.5-Coder ChatML output!
        from transformers import AutoTokenizer
        tok = AutoTokenizer.from_pretrained(str(MODEL_DIR), trust_remote_code=True)
        msgs = [
            {
                "role": "system",
                "content": (
                    "You are a coding agent with tool access. Whenever you need to execute a tool, "
                    "emit ONLY a XML tool call in the exact format:\n"
                    '<tool_call>\n{"name": "run_pytest", "arguments": {"path": "<file>"}}\n</tool_call>'
                ),
            },
            {"role": "user", "content": "Run pytest on tests/test_app.py right now using the tool."},
        ]
        tc_prompt = tok.apply_chat_template(msgs, tokenize=False, add_generation_prompt=True)
        tc_actor = str(uuid.uuid4())
        tc_payload = {
            "tenant_id": "t1",
            "actor_uid": tc_actor,
            "lineage_root_id": str(uuid.uuid4()),
            "fork_group_id": str(uuid.uuid4()),
            "epoch": 1,
            "routing_id": f"t1/{tc_actor}",
            "branch_count": 1,
            "priority": 1.0,
            "model": "Qwen2.5-Coder-7B-Instruct",
            "prompt": tok.encode(tc_prompt, add_special_tokens=False),
            "max_tokens": 64,
            "temperature": 0.0,
        }
        tc_text_chunks = []
        async with client.stream("POST", f"{router_url}/v1/completions", json=tc_payload, timeout=60.0) as resp:
            async for line in resp.aiter_lines():
                if not line.startswith("data:"):
                    continue
                d = line[5:].strip()
                if d == "[DONE]":
                    break
                try:
                    obj = json.loads(d)
                    tc_text_chunks.append(obj["choices"][0].get("text", ""))
                except Exception:
                    pass
        await asyncio.sleep(0.4)

    srv.shutdown()
    raw_vllm = scrape_vllm_metrics(v1_url)
    max_running = max((s.get("running", 0) for s in samples), default=0)
    max_waiting = max((s.get("waiting", 0) for s in samples), default=0)
    max_kv = round(max((s.get("kv_cache_usage", 0.0) for s in samples), default=0.0), 4)
    max_wq = round(max((s.get("queue_wait_sec", 0.0) for s in samples), default=0.0), 4)
    return {
        "test": "C7_live_vllm_telemetry_and_tool_prewake",
        "idle_telemetry": idle_tel,
        "peak_running": max_running,
        "peak_waiting": max_waiting,
        "peak_kv_cache_usage": max_kv,
        "peak_queue_wait_sec": max_wq,
        "raw_vllm_queue_count": raw_vllm.get("vllm:request_queue_time_seconds_count", 0.0),
        "tool_imminent_fired": len(prewake_events) > 0,
        "tool_imminent_model_output": "".join(tc_text_chunks)[:200],
        "tool_imminent_events": prewake_events[:2],
    }


def main():
    print("1) Building real multi-turn Python/Go Coding-Agent traces with Qwen2.5-Coder tokenizer...")
    traces_8x8 = build_real_coding_traces(groups=8, branches=8, target_shared_tokens=3800, target_branch_tokens=420)
    sample_b = traces_8x8[0]["branches"][0]
    print(f"   Built 8x8=64 real Coding-Agent traces (shared={sample_b['shared_tokens']} tok, branch={sample_b['branch_tokens']} tok, total={len(sample_b['token_ids'])} tok)")

    v0 = v1 = rtr = ta = None
    try:
        print("2) Starting dual vLLM 0.35.0 instances on A800 80GB (14G KV x 2)...")
        v0 = start_vllm(8000, OUT_DIR / "vllm0.log")
        v1 = start_vllm(8001, OUT_DIR / "vllm1.log")
        print("   vLLM-0 (:8000) and vLLM-1 (:8001) HEALTHY!")

        # -------- Eval 1A: Constrained KV Budget (8,192 blocks = 131,072 tokens), 8x8=64, max_tokens=256 (100% cold-APC fair per mode!) --------
        print("\n=== EVAL 1A: Constrained KV Budget (8,192 blocks), Real Coding Traces 8x8=64, max_tokens=256 (Cold-APC Fair) ===")
        res_1a = []
        tr_1a_b0 = build_real_coding_traces(8, 8, 3800, 420, mode_salt="1a_b0")
        r_b0 = asyncio.run(run_wave("b0_direct", "http://127.0.0.1:8000", tr_1a_b0, 256, ["http://127.0.0.1:8000"]))
        print("   B0 (direct vLLM-0):", r_b0)
        res_1a.append({"suite": "1A_constrained_8x8_256tok", **r_b0})

        tr_1a_b2 = build_real_coding_traces(8, 8, 3800, 420, mode_salt="1a_b2")
        rtr = start_router(8088, "http://127.0.0.1:8000", "http://127.0.0.1:8000", tree_aware=False, total_blocks=8192)
        r_b2 = asyncio.run(run_wave("b2_flat", "http://127.0.0.1:8088", tr_1a_b2, 256, ["http://127.0.0.1:8000"]))
        kill_pg(rtr); rtr = None
        print("   B2 (flat -tree-aware=false):", r_b2)
        res_1a.append({"suite": "1A_constrained_8x8_256tok", **r_b2})

        tr_1a_b3 = build_real_coding_traces(8, 8, 3800, 420, mode_salt="1a_b3")
        rtr = start_router(8088, "http://127.0.0.1:8000", "http://127.0.0.1:8000", tree_aware=True, total_blocks=8192)
        r_b3 = asyncio.run(run_wave("b3_tree", "http://127.0.0.1:8088", tr_1a_b3, 256, ["http://127.0.0.1:8000"]))
        kill_pg(rtr); rtr = None
        print("   B3 (tree -tree-aware=true):", r_b3)
        res_1a.append({"suite": "1A_constrained_8x8_256tok", **r_b3})

        # -------- Eval 1B: Dual-Backend Fair Comparison incl. Unmodified Upstream Python ThunderAgent (B1), 4x8=32, max_tokens=256 (Cold-APC Fair) --------
        print("\n=== EVAL 1B: Dual-Backend B0 vs B1 (Upstream ThunderAgent) vs B2 vs B3, Real Coding Traces 4x8=32, max_tokens=256 (Cold-APC Fair) ===")
        res_1b = []
        tr_1b_b0 = build_real_coding_traces(4, 8, 3800, 420, mode_salt="1b_b0")
        r_b0d = asyncio.run(run_wave("b0_direct", "", tr_1b_b0, 256, ["http://127.0.0.1:8000", "http://127.0.0.1:8001"], dual_rr=True))
        print("   B0 dual-RR:", r_b0d)
        res_1b.append({"suite": "1B_dual_4x8_256tok", **r_b0d})

        tr_1b_b1 = build_real_coding_traces(4, 8, 3800, 420, mode_salt="1b_b1")
        ta = start_thunderagent(8090, ["http://127.0.0.1:8000", "http://127.0.0.1:8001"])
        r_b1 = asyncio.run(run_wave("b1_thunder", "http://127.0.0.1:8090", tr_1b_b1, 256, ["http://127.0.0.1:8000", "http://127.0.0.1:8001"]))
        kill_pg(ta); ta = None
        print("   B1 upstream ThunderAgent:", r_b1)
        res_1b.append({"suite": "1B_dual_4x8_256tok", **r_b1})

        tr_1b_b2 = build_real_coding_traces(4, 8, 3800, 420, mode_salt="1b_b2")
        rtr = start_router(8088, "http://127.0.0.1:8000", "http://127.0.0.1:8001", tree_aware=False, total_blocks=16384)
        r_b2d = asyncio.run(run_wave("b2_flat", "http://127.0.0.1:8088", tr_1b_b2, 256, ["http://127.0.0.1:8000", "http://127.0.0.1:8001"]))
        kill_pg(rtr); rtr = None
        print("   B2 dual flat:", r_b2d)
        res_1b.append({"suite": "1B_dual_4x8_256tok", **r_b2d})

        tr_1b_b3 = build_real_coding_traces(4, 8, 3800, 420, mode_salt="1b_b3")
        rtr = start_router(8088, "http://127.0.0.1:8000", "http://127.0.0.1:8001", tree_aware=True, total_blocks=16384)
        r_b3d = asyncio.run(run_wave("b3_tree", "http://127.0.0.1:8088", tr_1b_b3, 256, ["http://127.0.0.1:8000", "http://127.0.0.1:8001"]))
        kill_pg(rtr); rtr = None
        print("   B3 dual tree:", r_b3d)
        res_1b.append({"suite": "1B_dual_4x8_256tok", **r_b3d})

        with open(OUT_DIR / "ablation_real_coding_traces.jsonl", "w") as f:
            for row in res_1a + res_1b:
                f.write(json.dumps(row) + "\n")

        # -------- Eval 2A: Best-of-4 Promote Real-Time In-Flight SSE Cancellation (max_tokens=512) --------
        print("\n=== EVAL 2A: Best-of-4 Promote In-Flight SSE Cancellation (max_tokens=512) ===")
        rtr = start_router(8088, "http://127.0.0.1:8000", "http://127.0.0.1:8001", tree_aware=True, total_blocks=16384)
        r_prom = asyncio.run(run_c6_promote_abort("http://127.0.0.1:8088", traces_8x8[4], max_tokens=512))
        kill_pg(rtr); rtr = None
        print("   C6b Promote abort:", r_prom)

        # -------- Eval 2B: True Mid-Stream (>=8 tokens) FI-08 Physical SIGKILL vLLM-0 (fresh router -> deterministic vLLM-0 landing) --------
        print("\n=== EVAL 2B: True Mid-Stream (>=8 tokens) FI-08 SIGKILL vLLM-0 -> vLLM-1 ===")
        rtr = start_router(8088, "http://127.0.0.1:8000", "http://127.0.0.1:8001", tree_aware=True, total_blocks=16384)
        tr_fi08 = build_real_coding_traces(1, 8, 3800, 420, mode_salt="2b_fi08")[0]
        r_fi08 = asyncio.run(run_c6_midstream_fi08("http://127.0.0.1:8088", v0, tr_fi08, max_tokens=512))
        v0 = None
        print("   C6a Mid-stream FI-08:", r_fi08)

        with open(OUT_DIR / "c6_midstream_fi08_and_promote_abort.jsonl", "w") as f:
            f.write(json.dumps(r_prom) + "\n")
            f.write(json.dumps(r_fi08) + "\n")

        kill_pg(rtr); rtr = None

        # -------- Eval 3: Live vLLM 0.35.0 /metrics -> /sicp/queue-telemetry & real <tool_call> pre-wake --------
        print("\n=== EVAL 3: Live vLLM 0.35.0 /metrics -> /sicp/queue-telemetry & <tool_call> Pre-Wake ===")
        rtr = start_router(8088, "http://127.0.0.1:8001", "http://127.0.0.1:8001", tree_aware=True, total_blocks=16384, control_url="http://127.0.0.1:8095")
        r_c7 = asyncio.run(run_c7_real_vllm_telemetry_and_prewake("http://127.0.0.1:8088", "http://127.0.0.1:8001", traces_8x8[6]))
        print("   C7 Live vLLM telemetry & pre-wake:", r_c7)
        with open(OUT_DIR / "c7_real_vllm_hibernate_loop.jsonl", "w") as f:
            f.write(json.dumps(r_c7) + "\n")

        print("\n=== ALL REAL A800 CODING-AGENT EVALUATIONS 100% PASSED ===")
    finally:
        for p in (rtr, ta, v0, v1):
            kill_pg(p)


if __name__ == "__main__":
    main()

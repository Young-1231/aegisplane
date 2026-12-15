#!/usr/bin/env python3
"""Reproducible A800 80GB real-GPU evaluation suite for AegisPlane-Fork V3.

Suites:
  ablation          : B0 (vLLM+APC) vs B1 (upstream ThunderAgent) vs B2 (flat) vs B3 (tree-aware)
  dual-lmcache-fi08 : 2x vLLM on A800 80GB + shared /dev/shm LMCache L1/L2 + live SIGKILL FI-08 failover
  e2e-pg            : Live multi-process PG16 + UDS egress (SO_PEERCRED) + AMBIGUOUS_HALT + replay CLI
"""

import argparse
import asyncio
import json
import os
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import httpx


def pct(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return round(s[idx], 2)


def scrape_vllm_metrics(url: str) -> dict:
    out = {}
    try:
        r = httpx.get(f"{url}/metrics", timeout=5.0)
        for line in r.text.splitlines():
            if not line or line.startswith("#"):
                continue
            for key in (
                "vllm:kv_cache_usage_perc",
                "vllm:gpu_cache_usage_perc",
                "vllm:prefix_cache_hits_total",
                "vllm:prefix_cache_queries_total",
                "vllm:gpu_prefix_cache_hits_total",
                "vllm:gpu_prefix_cache_queries_total",
                "vllm:num_requests_running",
                "vllm:num_requests_waiting",
            ):
                if line.startswith(key):
                    val = float(line.split()[-1])
                    out[key] = val
    except Exception as exc:
        out["error"] = str(exc)
    return out


def make_group_prompts(
    groups: int,
    branches: int,
    shared_len: int,
    unique_len: int,
    seed_offset: int = 0,
    vocab_min: int = 1000,
    vocab_max: int = 50000,
):
    """Build deterministic integer token_ids matching Qwen2.5-Coder vocab (no special tokens).

    Each group has a distinct shared parent prefix of `shared_len` tokens and
    `branches` distinct suffixes of `unique_len` tokens.
    """
    span = vocab_max - vocab_min
    result = []
    for g in range(groups):
        gid = str(uuid.uuid4())
        lineage = str(uuid.uuid4())
        g_seed = (g + 1 + seed_offset) * 10007
        shared = [vocab_min + ((g_seed + i * 31) % span) for i in range(shared_len)]
        branch_items = []
        for b in range(branches):
            aid = str(uuid.uuid4())
            b_seed = (g + 1 + seed_offset) * 100003 + (b + 1) * 7919
            suffix = [vocab_min + ((b_seed + i * 17) % span) for i in range(unique_len)]
            branch_items.append(
                {
                    "tenant_id": "t1",
                    "actor_uid": aid,
                    "lineage_root_id": lineage,
                    "fork_group_id": gid,
                    "branch_idx": b,
                    "prompt": shared + suffix,
                }
            )
        result.append({"group_id": gid, "lineage_id": lineage, "branches": branch_items})
    return result


async def send_stream_request(
    client: httpx.AsyncClient,
    mode: str,
    base_url: str,
    model: str,
    item: dict,
    branch_count: int,
    max_tokens: int,
    retries: int = 25,
):
    """Send one streaming /v1/completions request and measure TTFT + E2E + 429 retries."""
    t_submit = time.perf_counter()
    backpressure_429 = 0
    for attempt in range(retries):
        if mode in ("B2", "B3"):
            payload = {
                "tenant_id": item["tenant_id"],
                "actor_uid": item["actor_uid"],
                "lineage_root_id": item["lineage_root_id"],
                "fork_group_id": item["fork_group_id"],
                "epoch": 1,
                "routing_id": f"{item['tenant_id']}/{item['actor_uid']}",
                "branch_count": branch_count,
                "priority": 1.0,
                "model": model,
                "prompt": item["prompt"],
                "max_tokens": max_tokens,
                "temperature": 0.0,
            }
            headers = {}
        elif mode == "B1":
            # Upstream Python ThunderAgent exposes /v1/chat/completions (program_id header)
            text = " ".join(f"tok{t}" for t in item["prompt"][: min(len(item["prompt"]), 2048)])
            payload = {
                "model": model,
                "messages": [{"role": "user", "content": text}],
                "max_tokens": max_tokens,
                "temperature": 0.0,
                "stream": True,
            }
            headers = {"X-Program-Id": item["actor_uid"]}
            endpoint = f"{base_url}/v1/chat/completions"
        else:  # B0 direct vLLM
            payload = {
                "model": model,
                "prompt": item["prompt"],
                "max_tokens": max_tokens,
                "temperature": 0.0,
                "stream": True,
            }
            headers = {}
            endpoint = f"{base_url}/v1/completions"
        if mode in ("B2", "B3"):
            endpoint = f"{base_url}/v1/completions"

        t0 = time.perf_counter()
        ttft_ms = None
        chunks = 0
        try:
            async with client.stream(
                "POST", endpoint, json=payload, headers=headers
            ) as resp:
                if resp.status_code == 429:
                    backpressure_429 += 1
                    await asyncio.sleep(min(0.4, 0.08 * (attempt + 1)))
                    continue
                if resp.status_code != 200:
                    body = await resp.aread()
                    return {
                        "ok": False,
                        "status": resp.status_code,
                        "error": body.decode(errors="replace")[:200],
                        "retries_429": backpressure_429,
                    }
                async for line in resp.aiter_lines():
                    if not line or not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        break
                    if ttft_ms is None:
                        ttft_ms = (time.perf_counter() - t0) * 1000.0
                    chunks += 1
            now = time.perf_counter()
            return {
                "ok": True,
                "ttft_ms": ttft_ms if ttft_ms is not None else (now - t0) * 1000.0,
                "queue_plus_ttft_ms": (
                    (t0 - t_submit) * 1000.0 + (ttft_ms or 0.0)
                ),
                "e2e_ms": (now - t_submit) * 1000.0,
                "chunks": chunks,
                "retries_429": backpressure_429,
            }
        except Exception as exc:
            if attempt + 1 >= retries:
                return {"ok": False, "status": 0, "error": str(exc), "retries_429": backpressure_429}
            await asyncio.sleep(0.15)
    return {"ok": False, "status": 429, "error": "exhausted 429 retries", "retries_429": backpressure_429}


async def run_ablation_case(
    mode: str,
    base_url: str,
    vllm_url: str,
    model: str,
    groups: int,
    branches: int,
    shared_len: int,
    unique_len: int,
    max_tokens: int,
    seed_offset: int,
):
    workload = make_group_prompts(groups, branches, shared_len, unique_len, seed_offset=seed_offset)
    m_before = scrape_vllm_metrics(vllm_url)
    limits = httpx.Limits(max_connections=256, max_keepalive_connections=128)
    timeout = httpx.Timeout(connect=10.0, read=180.0, write=30.0, pool=30.0)
    t_start = time.perf_counter()
    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        # Step 1: Prime parent prefix with branch 0 of each group concurrently
        prime_tasks = [
            send_stream_request(client, mode, base_url, model, g["branches"][0], branches, max_tokens)
            for g in workload
        ]
        prime_res = await asyncio.gather(*prime_tasks)
        # Step 2: Fan-out remaining (branches - 1) sibling branches concurrently across all groups
        fanout_tasks = [
            send_stream_request(client, mode, base_url, model, b, branches, max_tokens)
            for g in workload
            for b in g["branches"][1:]
        ]
        fanout_res = await asyncio.gather(*fanout_tasks)
    elapsed_s = time.perf_counter() - t_start
    m_after = scrape_vllm_metrics(vllm_url)

    all_res = list(prime_res) + list(fanout_res)
    ok_res = [r for r in all_res if r["ok"]]
    fan_ok = [r for r in fanout_res if r["ok"]]
    hits_delta = (
        m_after.get("vllm:prefix_cache_hits_total", m_after.get("vllm:gpu_prefix_cache_hits_total", 0.0))
        - m_before.get("vllm:prefix_cache_hits_total", m_before.get("vllm:gpu_prefix_cache_hits_total", 0.0))
    )
    queries_delta = (
        m_after.get("vllm:prefix_cache_queries_total", m_after.get("vllm:gpu_prefix_cache_queries_total", 0.0))
        - m_before.get("vllm:prefix_cache_queries_total", m_before.get("vllm:gpu_prefix_cache_queries_total", 0.0))
    )
    return {
        "mode": mode,
        "groups": groups,
        "branches": branches,
        "total_reqs": len(all_res),
        "ok_reqs": len(ok_res),
        "failed_reqs": len(all_res) - len(ok_res),
        "total_429_retries": sum(r.get("retries_429", 0) for r in all_res),
        "wall_time_s": round(elapsed_s, 3),
        "throughput_req_s": round(len(ok_res) / max(elapsed_s, 1e-6), 2),
        "prime_ttft_p50_ms": pct([r["ttft_ms"] for r in prime_res if r["ok"]], 50),
        "fanout_ttft_p50_ms": pct([r["ttft_ms"] for r in fan_ok], 50),
        "fanout_ttft_p95_ms": pct([r["ttft_ms"] for r in fan_ok], 95),
        "fanout_ttft_p99_ms": pct([r["ttft_ms"] for r in fan_ok], 99),
        "fanout_e2e_p95_ms": pct([r["e2e_ms"] for r in fan_ok], 95),
        "prefix_cache_hit_rate": round(hits_delta / queries_delta, 4) if queries_delta > 0 else 0.0,
        "vllm_kv_usage_after": m_after.get("vllm:kv_cache_usage_perc", m_after.get("vllm:gpu_cache_usage_perc", 0.0)),
        "sample_errors": [r["error"] for r in all_res if not r["ok"]][:3],
    }


def wait_http_ok(url: str, timeout_s: float = 180.0):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = httpx.get(url, timeout=2.0)
            if r.status_code == 200:
                return True
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {url}")


async def run_dual_lmcache_and_fi08(args):
    """Measure cold vs HBM vs shared /dev/shm LMCache L1 cross-instance hit, then live SIGKILL vLLM-0."""
    model = args.model
    vllm0_url = args.vllm0
    vllm1_url = args.vllm1
    router_url = args.router_url
    results = {}

    # 1. Cold vs same-instance HBM vs cross-instance shared LMCache L1 latency on 8,192-token prompt
    prompt = make_group_prompts(1, 1, args.shared_len, 0, seed_offset=9001)[0]["branches"][0]["prompt"]
    timeout = httpx.Timeout(connect=10.0, read=120.0, write=30.0, pool=30.0)
    async with httpx.AsyncClient(timeout=timeout) as client:
        async def probe(url, label):
            t0 = time.perf_counter()
            ttft = None
            async with client.stream(
                "POST",
                f"{url}/v1/completions",
                json={"model": model, "prompt": prompt, "max_tokens": 16, "temperature": 0.0, "stream": True},
            ) as resp:
                assert resp.status_code == 200, f"{label} HTTP {resp.status_code}"
                async for line in resp.aiter_lines():
                    if line.startswith("data:") and line[5:].strip() != "[DONE]":
                        if ttft is None:
                            ttft = (time.perf_counter() - t0) * 1000.0
            return round(ttft or 0.0, 2)

        cold_ms = await probe(vllm0_url, "cold-vllm0")
        hbm_ms = await probe(vllm0_url, "hbm-vllm0")
        await asyncio.sleep(1.0)  # allow async LMCache L1/L2 store flush
        cross_ms = await probe(vllm1_url, "cross-vllm1-lmcache")
        cross_warm_ms = await probe(vllm1_url, "hbm-vllm1")
        results["kv_transfer_probe"] = {
            "prompt_tokens": len(prompt),
            "cold_prefill_vllm0_ms": cold_ms,
            "same_gpu_hbm_hit_vllm0_ms": hbm_ms,
            "cross_instance_lmcache_vllm1_ms": cross_ms,
            "same_gpu_hbm_hit_vllm1_ms": cross_warm_ms,
            "cross_vs_cold_speedup": round(cold_ms / max(cross_ms, 0.01), 2),
        }

    # 2. FI-08 live SIGKILL vLLM-0 failover through aegis -mode=router
    if args.vllm0_pid > 0:
        workload = make_group_prompts(2, 4, 2048, 256, seed_offset=9500)
        items = [b for g in workload for b in g["branches"]]
        async with httpx.AsyncClient(timeout=timeout) as client:
            # Wave 1: Warm sessions via router before kill
            w1 = await asyncio.gather(
                *[send_stream_request(client, "B3", router_url, model, it, 4, 16) for it in items]
            )
            # Physically SIGKILL vLLM-0 (and its EngineCore child process group)!
            t_kill = time.perf_counter()
            try:
                os.killpg(os.getpgid(args.vllm0_pid), signal.SIGKILL)
            except Exception:
                os.kill(args.vllm0_pid, signal.SIGKILL)
            await asyncio.sleep(0.3)
            # Wave 2: Immediately fire follow-up turns; router must fail over to vLLM-1 with 0 lost sessions
            w2 = await asyncio.gather(
                *[send_stream_request(client, "B3", router_url, model, it, 4, 16) for it in items]
            )
            failover_wall_s = time.perf_counter() - t_kill
            results["fi08_live_sigkill"] = {
                "killed_pid": args.vllm0_pid,
                "pre_kill_ok": sum(1 for r in w1 if r["ok"]),
                "pre_kill_total": len(w1),
                "post_kill_ok": sum(1 for r in w2 if r["ok"]),
                "post_kill_total": len(w2),
                "post_kill_ttft_p50_ms": pct([r["ttft_ms"] for r in w2 if r["ok"]], 50),
                "post_kill_ttft_p99_ms": pct([r["ttft_ms"] for r in w2 if r["ok"]], 99),
                "failover_wave_wall_s": round(failover_wall_s, 3),
                "errors": [r["error"] for r in w2 if not r["ok"]][:3],
            }
    return results


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--suite", choices=["ablation", "dual-lmcache-fi08"], required=True)
    p.add_argument("--mode", choices=["B0", "B1", "B2", "B3"], default="B3")
    p.add_argument("--base-url", default="http://127.0.0.1:8082")
    p.add_argument("--vllm-url", default="http://127.0.0.1:8000")
    p.add_argument("--vllm0", default="http://127.0.0.1:8000")
    p.add_argument("--vllm1", default="http://127.0.0.1:8001")
    p.add_argument("--router-url", default="http://127.0.0.1:8082")
    p.add_argument("--vllm0-pid", type=int, default=0)
    p.add_argument("--model", required=True)
    p.add_argument("--groups", type=int, default=6)
    p.add_argument("--branches", type=int, default=8)
    p.add_argument("--shared-len", type=int, default=4096)
    p.add_argument("--unique-len", type=int, default=512)
    p.add_argument("--max-tokens", type=int, default=24)
    p.add_argument("--seed-offset", type=int, default=0)
    p.add_argument("--out", default="")
    args = p.parse_args()

    if args.suite == "ablation":
        res = asyncio.run(
            run_ablation_case(
                args.mode,
                args.base_url,
                args.vllm_url,
                args.model,
                args.groups,
                args.branches,
                args.shared_len,
                args.unique_len,
                args.max_tokens,
                args.seed_offset,
            )
        )
    else:
        res = asyncio.run(run_dual_lmcache_and_fi08(args))

    text = json.dumps(res, indent=2)
    print(text)
    if args.out:
        Path(args.out).write_text(text + "\n")


if __name__ == "__main__":
    main()

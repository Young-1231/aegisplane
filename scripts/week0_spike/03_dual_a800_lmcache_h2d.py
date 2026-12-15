#!/usr/bin/env python3
"""Week 0 DP=2 spike. Use two isolated FP16 Qwen workers with prefix caching enabled."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import secrets
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


KV_PER_TOKEN = 56 * 1024
PARENT = 12_000
BRANCH = 1_500
KV_BYTES = PARENT * KV_PER_TOKEN


def post(url, payload, timeout):
    req = Request(url, json.dumps(payload).encode(), {"Content-Type": "application/json"})
    try:
        return urlopen(req, timeout=timeout)
    except HTTPError as exc:
        detail = exc.read(1024).decode(errors="replace")
        raise RuntimeError(f"{url} HTTP {exc.code} {detail}") from exc


def rpc(base, path, **fields):
    with post(base + path, fields, 60) as response:
        return json.load(response)


def ttft(url, model, ids, salt):
    payload = dict(model=model, prompt=ids, cache_salt=salt, max_tokens=1, temperature=0,
                   stream=True, return_token_ids=True)
    start = time.perf_counter()
    first = None
    with post(url + "/v1/completions", payload, 120) as response:
        for line in response:
            if not line.startswith(b"data:"):
                continue
            data = line[5:].strip()
            if data == b"[DONE]":
                if first is None:
                    raise RuntimeError("stream ended without a generated token")
                return first
            chunk = json.loads(data)
            if "error" in chunk:
                raise RuntimeError(chunk["error"])
            if first is None and any(c.get("token_ids") for c in chunk["choices"]):
                first = (time.perf_counter() - start) * 1000
    raise RuntimeError(f"incomplete SSE stream from {url} model={model} prompt_len={len(ids)}")


def report(label, ms, low, high):
    verdict = "PASS" if ms <= high else "FAIL"
    print(f"{label:35} {ms:8.1f} ms   {low}–{high} ms   {verdict} (upper bound)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gpu0", default="http://127.0.0.1:8000")
    parser.add_argument("--gpu1", default="http://127.0.0.1:8001")
    parser.add_argument("--model", default="Qwen/Qwen2.5-Coder-7B-Instruct")
    parser.add_argument("--bridge", nargs="?", const="http://127.0.0.1:8090", metavar="URL",
                        help="enable prefetch, optionally specifying the sidecar URL")
    parser.add_argument("--tree-aware", action=argparse.BooleanOptionalAction, default=True,
                        help="share one salt across fanout branches (flat uses independent salts)")
    parser.add_argument("--reset-hbm", action="store_true",
                        help="reset GPU0's local prefix cache before warm TTFT (vLLM dev mode)")
    parser.add_argument("--l2-trial", action="store_true",
                        help="also evict source L1 on these dedicated workers for an NVMe trial")
    parser.add_argument("--fi08", action="store_true",
                        help="pause after GPU0 work for operator to stop GPU0 before replay on GPU1")
    args = parser.parse_args()
    if args.l2_trial and not args.bridge:
        parser.error("--l2-trial requires --bridge")

    def prompt():
        # Randomize actual tokens too: connectors may hash token chunks independently of vLLM.
        return [256 + b for b in secrets.token_bytes(PARENT)]

    ids, salt = prompt(), secrets.token_hex(16)
    report("GPU0 cold prefill TTFT", ttft(args.gpu0, args.model, ids, salt), 1200, 1700)
    if args.reset_hbm:
        with post(args.gpu0 + "/reset_prefix_cache?reset_external=false", {}, 30):
            pass
    warm = ttft(args.gpu0, args.model, ids, salt)
    if args.reset_hbm:
        report("GPU0 warm TTFT (L1 target)", warm, 28, 35)
    else:
        print(f"GPU0 warm prefix TTFT={warm:.1f} ms; HBM retained, L1 target 28–35 ms: NOT MEASURED")

    flat = 8 * (PARENT + BRANCH) * KV_PER_TOKEN
    tree = (PARENT + 8 * BRANCH) * KV_PER_TOKEN
    mode = "tree-aware" if args.tree_aware else "flat"
    print(f"Best-of-8 KV estimate: flat={flat / 2**30:.2f} GiB, tree={tree / 2**30:.2f} GiB, "
          f"ratio={flat / tree:.1f}x; running {mode} on GPU0")

    def branch(index):
        branch_salt = salt if args.tree_aware else secrets.token_hex(16)
        return ttft(args.gpu0, args.model, ids + [1024 + index] * BRANCH, branch_salt)

    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=8) as pool:
        times = list(pool.map(branch, range(8)))
    print("fanout TTFT ms:", " ".join(f"{ms:.1f}" for ms in times),
          f"wall={(time.perf_counter() - start) * 1000:.1f} ms")

    trials = [(ids, salt)]
    if args.l2_trial:
        l2_ids, l2_salt = prompt(), secrets.token_hex(16)
        ttft(args.gpu0, args.model, l2_ids, l2_salt)
        trials.append((l2_ids, l2_salt))
    if args.bridge:
        for tokens, key in trials:
            rpc(args.bridge, "/v1/tokens/cache", routing_id=key, salt=key, token_ids=tokens)
            # Stage standalone fixtures, or warm the live source L1 before failover.
            rpc(args.bridge, "/v1/prefetch", routing_id=key, salt=key, src_backend=0,
                dst_backend=0, budget_bytes=KV_BYTES)
    if args.fi08:
        input("Stop vllm-0 now. Press Enter when GPU0 is down to replay on GPU1. ")
        try:
            with urlopen(args.gpu0 + "/health", timeout=2):
                parser.error("GPU0 is still healthy")
        except HTTPError as exc:
            if exc.code < 500:
                raise
        except (URLError, TimeoutError):
            pass
    measured = set()
    for index, (tokens, key) in enumerate(trials):
        if index:
            rpc(args.bridge, "/v1/evict", backend=0, target_bytes=2**60)
        start = time.perf_counter()
        if args.bridge:
            transfer = rpc(args.bridge, "/v1/prefetch", routing_id=key, salt=key,
                           src_backend=0, dst_backend=1, budget_bytes=KV_BYTES)
        prefetch_ms = (time.perf_counter() - start) * 1000 if args.bridge else 0
        replay = ttft(args.gpu1, args.model, tokens, key)
        total = prefetch_ms + replay
        print(f"GPU1 replay TTFT={replay:.1f} ms; prefetch + TTFT={total:.1f} ms")
        if args.bridge:
            path = transfer["mode"]
            print(f"prefetch mode={path} bytes={transfer['moved_bytes']} "
                  f"sidecar_ms={transfer['elapsed_ms']:.1f}")
            if transfer["moved_bytes"] == KV_BYTES:
                band = (55, 70) if path == "shm" else (110, 230)
                report(f"GPU1 {path} prefetch + TTFT", total, *band)
                measured.add(path)
            else:
                print("Physical target unscored: transfer did not move a full 12k FP16 KV prefix.")
    for path, band in [("shm", "55–70"), ("l2", "110–230")]:
        if path not in measured:
            print(f"GPU1 {path} target {band} ms: NOT MEASURED")


if __name__ == "__main__":
    main()

# Personal performance evidence

`raw.jsonl` is preserved byte-for-byte. `summary.json` is derived solely from it by `python3 artifacts/personal/perf/summarize.py`.

- The remote lifecycle samples at concurrency 1, 4 and 6 completed 11/11 cycles. These small sample sizes establish functional completion for this run. Destroy includes waiting for manifest GC, with several waits around 53–54 seconds. The logs do not isolate the cause of that delay.
- The remote forwarded soak completed **1/20**, with **19 failures**. Cycle 2 failed during its cleanup query. Cycles 3–20 failed at creation because `127.0.0.1:18080` refused connections. The logs cannot determine whether the SSH process exited or another forwarding failure occurred. Failed cycles remain in the raw file and summary.
- `ecs-local-summary-only.json` preserves the separate, previously reported ECS-local 20/20 under a 5-second GC interval. Its raw cycle records, executable script and actual timeline are missing. It is **unverified summary-only evidence**, excluded from the remote summary and acceptance claims. The reported marker growth of 105 to 185 has the same limitation.
- Ten inference turns and a four-request burst are recorded. The burst observed one 200 and three 503 responses carrying `Retry-After`. Prompt lengths changed across turns and cache-hit counters were absent, so the latency differences do not establish a prefix-cache speedup.

The old summary combined these two soak runs. This correction separates their scope and withdraws a reproducible 20/20 claim. Checksums establish file integrity. They cannot recover missing observations or identify the deployed source and model revisions.

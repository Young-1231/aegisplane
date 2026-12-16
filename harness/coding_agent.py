#!/usr/bin/env python3
"""Best-of-N speculative Coding Agent harness (Codex Cloud / Claude Code Cloud pattern).

Orchestrates:
  1. Base sandbox creation & repo setup (AegisPlane Control)
  2. CoW fork_group fanout (N isolated candidate sandboxes)
  3. Concurrent shared-prefix SSE inference via AegisPlane Router (PrefixTrie KV dedup)
  4. In-sandbox patch + test verification
  5. Atomic Promote on first passing branch -> immediate SSE cancel of losing branches
  6. Phase-scoped COMMIT capability issuance for zero-credential egress (e.g. PR creation)
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import threading
import time
from typing import Any, Callable
import urllib.request

from aegis_client import AegisClient


@dataclass
class BranchOutcome:
    actor_uid: str
    tokens_streamed: int
    stream_aborted: bool
    patch_applied: bool
    tests_passed: bool
    finish_ts: float
    error: str = ""


class CodingAgentHarness:
    def __init__(
        self,
        client: AegisClient,
        router_url: str,
        model: str = "qwen2.5-coder",
    ):
        self.client = client
        self.router_url = router_url.rstrip("/")
        self.model = model

    def _stream_completion(
        self,
        *,
        actor_uid: str,
        lineage_root_id: str,
        fork_group_id: str,
        branch_count: int,
        prompt_tokens: list[int],
        max_tokens: int,
        temperature: float,
    ) -> tuple[str, int, bool]:
        payload = json.dumps(
            {
                "tenant_id": self.client.tenant_id,
                "actor_uid": actor_uid,
                "lineage_root_id": lineage_root_id,
                "fork_group_id": fork_group_id,
                "epoch": 1,
                "branch_count": branch_count,
                "priority": 1.0,
                "model": self.model,
                "prompt": prompt_tokens,
                "max_tokens": max_tokens,
                "temperature": temperature,
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            f"{self.router_url}/v1/completions",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        chunks: list[str] = []
        tokens = 0
        done = False
        try:
            with urllib.request.urlopen(req, timeout=self.client.timeout) as resp:
                for raw in resp:
                    line = raw.decode("utf-8", errors="replace").strip()
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        done = True
                        break
                    obj = json.loads(data)
                    choices = obj.get("choices") or []
                    if choices:
                        chunks.append(str(choices[0].get("text", "")))
                    tokens += 1
        except Exception:
            return "".join(chunks), tokens, True
        return "".join(chunks), tokens, not done

    def solve_best_of_n(
        self,
        *,
        setup_argv: list[str],
        shared_prefix_tokens: list[int],
        patch_cmd_builder: Callable[[int, str], list[str]],
        verify_argv: list[str],
        branch_count: int = 4,
        max_tokens: int = 32,
        branch_max_tokens: list[int] | None = None,
        commit_target: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        # 1. Create base sandbox and prepare workspace.
        base = self.client.create_actor()
        parent_uid = base["actor_uid"]
        parent_actor = self.client.get_actor(parent_uid)
        lineage_root_id = parent_actor["lineage_root_id"]
        setup_res = self.client.exec(parent_uid, setup_argv)
        if setup_res["exit_code"] != 0:
            raise RuntimeError(f"base setup failed: {setup_res['stderr']}")

        # 2. Suspend base snapshot and CoW-fork N candidate branches.
        fork = self.client.fork_group(parent_uid, branch_count=branch_count, auto_suspend=True)
        fork_group_id = fork["fork_group_id"]
        branches: list[str] = fork["branches"]

        # 3. Fan out concurrent inference + in-sandbox verification.
        promote_lock = threading.Lock()
        promoted: dict[str, Any] = {}
        outcomes: dict[int, BranchOutcome] = {}

        def run_branch(idx: int, branch_uid: str) -> None:
            per_branch_max = (
                branch_max_tokens[idx]
                if branch_max_tokens and idx < len(branch_max_tokens)
                else max_tokens
            )
            text, tokens, aborted = self._stream_completion(
                actor_uid=branch_uid,
                lineage_root_id=lineage_root_id,
                fork_group_id=fork_group_id,
                branch_count=branch_count,
                prompt_tokens=shared_prefix_tokens + [10_000 + idx],
                max_tokens=per_branch_max,
                temperature=0.2 + 0.1 * idx,
            )
            if aborted:
                outcomes[idx] = BranchOutcome(
                    actor_uid=branch_uid,
                    tokens_streamed=tokens,
                    stream_aborted=True,
                    patch_applied=False,
                    tests_passed=False,
                    finish_ts=time.monotonic(),
                )
                return

            try:
                patch_argv = patch_cmd_builder(idx, text)
                patch_res = self.client.exec(branch_uid, patch_argv)
                if patch_res["exit_code"] != 0:
                    outcomes[idx] = BranchOutcome(
                        actor_uid=branch_uid,
                        tokens_streamed=tokens,
                        stream_aborted=False,
                        patch_applied=False,
                        tests_passed=False,
                        finish_ts=time.monotonic(),
                        error=patch_res["stderr"],
                    )
                    return

                verify_res = self.client.exec(branch_uid, verify_argv)
                passed = verify_res["exit_code"] == 0
                if passed:
                    with promote_lock:
                        if not promoted:
                            promote_ts = time.monotonic()
                            res = self.client.promote(fork_group_id, branch_uid)
                            promoted["winner_branch_id"] = branch_uid
                            promoted["winner_index"] = idx
                            promoted["epoch"] = res["epoch"]
                            promoted["promote_ts"] = promote_ts
                outcomes[idx] = BranchOutcome(
                    actor_uid=branch_uid,
                    tokens_streamed=tokens,
                    stream_aborted=False,
                    patch_applied=True,
                    tests_passed=passed,
                    finish_ts=time.monotonic(),
                )
            except Exception as exc:
                outcomes[idx] = BranchOutcome(
                    actor_uid=branch_uid,
                    tokens_streamed=tokens,
                    stream_aborted=False,
                    patch_applied=False,
                    tests_passed=False,
                    finish_ts=time.monotonic(),
                    error=str(exc),
                )

        threads = [
            threading.Thread(target=run_branch, args=(i, uid))
            for i, uid in enumerate(branches)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=self.client.timeout + 10)

        if not promoted:
            raise RuntimeError(f"no candidate branch passed verification: {outcomes}")

        winner_uid = promoted["winner_branch_id"]
        promote_ts = promoted["promote_ts"]
        losers = [o for i, o in outcomes.items() if i != promoted["winner_index"]]
        aborted_losers = [o for o in losers if o.stream_aborted]
        max_cancel_ms = (
            max((o.finish_ts - promote_ts) * 1000.0 for o in aborted_losers)
            if aborted_losers
            else 0.0
        )

        # 4. Optional zero-credential COMMIT capability for the promoted winner.
        commit_cap = None
        if commit_target:
            body_bytes = commit_target.get("body", b"")
            if isinstance(body_bytes, str):
                body_bytes = body_bytes.encode("utf-8")
            commit_cap = self.client.issue_capability(
                winner_uid,
                method=commit_target["method"],
                host=commit_target["host"],
                path_prefix=commit_target["path_prefix"],
                phase="COMMIT",
                body=body_bytes,
                ttl_s=int(commit_target.get("ttl_s", 60)),
            )

        return {
            "parent_actor_uid": parent_uid,
            "fork_group_id": fork_group_id,
            "winner_branch_id": winner_uid,
            "winner_epoch": promoted["epoch"],
            "aborted_losers": len(aborted_losers),
            "max_cancel_ms": round(max_cancel_ms, 2),
            "commit_capability": commit_cap,
            "outcomes": {
                i: {
                    "actor_uid": o.actor_uid,
                    "tokens_streamed": o.tokens_streamed,
                    "stream_aborted": o.stream_aborted,
                    "tests_passed": o.tests_passed,
                }
                for i, o in sorted(outcomes.items())
            },
        }

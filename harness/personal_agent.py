#!/usr/bin/env python3
"""Long-lived stateful Personal Agent harness (OpenClaw / Claude Cowork pattern).

Maps persistent user sessions to durable AegisPlane sandbox actors:
  - Creates a dedicated sandbox per session and persists session -> actor_uid
  - Suspends idle sandboxes to WARM_LOCAL / COLD_REMOTE S3 without losing workspace/RAM state
  - Fires /sicp/tool-imminent pre-wake when an LLM begins emitting <tool_call>
  - Executes follow-up turns transparently via Control auto-wake exec (X-Aegis-Wake-Tier)
  - Mints narrow READ vs COMMIT egress capabilities without exposing Vault secrets
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from aegis_client import AegisClient


class PersonalAgentHarness:
    def __init__(self, client: AegisClient, state_file: Path | None = None):
        self.client = client
        self.state_file = state_file
        self.sessions: dict[str, str] = {}
        if state_file and state_file.exists():
            self.sessions = json.loads(state_file.read_text(encoding="utf-8"))

    def _save(self) -> None:
        if self.state_file:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            self.state_file.write_text(json.dumps(self.sessions, indent=2), encoding="utf-8")

    def ensure_session(self, session_id: str) -> str:
        if session_id in self.sessions:
            return self.sessions[session_id]
        created = self.client.create_actor()
        actor_uid = created["actor_uid"]
        self.sessions[session_id] = actor_uid
        self._save()
        return actor_uid

    def on_tool_call_detected(self, session_id: str) -> None:
        """Fire speculative pre-wake when the model begins emitting a tool call."""
        actor_uid = self.sessions.get(session_id)
        if actor_uid:
            self.client.tool_imminent(actor_uid)

    def run_turn(self, session_id: str, argv: list[str], timeout_ms: int = 10_000) -> dict[str, Any]:
        """Run a tool turn in the session's sandbox, auto-waking if hibernated."""
        actor_uid = self.ensure_session(session_id)
        res = self.client.exec(actor_uid, argv, timeout_ms=timeout_ms)
        return {"session_id": session_id, "actor_uid": actor_uid, **res}

    def hibernate_idle(self, session_id: str) -> dict[str, Any]:
        actor_uid = self.sessions[session_id]
        res = self.client.suspend(actor_uid)
        return {"session_id": session_id, "actor_uid": actor_uid, **res}

    def request_egress_capability(
        self,
        session_id: str,
        *,
        method: str,
        host: str,
        path_prefix: str,
        phase: str = "READ",
        body: bytes = b"",
        ttl_s: int = 60,
    ) -> dict[str, Any]:
        actor_uid = self.ensure_session(session_id)
        return self.client.issue_capability(
            actor_uid,
            method=method,
            host=host,
            path_prefix=path_prefix,
            phase=phase,
            body=body,
            ttl_s=ttl_s,
        )

    def close_session(self, session_id: str) -> None:
        actor_uid = self.sessions.pop(session_id, None)
        self._save()
        if actor_uid:
            self.client.delete_actor(actor_uid)

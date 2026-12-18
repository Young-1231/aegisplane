#!/usr/bin/env python3
"""Stdlib-only Python client for AegisPlane-Fork Control & Router APIs."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import secrets
from typing import Any
import urllib.error
import urllib.parse
import urllib.request


class AegisError(RuntimeError):
    def __init__(self, status: int, message: str):
        super().__init__(f"aegis HTTP {status}: {message}")
        self.status = status
        self.message = message


def new_traceparent() -> str:
    return f"00-{secrets.token_hex(16)}-{secrets.token_hex(8)}-01"


class AegisClient:
    """Thin HTTP client for AegisPlane Control Plane (and optional Router)."""

    def __init__(
        self,
        control_url: str,
        tenant_id: str,
        router_url: str = "",
        timeout: float = 30.0,
    ):
        self.control_url = control_url.rstrip("/")
        self.tenant_id = tenant_id
        self.router_url = router_url.rstrip("/")
        self.timeout = timeout

    def _request(
        self,
        method: str,
        path: str,
        body: Any = None,
        *,
        base_url: str | None = None,
        traceparent: str | None = None,
        raw_response: bool = False,
        raw_request: bool = False,
        request_timeout: float | None = None,
    ) -> tuple[int, dict[str, str], Any]:
        url = (base_url or self.control_url) + path
        data = None
        headers = {
            "X-Aegis-Tenant": self.tenant_id,
            "traceparent": traceparent or new_traceparent(),
        }
        if body is not None:
            data = body if raw_request else json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/x-tar" if raw_request else "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=request_timeout or self.timeout) as resp:
                raw = resp.read()
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                if raw_response:
                    return resp.status, resp_headers, raw
                parsed = json.loads(raw.decode("utf-8")) if raw else {}
                return resp.status, resp_headers, parsed
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace").strip()
            raise AegisError(exc.code, detail) from exc

    def create_actor(
        self,
        lineage_root_id: str | None = None,
        runtime_fingerprint: str | None = None,
        traceparent: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"tenant_id": self.tenant_id}
        if lineage_root_id:
            payload["lineage_root_id"] = lineage_root_id
        if runtime_fingerprint:
            payload["runtime_fingerprint"] = runtime_fingerprint
        _, _, data = self._request("POST", "/v1/actors", payload, traceparent=traceparent)
        return data

    def get_actor(self, actor_uid: str, traceparent: str | None = None) -> dict[str, Any]:
        _, _, data = self._request("GET", f"/v1/actors/{actor_uid}", traceparent=traceparent)
        return data

    def list_actors(self, traceparent: str | None = None) -> list[dict[str, Any]]:
        _, _, data = self._request("GET", "/v1/actors", traceparent=traceparent)
        return data

    def exec(
        self,
        actor_uid: str,
        argv: list[str],
        timeout_ms: int = 10_000,
        traceparent: str | None = None,
    ) -> dict[str, Any]:
        if not argv:
            raise ValueError("argv must be non-empty")
        if timeout_ms < 1 or timeout_ms > 60_000:
            raise ValueError("timeout_ms must be between 1 and 60000")
        _, headers, data = self._request(
            "POST",
            f"/v1/actors/{actor_uid}/exec",
            {"Argv": argv, "TimeoutMs": timeout_ms},
            traceparent=traceparent,
            request_timeout=timeout_ms / 1000 + max(self.timeout, 30.0),
        )
        stdout = base64.b64decode(data.get("Stdout") or "").decode("utf-8", errors="replace")
        stderr = base64.b64decode(data.get("Stderr") or "").decode("utf-8", errors="replace")
        return {
            "exit_code": int(data.get("ExitCode", 0)),
            "stdout": stdout,
            "stderr": stderr,
            "timed_out": bool(data.get("TimedOut", False)),
            "truncated": bool(data.get("Truncated", False)),
            "wake_tier": headers.get("x-aegis-wake-tier", "HOT"),
        }

    def upload_repo(self, actor_uid: str, archive: bytes, traceparent: str | None = None) -> dict[str, Any]:
        _, _, data = self._request(
            "PUT",
            f"/v1/actors/{actor_uid}/repo",
            archive,
            traceparent=traceparent,
            raw_request=True,
        )
        return data

    def diff(self, actor_uid: str, traceparent: str | None = None) -> bytes:
        _, _, raw = self._request(
            "GET",
            f"/v1/actors/{actor_uid}/diff",
            traceparent=traceparent,
            raw_response=True,
        )
        return raw

    def suspend(self, actor_uid: str, traceparent: str | None = None) -> dict[str, Any]:
        _, _, data = self._request("POST", f"/v1/actors/{actor_uid}/suspend", traceparent=traceparent)
        return data

    def restore(
        self,
        actor_uid: str,
        force_remote: bool = False,
        traceparent: str | None = None,
    ) -> dict[str, Any]:
        suffix = "?force_remote=true" if force_remote else ""
        _, _, data = self._request("POST", f"/v1/actors/{actor_uid}/restore{suffix}", traceparent=traceparent)
        return data

    def fork_group(
        self,
        parent_actor_uid: str,
        branch_count: int = 4,
        deadline_s: int = 120,
        auto_suspend: bool = True,
        traceparent: str | None = None,
    ) -> dict[str, Any]:
        if auto_suspend:
            actor = self.get_actor(parent_actor_uid, traceparent=traceparent)
            if not actor.get("active_manifest_id"):
                self.suspend(parent_actor_uid, traceparent=traceparent)
        _, _, data = self._request(
            "POST",
            "/v1/fork_groups",
            {
                "tenant_id": self.tenant_id,
                "parent_actor_uid": parent_actor_uid,
                "branch_count": branch_count,
                "deadline_s": deadline_s,
            },
            traceparent=traceparent,
        )
        return data

    def promote(
        self,
        fork_group_id: str,
        winner_branch_id: str,
        traceparent: str | None = None,
    ) -> dict[str, Any]:
        _, _, data = self._request(
            "POST",
            f"/v1/fork_groups/{fork_group_id}/promote",
            {"tenant_id": self.tenant_id, "winner_branch_id": winner_branch_id},
            traceparent=traceparent,
        )
        return data

    def issue_capability(
        self,
        actor_uid: str,
        *,
        method: str,
        host: str,
        path_prefix: str,
        phase: str,
        body: bytes = b"",
        ttl_s: int = 60,
        traceparent: str | None = None,
    ) -> dict[str, Any]:
        body_sha = hashlib.sha256(body).hexdigest()
        _, _, data = self._request(
            "POST",
            f"/v1/actors/{actor_uid}/capabilities",
            {
                "method": method,
                "host": host,
                "path_prefix": path_prefix,
                "body_sha256": body_sha,
                "phase": phase,
                "ttl_s": ttl_s,
            },
            traceparent=traceparent,
        )
        return data

    def tool_imminent(self, actor_uid: str, traceparent: str | None = None) -> None:
        self._request(
            "POST",
            "/sicp/tool-imminent",
            {"tenant_id": self.tenant_id, "actor_uid": actor_uid},
            traceparent=traceparent,
            raw_response=True,
        )

    def events(
        self,
        actor_uid: str,
        after: int = 0,
        limit: int = 100,
        traceparent: str | None = None,
    ) -> list[dict[str, Any]]:
        q = urllib.parse.urlencode({"after": after, "limit": limit})
        _, _, raw = self._request(
            "GET",
            f"/v1/actors/{actor_uid}/events?{q}",
            traceparent=traceparent,
            raw_response=True,
        )
        lines = [line for line in raw.decode("utf-8").splitlines() if line.strip()]
        return [json.loads(line) for line in lines]

    def delete_actor(self, actor_uid: str, traceparent: str | None = None) -> None:
        self._request("DELETE", f"/v1/actors/{actor_uid}", traceparent=traceparent, raw_response=True)


def client_from_env() -> AegisClient:
    control_url = os.environ.get("AEGIS_CONTROL_URL", "http://127.0.0.1:8080")
    tenant_id = os.environ.get("AEGIS_TENANT", "default")
    router_url = os.environ.get("AEGIS_ROUTER_URL", "")
    return AegisClient(control_url=control_url, tenant_id=tenant_id, router_url=router_url)

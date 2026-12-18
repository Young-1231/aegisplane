#!/usr/bin/env python3
"""MCP (Model Context Protocol, JSON-RPC 2.0 over stdio) adapter for AegisPlane-Fork.

Plug directly into Claude Code, Codex CLI, or OpenClaw:
  claude mcp add aegis -- env AEGIS_CONTROL_URL=http://127.0.0.1:8080 AEGIS_TENANT=dev python3 harness/aegis_mcp.py
  codex  mcp add aegis -- env AEGIS_CONTROL_URL=http://127.0.0.1:8080 AEGIS_TENANT=dev python3 harness/aegis_mcp.py
"""

from __future__ import annotations

import json
import sys
from typing import Any

from aegis_client import AegisClient, AegisError, client_from_env

PROTOCOL_VERSION = "2025-03-26"
SERVER_INFO = {"name": "aegisplane-sandbox", "version": "0.1.0"}

TOOLS: list[dict[str, Any]] = [
    {
        "name": "sandbox_list",
        "description": "List actors owned by the configured tenant.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "sandbox_create",
        "description": "Create an isolated stateful AegisPlane sandbox actor (gVisor + btrfs).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "lineage_root_id": {"type": "string", "description": "Optional shared-prefix lineage UUID"},
            },
        },
    },
    {
        "name": "sandbox_exec",
        "description": "Execute a command inside a sandbox. Transparently wakes dormant WARM_LOCAL/COLD_REMOTE sandboxes.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "actor_uid": {"type": "string"},
                "argv": {"type": "array", "items": {"type": "string"}},
                "command": {"type": "string", "description": "Shell command shorthand (wrapped in /bin/sh -c)"},
                "timeout_ms": {"type": "integer", "default": 10000},
            },
            "required": ["actor_uid"],
        },
    },
    {
        "name": "sandbox_suspend",
        "description": "Checkpoint live sandbox memory + btrfs workspace to WARM_LOCAL / COLD_REMOTE S3.",
        "inputSchema": {
            "type": "object",
            "properties": {"actor_uid": {"type": "string"}},
            "required": ["actor_uid"],
        },
    },
    {
        "name": "sandbox_diff",
        "description": "Export the patch against the protected repository upload baseline.",
        "inputSchema": {
            "type": "object",
            "properties": {"actor_uid": {"type": "string"}},
            "required": ["actor_uid"],
        },
    },
    {
        "name": "sandbox_restore",
        "description": "Explicitly restore a suspended sandbox (optionally forcing S3 COLD_REMOTE restore).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "actor_uid": {"type": "string"},
                "force_remote": {"type": "boolean", "default": False},
            },
            "required": ["actor_uid"],
        },
    },
    {
        "name": "sandbox_fork",
        "description": "Create a Best-of-N CoW fork group from a parent sandbox for speculative coding.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "parent_actor_uid": {"type": "string"},
                "branch_count": {"type": "integer", "minimum": 2, "maximum": 8, "default": 4},
                "deadline_s": {"type": "integer", "default": 120},
            },
            "required": ["parent_actor_uid"],
        },
    },
    {
        "name": "sandbox_promote",
        "description": "Atomically promote a winning fork branch and cancel losing LLM SSE streams.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "fork_group_id": {"type": "string"},
                "winner_branch_id": {"type": "string"},
            },
            "required": ["fork_group_id", "winner_branch_id"],
        },
    },
    {
        "name": "sandbox_issue_capability",
        "description": "Mint a short-lived, epoch-fenced, phase-scoped HMAC egress capability for zero-credential Vault calls.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "actor_uid": {"type": "string"},
                "method": {"type": "string"},
                "host": {"type": "string"},
                "path_prefix": {"type": "string"},
                "phase": {"type": "string", "enum": ["SETUP", "READ", "EXECUTE", "COMMIT"]},
                "body": {"type": "string", "default": ""},
                "ttl_s": {"type": "integer", "default": 60},
            },
            "required": ["actor_uid", "method", "host", "path_prefix", "phase"],
        },
    },
    {
        "name": "sandbox_events",
        "description": "Fetch tamper-evident PostgreSQL audit events (with W3C trace_id) for an actor.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "actor_uid": {"type": "string"},
                "after": {"type": "integer", "default": 0},
                "limit": {"type": "integer", "default": 100},
            },
            "required": ["actor_uid"],
        },
    },
    {
        "name": "sandbox_delete",
        "description": "Terminate a sandbox and schedule snapshot/workspace GC.",
        "inputSchema": {
            "type": "object",
            "properties": {"actor_uid": {"type": "string"}},
            "required": ["actor_uid"],
        },
    },
]


class AegisMCPServer:
    def __init__(self, client: AegisClient):
        self.client = client

    def _call_tool(self, name: str, args: dict[str, Any]) -> Any:
        if name == "sandbox_list":
            return self.client.list_actors()
        if name == "sandbox_create":
            return self.client.create_actor(lineage_root_id=args.get("lineage_root_id"))
        if name == "sandbox_exec":
            argv = args.get("argv")
            if not argv and args.get("command"):
                argv = ["/bin/sh", "-c", str(args["command"])]
            if not argv:
                raise ValueError("sandbox_exec requires either argv or command")
            return self.client.exec(
                args["actor_uid"],
                [str(x) for x in argv],
                timeout_ms=int(args.get("timeout_ms", 10_000)),
            )
        if name == "sandbox_suspend":
            return self.client.suspend(args["actor_uid"])
        if name == "sandbox_diff":
            return self.client.diff(args["actor_uid"]).decode("utf-8", errors="replace")
        if name == "sandbox_restore":
            return self.client.restore(args["actor_uid"], force_remote=bool(args.get("force_remote", False)))
        if name == "sandbox_fork":
            return self.client.fork_group(
                args["parent_actor_uid"],
                branch_count=int(args.get("branch_count", 4)),
                deadline_s=int(args.get("deadline_s", 120)),
            )
        if name == "sandbox_promote":
            return self.client.promote(args["fork_group_id"], args["winner_branch_id"])
        if name == "sandbox_issue_capability":
            return self.client.issue_capability(
                args["actor_uid"],
                method=args["method"],
                host=args["host"],
                path_prefix=args["path_prefix"],
                phase=args["phase"],
                body=str(args.get("body", "")).encode("utf-8"),
                ttl_s=int(args.get("ttl_s", 60)),
            )
        if name == "sandbox_events":
            return self.client.events(
                args["actor_uid"],
                after=int(args.get("after", 0)),
                limit=int(args.get("limit", 100)),
            )
        if name == "sandbox_delete":
            self.client.delete_actor(args["actor_uid"])
            return {"deleted": True, "actor_uid": args["actor_uid"]}
        raise KeyError(f"unknown tool: {name}")

    def handle_message(self, msg: dict[str, Any]) -> dict[str, Any] | None:
        method = msg.get("method")
        req_id = msg.get("id")
        if req_id is None:
            return None  # JSON-RPC notification
        try:
            if method == "initialize":
                result = {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": SERVER_INFO,
                }
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                result = {"tools": TOOLS}
            elif method == "tools/call":
                params = msg.get("params") or {}
                tool_name = params.get("name", "")
                tool_args = params.get("arguments") or {}
                try:
                    data = self._call_tool(tool_name, tool_args)
                    result = {
                        "content": [{"type": "text", "text": json.dumps(data)}],
                        "isError": False,
                    }
                except (AegisError, ValueError, KeyError) as exc:
                    result = {
                        "content": [{"type": "text", "text": str(exc)}],
                        "isError": True,
                    }
            else:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32601, "message": f"method not found: {method}"},
                }
            return {"jsonrpc": "2.0", "id": req_id, "result": result}
        except Exception as exc:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32603, "message": str(exc)},
            }

    def serve_stdio(self) -> None:
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError as exc:
                resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": str(exc)}}
                sys.stdout.write(json.dumps(resp) + "\n")
                sys.stdout.flush()
                continue
            resp = self.handle_message(msg)
            if resp is not None:
                sys.stdout.write(json.dumps(resp) + "\n")
                sys.stdout.flush()


if __name__ == "__main__":
    AegisMCPServer(client_from_env()).serve_stdio()

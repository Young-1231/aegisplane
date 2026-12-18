# Personal Single-GPU Deployment

This profile connects one single-GPU Pod (verified with RTX 4090 24GB serving `Qwen/Qwen3.5-9B` FP8) to an ECS-hosted AegisPlane installation (`ecs.u1-c1m4.xlarge`, Linux 6.8, `btrfs`, `gVisor runsc`, PostgreSQL 16). It uses a single local vLLM backend, a loopback-only reverse SSH listener, one admitted Chat Completions request, and explicit session suspend/resume. It does not require Docker, a second GPU, or S3. The original four acceptance runs are stored under `artifacts/personal/`, with provenance gaps documented in [`../../docs/evidence-ledger.md`](../../docs/evidence-ledger.md).

## ECS services

Keep Control, Worker, Router, PostgreSQL, and the reverse-forward destination private to loopback or a private network. Bind the API services to loopback when colocated. Run Control with automatic hibernation disabled for the initial personal workflow. Configure only the reverse-forward listener as Router backend 0 and leave backend 1 empty.

```bash
bin/aegis -mode=control -listen 127.0.0.1:8080 -auto-hibernate=false ...
bin/aegis -mode=worker -listen 127.0.0.1:8081 ...
bin/aegis -mode=router -listen 127.0.0.1:8082 \
  -vllm0 http://127.0.0.1:18000 -vllm1 '' ...
```

Use a dedicated SSH account and key for the Pod. Preinstall and verify the ECS host key. The account should permit only remote forwarding to `127.0.0.1:18000`, with shell, PTY, agent forwarding, X11 forwarding, and public gateway binding disabled. An `sshd_config` `Match User` block should set `AllowTcpForwarding remote`, `PermitListen 127.0.0.1:18000`, `GatewayPorts no`, `PermitTTY no`, and `AllowAgentForwarding no`. Restrict the authorized key to the same listener and disable shell commands. Verify the effective configuration with `sshd -T -C user=aegis-tunnel,host=localhost,addr=127.0.0.1` before connecting.

Forward the client APIs from the Mac:

```bash
ssh -NT \
  -o BatchMode=yes -o StrictHostKeyChecking=yes -o ExitOnForwardFailure=yes \
  -L 18080:127.0.0.1:8080 -L 18082:127.0.0.1:8082 aegis-ecs
```

Then export `AEGIS_CONTROL_URL=http://127.0.0.1:18080`, `AEGIS_ROUTER_URL=http://127.0.0.1:18082`, and `AEGIS_TENANT=personal` in the CLI environment. `/healthz` reports Router process liveness. `/readyz` reports whether a configured model backend is healthy.

## GPU Pod process supervision

The Pod image must already contain Python 3.11, Git, pytest, OpenSSH, `supervisor`, NVIDIA drivers compatible with the installed CUDA runtime, and the vLLM environment. Install a locked vLLM build in that environment before launching. The original personal artifacts omitted the exact vLLM build and model revision. Pin an RTX-4090-compatible vLLM build supporting Qwen3.5, FP8 and the GDN configuration, and record that installed build during deployment. The historical A800 version does not identify the personal build.

Clone or copy this repository to `/workspace/aegisplane`, create `/workspace/aegisplane/logs`, make the two scripts executable, and provide `AEGIS_ECS_HOST` and `AEGIS_SSH_KEY`. Verify the configured host key before starting:

```bash
ssh-keygen -F "$AEGIS_ECS_HOST"
chmod 700 ~/.ssh
chmod 600 "$AEGIS_SSH_KEY" ~/.ssh/known_hosts
chmod 755 /workspace/aegisplane/deploy/personal/run-vllm.sh \
  /workspace/aegisplane/deploy/personal/run-reverse-tunnel.sh
mkdir -p /workspace/aegisplane/logs
supervisord -n -c /workspace/aegisplane/deploy/personal/supervisord.conf
```

Both scripts bind or forward only loopback. They use bounded exponential restart delay up to 30 seconds. The supervisor socket is mode `0600` under `/tmp`. To inject the documented process/tunnel outage, run `supervisorctl -c /workspace/aegisplane/deploy/personal/supervisord.conf stop tunnel vllm`, then `start vllm tunnel`.

The script defaults to the recorded RTX 4090 model profile.

| Setting | Default | Override |
| --- | --- | --- |
| Model / served name | `Qwen/Qwen3.5-9B` / `aegis-coder` | `AEGIS_MODEL` / `AEGIS_SERVED_MODEL` |
| Quantization / activation dtype | `fp8` / `bfloat16` | `AEGIS_QUANTIZATION` / `AEGIS_DTYPE` |
| GDN prefill | `--additional-config '{"gdn_prefill_backend":"triton"}'` | `AEGIS_VLLM_ADDITIONAL_CONFIG` |
| Context / sequences / batched tokens | `16384` / `1` / `2048` | `AEGIS_MAX_MODEL_LEN` / `AEGIS_MAX_NUM_SEQS` / `AEGIS_MAX_BATCHED_TOKENS` |
| GPU memory fraction / port | `0.85` / `8000` | `AEGIS_GPU_MEMORY_UTILIZATION` / `AEGIS_VLLM_PORT` |
| Tool parser | `qwen3_coder` | `AEGIS_TOOL_CALL_PARSER` |
| Model revision | Unpinned unless supplied | `AEGIS_MODEL_REVISION` adds `--revision` |

Language-model-only mode, eager execution and `--generation-config vllm` are explicit. Keep the Router backend and reverse-forward port consistent when overriding the listener. Increasing vLLM sequences leaves the personal Router's single-slot admission unchanged. The extra GDN setting uses vLLM's additional configuration field to select Triton.

Capture the resolved model revision, full vLLM launch argv, vLLM/Torch/Triton versions, wheel SHA-256 and `nvidia-smi` with each deployment. The reported CUDA version from `nvidia-smi` describes driver capability. New acceptance `run.json` records collect local source/CLI hashes, live ECS service hashes/build information and GPU process/version/cache-ref observations through `--ecs-ssh` and `--gpu-ssh`. A cache ref alone cannot establish a loaded revision. Preserve unknown fields as unknown.

## Runtime boundaries

- One owner accesses the services through SSH. Control and Router should not be exposed publicly.
- Daily sandboxes are configured for 2 GiB memory, one vCPU, and 128 PIDs. The Worker rejects create, import, and checkpoint operations when the storage filesystem has less than 2 GiB available. There is no per-sandbox disk quota. Treat this as a trusted personal-use boundary.
- Repository uploads are limited to 8 MiB per file, 64 MiB per archive, and 10,000 entries. Excluded files are returned in the CLI skip list.
- The Router accepts one non-streaming Chat Completions request at a time. A healthy sample automatically restores backend admission after an outage.
- `aegis run` permits at most 20 model calls over 10 minutes. Tool commands run as argv in the gVisor sandbox with a 60-second maximum timeout. `--verify` executes in the mutable guest workspace. Independent clean-copy patch application and pytest belong to the acceptance harness. Local artifacts include the full model/tool trace and may contain sensitive task or repository content.
- No dependency installation, cloud Pod lifecycle automation, cross-GPU recovery, or no-loss inference claim is provided by this profile.

Run the four commands in [`../../harness/README.md`](../../harness/README.md) only against the actual ECS and Pod deployment. The tests write their evidence under the selected directory. They do not turn historical A800 or dual-node results into personal-deployment evidence.

## Marker retention and restart validation

Worker `-ops-retention` defaults to 15 minutes, with marker GC every minute. In-flight operations are excluded. Snapshot markers also follow manifest deletion and idle permanent actor destruction. Retention limits the replay window and bounds storage at a fixed request rate. A crash between a runtime side effect and marker persistence can repeat execution. These markers do not form an atomic transaction with runsc. The private Git baseline remains local to this Worker.

The new `harness/run_personal_soak.py` creates its own client SSH forwards and leaves the deployed default Control GC interval unchanged. See [`../../harness/README.md`](../../harness/README.md) for the 60-minute soak, fixed-repository working-set curve and same-session Worker-restart check. Live results for the revised implementation must be collected in fresh evidence directories.

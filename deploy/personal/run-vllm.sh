#!/bin/sh
set -eu

model=${AEGIS_MODEL:-Qwen/Qwen3.5-9B}
additional_config=${AEGIS_VLLM_ADDITIONAL_CONFIG:-'{"gdn_prefill_backend":"triton"}'}
set --
if [ -n "${AEGIS_MODEL_REVISION:-}" ]; then
	set -- --revision "$AEGIS_MODEL_REVISION"
fi
delay=1

python3 -c 'import torch, vllm; print("torch", torch.__version__, "cuda", torch.version.cuda, "vllm", vllm.__version__)'
nvidia-smi

while :; do
	vllm serve "$model" "$@" \
		--served-model-name "${AEGIS_SERVED_MODEL:-aegis-coder}" \
		--host 127.0.0.1 --port "${AEGIS_VLLM_PORT:-8000}" \
		--dtype "${AEGIS_DTYPE:-bfloat16}" \
		--quantization "${AEGIS_QUANTIZATION:-fp8}" \
		--language-model-only \
		--additional-config "$additional_config" \
		--max-model-len "${AEGIS_MAX_MODEL_LEN:-16384}" \
		--max-num-seqs "${AEGIS_MAX_NUM_SEQS:-1}" \
		--max-num-batched-tokens "${AEGIS_MAX_BATCHED_TOKENS:-2048}" \
		--gpu-memory-utilization "${AEGIS_GPU_MEMORY_UTILIZATION:-0.85}" \
		--enforce-eager \
		--generation-config vllm \
		--enable-auto-tool-choice \
		--tool-call-parser "${AEGIS_TOOL_CALL_PARSER:-qwen3_coder}" &
	child=$!
	trap 'kill -TERM "$child" 2>/dev/null || true; wait "$child" 2>/dev/null || true; exit 0' INT TERM
	set +e
	wait "$child"
	status=$?
	set -e
	trap - INT TERM
	printf 'vLLM exited with status %s, restarting in %s seconds\n' "$status" "$delay" >&2
	sleep "$delay" &
	sleeper=$!
	trap 'kill -TERM "$sleeper" 2>/dev/null || true; wait "$sleeper" 2>/dev/null || true; exit 0' INT TERM
	wait "$sleeper" || true
	trap - INT TERM
	if [ "$delay" -lt 30 ]; then delay=$((delay * 2)); fi
	if [ "$delay" -gt 30 ]; then delay=30; fi
done

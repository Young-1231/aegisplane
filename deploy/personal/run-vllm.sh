#!/bin/sh
set -eu

model=${AEGIS_MODEL:-Qwen/Qwen2.5-Coder-7B-Instruct}
delay=1

python3 -c 'import torch, vllm; print("torch", torch.__version__, "cuda", torch.version.cuda, "vllm", vllm.__version__)'
nvidia-smi

while :; do
	vllm serve "$model" \
		--served-model-name aegis-coder \
		--host 127.0.0.1 --port 8000 \
		--dtype bfloat16 \
		--max-model-len 8192 \
		--max-num-seqs 1 \
		--max-num-batched-tokens 2048 \
		--gpu-memory-utilization 0.85 \
		--enforce-eager \
		--generation-config vllm \
		--enable-auto-tool-choice \
		--tool-call-parser hermes &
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

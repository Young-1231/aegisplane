.PHONY: build build-linux vet test py-check spike-check loc-check iface-check demo test-harness all

BIN := bin/aegis

all: build build-linux vet test py-check spike-check iface-check

build:
	go build -o $(BIN) ./cmd/aegis
	go build ./...

build-linux:
	GOOS=linux GOARCH=amd64 go build ./...

vet:
	go vet ./...

test:
	go test -v -race ./...

py-check:
	python3 -m py_compile scripts/chaos/mock_upstream.py
	python3 -m py_compile scripts/chaos/run_soak_4h.py
	python3 -m py_compile scripts/demo_quickstart.py
	python3 -m py_compile scripts/week0_spike/03_dual_a800_lmcache_h2d.py
	python3 -m py_compile harness/aegis_client.py harness/aegis_mcp.py harness/coding_agent.py harness/personal_agent.py harness/test_harnesses.py

demo: build
	python3 scripts/demo_quickstart.py

test-harness: build
	python3 harness/test_harnesses.py

spike-check:
	bash -n scripts/build_rootfs.sh
	bash -n scripts/week0_spike/01_gvisor_uds_checkpoint.sh
	bash -n scripts/week0_spike/02_btrfs_fork_delete_bench.sh
	python3 -m py_compile scripts/week0_spike/03_dual_a800_lmcache_h2d.py

iface-check:
	@count=$$(grep -rn "type .* interface {" internal/ | wc -l | tr -d ' '); \
	echo "Interface count in internal/: $$count (expected 2)"; \
	test "$$count" -eq 2

loc-check:
	@echo "=== Go non-test LoC ==="
	@find cmd internal migrations -name '*.go' ! -name '*_test.go' -print0 | xargs -0 wc -l | tail -n 1
	@echo "=== Go test LoC ==="
	@find cmd internal -name '*_test.go' -print0 | xargs -0 wc -l | tail -n 1
	@echo "=== Python LoC ==="
	@wc -l scripts/week0_spike/03_dual_a800_lmcache_h2d.py

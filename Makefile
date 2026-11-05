SHELL := /bin/sh
TILT_TEST_LOG ?= /tmp/aegis_tilt_test.log
VERBOSE ?= 0

ifeq ($(VERBOSE),1)
	PYTEST_FLAGS := -s --color=yes --log-cli-level=INFO
	GOTESTSUM_FLAGS := --format standard-verbose
	AEGIS_TEST_VERBOSE := true
	AEGIS_DEBUG ?= 1
else
	PYTEST_FLAGS := --color=yes --log-cli-level=WARNING
	GOTESTSUM_FLAGS := --format testname
	AEGIS_TEST_VERBOSE := false
endif

export TILT_TEST_LOG
export VERBOSE
export AEGIS_KUBE_CONTEXT
export AEGIS_TEST_VERBOSE
export AEGIS_DEBUG

.PHONY: help lint test test-unit test-intg tilt-infra-up proto docs-check tf-init tf-up tf-down dev-up init-kafka \
	agent-builder agent-proto agent-build agent-test agent-asan agent-tsan agent-tidy agent-fuzz agent-bench \
	agent-format agent-format-check agent-image tilt-gpu-mock-up gpu-mock-ctl

help:
	@printf '%s\n' "Aegis targets: lint test test-unit test-intg test-agent test-control-plane test-composer test-sink dev-up tilt-infra-up proto docs-check init-kafka scenario"
	@printf '%s\n' "C++ agent:     agent-build agent-test agent-asan agent-tsan agent-tidy agent-fuzz agent-bench agent-proto agent-format agent-image"
	@printf '%s\n' "GPU mock:      tilt-gpu-mock-up gpu-mock-ctl ARGS='fail --gpu 0 --mode lost'"


# ==========================================
# === TESTING & LINTING ====================
# ==========================================

lint: agent-format-check
	ruff check services tests
	mypy services/composer
	golangci-lint run ./services/... ./tests/...

test: test-agent test-control-plane test-composer test-sink

test-unit: test-agent-unit test-control-plane-unit test-composer-unit test-sink-unit

test-intg: test-agent-intg test-control-plane-intg test-composer-intg test-sink-intg

test-composer: test-composer-unit test-composer-intg

test-composer-unit:
	PYTHONPATH=. python3 -m pytest $(PYTEST_FLAGS) tests/unit/composer

test-composer-intg:
	./tests/integration/testutils/ensure_test_infra.py
	PYTHONPATH=. python3 -m pytest $(PYTEST_FLAGS) tests/integration/composer

test-agent: test-agent-unit test-agent-intg

test-agent-unit: agent-test

# Black-box: the real binary against an in-process mock control plane, in SYNTHETIC mode and on
# nvml-mock GPUs. Needs no cluster, so no ensure_test_infra here.
test-agent-intg: agent-build
	$(AGENT_RUN) sh -c 'cd $(AGENT_REPO) && PYTHONPATH=.:gen/python AEGIS_AGENT_BIN=$(AGENT_DIR)/out/build/debug/aegis-agent \
		python -m pytest -o addopts="" -p no:cacheprovider $(PYTEST_FLAGS) -m integration tests/integration/agent'

test-control-plane: test-control-plane-unit test-control-plane-intg

test-control-plane-unit:
	go clean -testcache
	go run gotest.tools/gotestsum@latest $(GOTESTSUM_FLAGS) -- ./services/control-plane/...

test-control-plane-intg:
	./tests/integration/testutils/ensure_test_infra.py
	go run gotest.tools/gotestsum@latest $(GOTESTSUM_FLAGS) -- -count=1 -p 1 -tags=integration -run ^TestIntegration_ ./services/control-plane/internal/server/... ./services/control-plane/internal/incident/...

test-sink: test-sink-unit test-sink-intg

test-sink-unit:
	go run gotest.tools/gotestsum@latest $(GOTESTSUM_FLAGS) -- ./services/sink/...

test-sink-intg:
	./tests/integration/testutils/ensure_test_infra.py
	go run gotest.tools/gotestsum@latest $(GOTESTSUM_FLAGS) -- -count=1 -tags=integration -run ^TestIntegration_ ./services/sink


# ==========================================
# === TERRAFORM INFRASTRUCTURE =============
# ==========================================

tf-init:
	mise exec -- terraform -chdir=infra/terraform/local init

# Internal Base Targets
_tf-apply: tf-init
	mise exec -- terraform -chdir=infra/terraform/local workspace select -or-create $(WORKSPACE)
	mise exec -- terraform -chdir=infra/terraform/local apply -auto-approve $(if $(NODE_COUNT),-var="node_count=$(NODE_COUNT)")

_tf-destroy:
	mise exec -- terraform -chdir=infra/terraform/local workspace select $(WORKSPACE)
	mise exec -- terraform -chdir=infra/terraform/local destroy -auto-approve

_tf-kill:
	kind delete cluster --name $(CLUSTER_NAME) || true

# Environments
tf-up:
	@$(MAKE) _tf-apply WORKSPACE=default

tf-down:
	@$(MAKE) _tf-destroy WORKSPACE=default

tf-kill:
	@$(MAKE) _tf-kill CLUSTER_NAME=aegis
	rm -f infra/terraform/local/terraform.tfstate infra/terraform/local/terraform.tfstate.backup

test-tf-up:
	@$(MAKE) _tf-apply WORKSPACE=intg-test

test-tf-down:
	@$(MAKE) _tf-destroy WORKSPACE=intg-test

test-tf-kill:
	@$(MAKE) _tf-kill CLUSTER_NAME=aegis-intg-test
	rm -rf infra/terraform/local/terraform.tfstate.d/intg-test

scenario-tf-up:
	@$(MAKE) _tf-apply WORKSPACE=scenario

scenario-tf-down:
	@$(MAKE) _tf-destroy WORKSPACE=scenario

scenario-tf-kill:
	@$(MAKE) _tf-kill CLUSTER_NAME=aegis-scenario
	rm -rf infra/terraform/local/terraform.tfstate.d/scenario

tf-destroy-all: tf-down test-tf-down scenario-tf-down

tf-kill-all: tf-kill test-tf-kill scenario-tf-kill

k8s-kill:
	@echo "\033[31mNuking aegis-system namespace in local cluster to clear potentially corrupted state...\033[0m"
	@mise exec -- kubectl --context kind-aegis delete namespace aegis-system --force --grace-period=0

k8s-kill-scenario:
	@echo "\033[31mNuking aegis-system namespace in scenario cluster to clear potentially corrupted state...\033[0m"
	@mise exec -- kubectl --context kind-aegis-scenario delete namespace aegis-system --force --grace-period=0

k8s-kill-intg-test:
	@echo "\033[31mNuking aegis-system namespace in intg-test cluster to clear potentially corrupted state...\033[0m"
	@mise exec -- kubectl --context kind-aegis-intg-test delete namespace aegis-system --force --grace-period=0

k8s-kill-all: k8s-kill k8s-kill-intg-test k8s-kill-scenario


# ==========================================
# === C++ AGENT ============================
# ==========================================
# Everything runs inside the pinned builder image (toolchain + prebuilt vcpkg deps, see
# services/agent/Dockerfile) with the repo mounted, so any machine with Docker builds the same
# thing. AGENT_NATIVE=1 uses the host toolchain instead (mise: cmake, ninja; plus GCC 14 and a
# bootstrapped vcpkg, `mise run vcpkg-bootstrap`).
AGENT_DIR := services/agent
AGENT_BUILDER_IMAGE ?= aegis-agent-builder:dev
AGENT_NATIVE ?= 0
FUZZ_SECONDS ?= 60
ifeq ($(AGENT_NATIVE),1)
AGENT_REPO := $(CURDIR)
AGENT_RUN := cd $(AGENT_DIR) &&
AGENT_BUILDER_DEP :=
else
AGENT_REPO := /src
AGENT_RUN := docker run --rm -v $(CURDIR):/src -w /src/$(AGENT_DIR) -e HOME=/tmp -u $$(id -u):$$(id -g) $(AGENT_BUILDER_IMAGE)
AGENT_BUILDER_DEP := agent-builder
endif

agent-builder:
	docker build -f $(AGENT_DIR)/Dockerfile --target deps -t $(AGENT_BUILDER_IMAGE) .

agent-proto: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'cmake --preset debug >/dev/null && cmake --build --preset debug --target aegis_proto'

agent-build: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'cmake --preset debug && cmake --build --preset debug'

agent-test: agent-build
	$(AGENT_RUN) ctest --preset debug

agent-asan: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'cmake --preset asan-ubsan && cmake --build --preset asan-ubsan && ctest --preset asan-ubsan'

# setarch -R (ASLR off, see tests/CMakeLists.txt) needs the personality syscall that Docker's
# default seccomp profile blocks, hence the unconfined profile for this one target.
agent-tsan: $(AGENT_BUILDER_DEP)
	$(subst docker run ,docker run --security-opt seccomp=unconfined ,$(AGENT_RUN)) sh -c 'cmake --preset tsan && cmake --build --preset tsan && ctest --preset tsan'

# clang-tidy over the gRPC/protobuf headers needs 1-2 GB per process; capped so it can't eat a
# small Docker VM (Colima defaults to 8 GB). TIDY_JOBS=8 on a big machine.
TIDY_JOBS ?= 2
agent-tidy: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'cmake --preset tidy && cmake --build --preset tidy -- -j$(TIDY_JOBS)'

agent-fuzz: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'cmake --preset fuzz && cmake --build --preset fuzz && \
		for f in sanitizer_fuzz summarizer_fuzz; do out/build/fuzz/tests/fuzz/$$f -max_total_time=$(FUZZ_SECONDS) || exit 1; done'

agent-bench: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'cmake --preset bench && cmake --build --preset bench && out/build/bench/bench/aegis_agent_bench'

agent-format: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'find src tests bench -name "*.cc" -o -name "*.h" | xargs clang-format -i'

agent-format-check: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'find src tests bench -name "*.cc" -o -name "*.h" | xargs clang-format --dry-run --Werror'

agent-image:
	docker build -f $(AGENT_DIR)/Dockerfile -t aegis-agent:dev .


# ==========================================
# === GPU MOCK (nvml-mock) =================
# ==========================================
# Local stack with agents on simulated GPUs. The GPUs come from NVIDIA's nvml-mock (profile in
# infra/helm/aegis/files/gpu-mock); faults are injected with its own CLI, not agent code:
#   make gpu-mock-ctl ARGS="fail --gpu 0 --mode lost"
#   make gpu-mock-ctl ARGS="temp --gpu 3 95"
#   make gpu-mock-ctl ARGS="fail --gpu 1 --mode ecc_uncorrectable --after-calls 1"
#   make gpu-mock-ctl ARGS="reset --gpu all"
GPU_MOCK_CONTEXT ?= kind-aegis
GPU_MOCK_POD ?=

tilt-gpu-mock-up:
	AEGIS_KUSTOMIZE_OVERLAY=infra/kustomize/overlays/gpu-mock tilt up --context $(GPU_MOCK_CONTEXT)

gpu-mock-ctl:
	@pod="$(GPU_MOCK_POD)"; \
	if [ -z "$$pod" ]; then pod=$$(mise exec -- kubectl --context $(GPU_MOCK_CONTEXT) -n aegis-system get pods \
		-l app.kubernetes.io/component=agent -o jsonpath='{.items[0].metadata.name}'); fi; \
	mise exec -- kubectl --context $(GPU_MOCK_CONTEXT) -n aegis-system exec $$pod -c gpu-mock-ctl -- nvml-mock-ctl $(ARGS)


# ==========================================
# === TILT WORKLOADS =======================
# ==========================================

dev-up: tf-up
	tilt up --context kind-aegis

dev-up-0: tf-kill dev-up

dev-up-0-lite:
	kubectl --context kind-aegis delete all --all -n aegis-system --force --grace-period=0 || true
	kubectl --context kind-aegis delete pvc,configmap,secret,ingress --all -n aegis-system --force --grace-period=0 || true
	tilt up --context kind-aegis

tilt-infra-up:
	tilt up --context kind-aegis -f Tiltfile.infra

tilt-test-infra-up:
	@AEGIS_KUBE_CONTEXT=kind-aegis-intg-test $(MAKE) clear-tilt-ports
	AEGIS_ENV=intg-test tilt up --port 10352 --context kind-aegis-intg-test -f Tiltfile.infra

tilt-scenario-up:
	AEGIS_ENV=scenario AEGIS_KUSTOMIZE_OVERLAY=$(AEGIS_KUSTOMIZE_OVERLAY) mise exec -- tilt up -f Tiltfile --port 10354 --context kind-aegis-scenario


# ==========================================
# === SCENARIO RUNNER ======================
# ==========================================

scenario:
	@if [ ! -d "scripts/scenario-runner/.venv" ]; then \
		echo "Bootstrapping scenario runner environment..."; \
		python3 -m venv scripts/scenario-runner/.venv; \
		scripts/scenario-runner/.venv/bin/pip install -q -e ".[dev]"; \
	fi
	@scripts/scenario-runner/.venv/bin/python3 scripts/scenario-runner/runner.py --file $(FILE) $(ARGS)


# ==========================================
# === UTILITIES ============================
# ==========================================

# ==========================================
# === SRE CLI ==============================
# ==========================================

cli-build:
	@echo "Building SRE CLI..."
	@mkdir -p bin
	go build -o bin/aegis ./services/control-plane/cmd/aegis-cli
	@echo "Built bin/aegis"

cli:
	@if [ ! -f bin/aegis ]; then $(MAKE) cli-build; fi
	@./bin/aegis $(ARGS)

cli-dev:
	go run ./services/control-plane/cmd/aegis-cli $(ARGS)

init-kafka:
	mise exec -- kubectl $(if $(AEGIS_KUBE_CONTEXT),--context $(AEGIS_KUBE_CONTEXT)) wait --for=condition=ready pod -l app.kubernetes.io/name=kafka -n aegis-system --timeout=300s
	# Note: kubectl wait only guarantees the pod is ready inside the cluster. 
	# Tilt's local port-forwarding (which topicctl uses via localhost) is established asynchronously 
	# and might take a fraction of a second longer to bind. This retry loop handles that race condition.
	@n=0; until [ $$n -ge 10 ]; do \
		AEGIS_KAFKA_BROKER_ADDR=$(if $(AEGIS_KAFKA_BROKER_ADDR),$(AEGIS_KAFKA_BROKER_ADDR),localhost:39092) mise exec -- topicctl apply infra/kafka/topics.yaml --cluster-config infra/kafka/cluster.yaml --expand-env --skip-confirm && break; \
		n=$$((n+1)); \
		echo "Waiting for Kafka port-forward to be ready... (attempt $$n/10)"; \
		sleep 3; \
	done; \
	if [ $$n -ge 10 ]; then echo "Failed to initialize Kafka topics"; exit 1; fi

wipe-infra-state:
	@./scripts/wipe_infra_state.py $(TARGETS)

clear-tilt-ports:
	@./scripts/clear_tilt_ports.py

test-tilt-logs:
	tail -f $(TILT_TEST_LOG)

proto:
	protoc -I proto --go_out=. --go_opt=module=github.com/aegis/aegis --go-grpc_out=. --go-grpc_opt=module=github.com/aegis/aegis proto/aegis/v1/aegis.proto
	mkdir -p gen/python
	python3 -m grpc_tools.protoc -I proto --python_out=gen/python --grpc_python_out=gen/python proto/aegis/v1/aegis.proto
	touch gen/python/__init__.py
	touch gen/python/aegis/__init__.py
	touch gen/python/aegis/v1/__init__.py

docs-check:
	python3 scripts/check_topics.py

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

.PHONY: help lint format test test-unit test-intg tilt-infra-up proto docs-check tf-init tf-up tf-down dev-up init-kafka \
	deps deps-mise deps-tools deps-go deps-python deps-scenario deps-cpp deps-buildx python-lock \
	agent-builder agent-proto agent-build agent-test agent-asan agent-tsan agent-tidy agent-fuzz agent-bench \
	agent-format agent-format-check agent-image tilt-gpu-mock-up gpu-mock-ctl

help:
	@printf '%s\n' "Setup:         deps (= deps-tools deps-go deps-python deps-scenario deps-cpp) python-lock"
	@printf '%s\n' "Aegis targets: lint format test test-unit test-intg test-agent test-control-plane test-composer test-sink dev-up tilt-infra-up proto docs-check init-kafka scenario"
	@printf '%s\n' "C++ agent:     agent-build agent-test agent-asan agent-tsan agent-tidy agent-fuzz agent-bench agent-proto agent-format agent-image"
	@printf '%s\n' "GPU mock:      tilt-gpu-mock-up gpu-mock-ctl ARGS='fail --gpu 0 --mode lost'"


# ==========================================
# === DEPENDENCIES =========================
# ==========================================
# fresh machine: needs curl + a running docker
MISE_VERSION := 2026.11.7
MISE ?= $(or $(shell command -v mise 2>/dev/null),$(HOME)/.local/bin/mise)
BUILDX_VERSION := 0.39.0
GOTESTSUM_VERSION := v1.13.0
PIP_VERSION := 24.3.1
PYTHON_LOCK_CUTOFF ?= 2026-11-13T00:00:00Z
SCENARIO_VENV := scripts/scenario-runner/.venv
SHA256_CHECK := $(if $(shell command -v sha256sum 2>/dev/null),sha256sum -c -,shasum -a 256 -c -)

deps: deps-tools deps-go deps-python deps-scenario deps-cpp

# skipped when a mise is already on PATH
deps-mise:
	@set -e; if [ -x "$(MISE)" ]; then echo "mise: using $(MISE) ($$($(MISE) --version))"; exit 0; fi; \
	case "$$(uname -s)-$$(uname -m)" in \
	  Darwin-arm64)  plat=macos-arm64; sum=92f1b9f68b6031a9f77938a0ff8dfd7a77fe9cd918c5b09d0ed434f06ebbd3f2 ;; \
	  Darwin-x86_64) plat=macos-x64;   sum=69a0eddf86f275cb81be9d49a607460f2c068d77c1c0e37b2d81513074eff36c ;; \
	  Linux-aarch64) plat=linux-arm64; sum=b8de6c8e7aa85752a6a2368df32393552a2d8947b6f4072ecd29a1ad972e5c40 ;; \
	  Linux-x86_64)  plat=linux-x64;   sum=3198a5ed5716ca8c17ecfc54521e2769d6cacbf2d13f24f0c2f9706620ec0024 ;; \
	  *) echo "mise: no pinned build for $$(uname -s)-$$(uname -m)" >&2; exit 1 ;; \
	esac; \
	tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	curl -fsSL -o "$$tmp/mise.tar.gz" "https://github.com/jdx/mise/releases/download/v$(MISE_VERSION)/mise-v$(MISE_VERSION)-$$plat.tar.gz"; \
	echo "$$sum  $$tmp/mise.tar.gz" | $(SHA256_CHECK); \
	tar -xzf "$$tmp/mise.tar.gz" -C "$$tmp"; \
	mkdir -p "$(dir $(MISE))"; install -m 0755 "$$tmp/mise/bin/mise" "$(MISE)"; \
	echo "mise $(MISE_VERSION) installed at $(MISE), put it on PATH and activate it in your shell"

deps-tools: deps-mise
	$(MISE) trust --quiet
	$(MISE) install
	$(MISE) exec -- go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.0
	$(MISE) exec -- go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

deps-go: deps-tools
	$(MISE) exec -- go mod download
	$(MISE) exec -- go install gotest.tools/gotestsum@$(GOTESTSUM_VERSION)

# lock has every transitive dep, hence --no-deps. no build isolation = use the locked setuptools
deps-python: deps-tools
	$(MISE) exec -- python -m pip install --upgrade pip==$(PIP_VERSION)
	$(MISE) exec -- python -m pip install --no-deps --only-binary=:all: -r requirements-dev.lock
	$(MISE) exec -- python -m pip install --no-deps --no-build-isolation -e .
	$(MISE) exec -- python -m pip check

# the scenario runner keeps its own venv
deps-scenario: deps-tools
	[ -x $(SCENARIO_VENV)/bin/python ] || $(MISE) exec -- python -m venv $(SCENARIO_VENV)
	$(SCENARIO_VENV)/bin/python -m pip install -q --upgrade pip==$(PIP_VERSION)
	$(SCENARIO_VENV)/bin/python -m pip install -q --no-deps --only-binary=:all: -r requirements-dev.lock
	$(SCENARIO_VENV)/bin/python -m pip install -q --no-deps --no-build-isolation -e .
	$(SCENARIO_VENV)/bin/python -m pip check

# first run compiles grpc, slow
deps-cpp: agent-builder

# colima's docker cli has no buildx, and the agent Dockerfile needs it for RUN --mount.
# darwin sums are from the release binaries, upstream checksums.txt only lists linux
deps-buildx:
	@set -e; if docker buildx version >/dev/null 2>&1; then exit 0; fi; \
	case "$$(uname -s)-$$(uname -m)" in \
	  Darwin-arm64)  plat=darwin-arm64; sum=0190e4b9c85510974290f9a597e86c4d8200be782aeaa3df7d756ab4423d6b2d ;; \
	  Darwin-x86_64) plat=darwin-amd64; sum=dda7fe88c8ac15ebc4fd57c452ee3ba44336967c74221a0b229b6cff68bec538 ;; \
	  Linux-aarch64) plat=linux-arm64;  sum=722cdcdfdd6f3fb943fa1ba75102d057feb18ba72aab93b1b0a8cf2b2b48a25f ;; \
	  Linux-x86_64)  plat=linux-amd64;  sum=5fb31a097304fbf6dd4038649a0decf32c2b9510e4047acd7d68b9d700c46194 ;; \
	  *) echo "buildx: no pinned build for $$(uname -s)-$$(uname -m)" >&2; exit 1 ;; \
	esac; \
	dir="$${DOCKER_CONFIG:-$$HOME/.docker}/cli-plugins"; mkdir -p "$$dir"; \
	tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	curl -fsSL -o "$$tmp/docker-buildx" "https://github.com/docker/buildx/releases/download/v$(BUILDX_VERSION)/buildx-v$(BUILDX_VERSION).$$plat"; \
	echo "$$sum  $$tmp/docker-buildx" | $(SHA256_CHECK); \
	install -m 0755 "$$tmp/docker-buildx" "$$dir/docker-buildx"; \
	docker buildx version

# rerun after editing pyproject.toml. requirements.lock = runtime only, for the composer image
python-lock: deps-tools
	$(MISE) exec -- uv pip compile pyproject.toml --upgrade --universal --python-version 3.13 \
		--exclude-newer $(PYTHON_LOCK_CUTOFF) -o requirements.lock
	$(MISE) exec -- uv pip compile pyproject.toml --upgrade --extra dev --universal --python-version 3.13 \
		--exclude-newer $(PYTHON_LOCK_CUTOFF) -o requirements-dev.lock


# ==========================================
# === TESTING & LINTING ====================
# ==========================================

lint: agent-format-check
	ruff check services tests
	ruff format --check services tests
	mypy services/composer
	golangci-lint run ./services/... ./tests/...

format: agent-format
	ruff format services tests
	golangci-lint fmt ./services/... ./tests/...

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

# real binary vs a mock CP (SYNTHETIC + nvml-mock), no cluster needed
test-agent-intg: agent-build
	$(AGENT_RUN) sh -c 'cd $(AGENT_REPO) && PYTHONPATH=.:gen/python AEGIS_AGENT_BIN=$(AGENT_DIR)/out/build/debug/aegis-agent \
		python -m pytest -o addopts="" -p no:cacheprovider $(PYTEST_FLAGS) -m integration tests/integration/agent'

test-control-plane: test-control-plane-unit test-control-plane-intg

test-control-plane-unit:
	go clean -testcache
	go run gotest.tools/gotestsum@$(GOTESTSUM_VERSION) $(GOTESTSUM_FLAGS) -- ./services/control-plane/...

test-control-plane-intg:
	./tests/integration/testutils/ensure_test_infra.py
	go run gotest.tools/gotestsum@$(GOTESTSUM_VERSION) $(GOTESTSUM_FLAGS) -- -count=1 -p 1 -tags=integration -run ^TestIntegration_ ./services/control-plane/internal/server/... ./services/control-plane/internal/incident/...

test-sink: test-sink-unit test-sink-intg

test-sink-unit:
	go run gotest.tools/gotestsum@$(GOTESTSUM_VERSION) $(GOTESTSUM_FLAGS) -- ./services/sink/...

test-sink-intg:
	./tests/integration/testutils/ensure_test_infra.py
	go run gotest.tools/gotestsum@$(GOTESTSUM_VERSION) $(GOTESTSUM_FLAGS) -- -count=1 -tags=integration -run ^TestIntegration_ ./services/sink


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
# runs in the builder image with the repo mounted. AGENT_NATIVE=1 uses the host toolchain
# (gcc 14 + `mise run vcpkg-bootstrap`)
AGENT_DIR := services/agent
AGENT_BUILDER_IMAGE ?= aegis-agent-builder:dev
AGENT_NATIVE ?= 0
FUZZ_SECONDS ?= 60
ifeq ($(AGENT_NATIVE),1)
AGENT_REPO := $(CURDIR)
# cmake treats any VERBOSE (even 0) as on
AGENT_RUN := cd $(AGENT_DIR) && env -u VERBOSE
AGENT_BUILDER_DEP :=
else
AGENT_REPO := /src
AGENT_RUN := docker run --rm -v $(CURDIR):/src -w /src/$(AGENT_DIR) -e HOME=/tmp -u $$(id -u):$$(id -g) $(AGENT_BUILDER_IMAGE)
AGENT_BUILDER_DEP := agent-builder
endif

agent-builder: deps-buildx
	docker build -f $(AGENT_DIR)/Dockerfile --target deps -t $(AGENT_BUILDER_IMAGE) .

agent-proto: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'cmake --preset debug >/dev/null && cmake --build --preset debug --target aegis_proto'

agent-build: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'cmake --preset debug && cmake --build --preset debug'

agent-test: agent-build
	$(AGENT_RUN) ctest --preset debug

agent-asan: $(AGENT_BUILDER_DEP)
	$(AGENT_RUN) sh -c 'cmake --preset asan-ubsan && cmake --build --preset asan-ubsan && ctest --preset asan-ubsan'

# setarch -R needs the personality syscall, docker's default seccomp blocks it
agent-tsan: $(AGENT_BUILDER_DEP)
	$(subst docker run ,docker run --security-opt seccomp=unconfined ,$(AGENT_RUN)) sh -c 'cmake --preset tsan && cmake --build --preset tsan && ctest --preset tsan'

# tidy takes 1-2 GB per process; 2 keeps a small colima VM alive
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

agent-image: deps-buildx
	docker build -f $(AGENT_DIR)/Dockerfile -t aegis-agent:dev .


# ==========================================
# === GPU MOCK (nvml-mock) =================
# ==========================================
# agents on nvml-mock GPUs (profile in infra/helm/aegis/files/gpu-mock). faults:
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
	@if [ ! -x "$(SCENARIO_VENV)/bin/python" ]; then \
		echo "Bootstrapping scenario runner environment..."; \
		$(MAKE) deps-scenario; \
	fi
	@$(SCENARIO_VENV)/bin/python3 scripts/scenario-runner/runner.py --file $(FILE) $(ARGS)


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

# syntax=docker/dockerfile:1.7
#
# Build context is the repo root (the agent needs proto/ and contracts/):
#   docker build -f services/agent/Dockerfile -t aegis-agent:dev .
#
# Stages:
#   builder  pinned toolchain + vcpkg + python test deps. `make agent-*` runs in this image.
#   deps     third-party C++ deps prebuilt into /opt/vcpkg_installed (the slow part, cached as a layer)
#   build    release build of aegis-agent
#   runtime  distroless, non-root, read-only rootfs friendly

ARG DEBIAN_IMAGE=debian:trixie-20261005-slim@sha256:a29215f6a35e51e22adffa17f89e9d2ef06214e64a2bad10d765c46aea49f11f
ARG NVML_MOCK_IMAGE=ghcr.io/nvidia/nvml-mock:0.6.0@sha256:ef08b511cf20ea55f49fee7dcf2b97ec252d4107968e1c08dd450643e89b981d
ARG RUNTIME_IMAGE=gcr.io/distroless/cc-debian13@sha256:08476c244888bfb425bae1ae4dd7c17f093e972aab8426883d97f3c6f280f7c1

FROM ${DEBIAN_IMAGE} AS builder

# apt comes from a dated snapshot so a rebuild next year installs the same packages.
# Plain http is fine here: apt still verifies the archive signatures.
ARG DEBIAN_SNAPSHOT=20261005T000000Z
RUN rm -f /etc/apt/sources.list.d/debian.sources \
 && printf '%s\n' \
    "deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/${DEBIAN_SNAPSHOT} trixie main" \
    "deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/${DEBIAN_SNAPSHOT} trixie-updates main" \
    "deb [check-valid-until=no] http://snapshot.debian.org/archive/debian-security/${DEBIAN_SNAPSHOT} trixie-security main" \
    > /etc/apt/sources.list \
 && apt-get -o Acquire::Retries=5 update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      build-essential ca-certificates curl git ninja-build pkg-config \
      zip unzip tar perl linux-libc-dev autoconf automake libtool \
      clang-19 clang-tidy-19 libclang-rt-19-dev \
      python3 python3-venv \
 && rm -rf /var/lib/apt/lists/*

# vcpkg 2026.07.29 needs CMake >= 4 (string(JSON STRING_ENCODE)); trixie ships 3.31. Same version
# as mise.toml so host and container builds agree.
ARG CMAKE_VERSION=4.4.4
ARG CMAKE_SHA256_X86_64=e5bb807f7728cb60cd8b27ebc97a2edb469b68655f21e844a600c3575b76f5bb
ARG CMAKE_SHA256_AARCH64=a1b6cc63636a0e55c63257cf3315a8a5f129e42fade25db1afea4ff8ab06f25e
RUN set -eu; arch="$(uname -m)"; \
    case "$arch" in x86_64) sum="${CMAKE_SHA256_X86_64}" ;; aarch64) sum="${CMAKE_SHA256_AARCH64}" ;; *) exit 1 ;; esac; \
    curl -fsSL -o /tmp/cmake.tgz "https://github.com/Kitware/CMake/releases/download/v${CMAKE_VERSION}/cmake-${CMAKE_VERSION}-linux-${arch}.tar.gz"; \
    echo "${sum}  /tmp/cmake.tgz" | sha256sum -c -; \
    tar -xzf /tmp/cmake.tgz -C /opt; ln -s "/opt/cmake-${CMAKE_VERSION}-linux-${arch}" /opt/cmake; rm /tmp/cmake.tgz
ENV PATH=/opt/cmake/bin:${PATH}

# vcpkg at tag 2026.07.29. The baseline in services/agent/vcpkg.json must point at the same commit.
ARG VCPKG_COMMIT=9e593bb18ea69cc5095e012465dcd675a822ed0d
ENV VCPKG_ROOT=/opt/vcpkg \
    VCPKG_DISABLE_METRICS=1 \
    VCPKG_FORCE_SYSTEM_BINARIES=1
RUN git clone --filter=blob:none https://github.com/microsoft/vcpkg.git "${VCPKG_ROOT}" \
 && git -C "${VCPKG_ROOT}" checkout --quiet "${VCPKG_COMMIT}" \
 && "${VCPKG_ROOT}/bootstrap-vcpkg.sh" -disableMetrics

# Python for the black-box integration tests, plus clang-format pinned to the same wheel mise uses
# on the host, so formatting never depends on which machine ran it.
COPY tests/integration/agent/requirements.txt /tmp/agent-test-requirements.txt
RUN python3 -m venv /opt/aegis-py \
 && /opt/aegis-py/bin/pip install --no-cache-dir --no-deps -r /tmp/agent-test-requirements.txt clang-format==23.1.3 \
 && /opt/aegis-py/bin/pip check
ENV PATH=/opt/aegis-py/bin:${PATH}

# Test-only: nvml-mock's libnvidia-ml.so and nvml-mock-ctl, so the black-box tests can run the
# agent's real NVML path on simulated GPUs without a cluster (tests/integration/agent). Never
# copied into the runtime image.
FROM ${NVML_MOCK_IMAGE} AS nvml-mock

FROM builder AS deps
WORKDIR /opt/aegis-deps
COPY services/agent/vcpkg.json ./
COPY services/agent/cmake/triplets/ triplets/
RUN --mount=type=cache,target=/root/.cache/vcpkg \
    "${VCPKG_ROOT}/vcpkg" install \
      --x-install-root=/opt/vcpkg_installed \
      --overlay-triplets=triplets \
      --triplet=aegis-linux-release --host-triplet=aegis-linux-release \
      --clean-after-build \
 && chmod -R a+rX /opt/vcpkg_installed
# CMakeLists.txt picks this up and skips manifest installs, so every preset reuses the prebuilt deps.
ENV VCPKG_INSTALLED_DIR=/opt/vcpkg_installed
# After the slow layer so a mock bump doesn't rebuild gRPC.
COPY --from=nvml-mock /usr/local/lib/libnvidia-ml.so.1 /opt/nvml-mock/lib/libnvidia-ml.so.1
COPY --from=nvml-mock /usr/local/bin/nvml-mock-ctl /opt/nvml-mock/bin/nvml-mock-ctl
ENV AEGIS_TEST_NVML_MOCK_LIB=/opt/nvml-mock/lib/libnvidia-ml.so.1 \
    AEGIS_TEST_NVML_MOCK_CTL=/opt/nvml-mock/bin/nvml-mock-ctl

FROM deps AS build
WORKDIR /src
COPY proto/ proto/
COPY contracts/ contracts/
COPY services/agent/ services/agent/
WORKDIR /src/services/agent
RUN cmake --preset release \
 && cmake --build --preset release \
 && install -D -m 0755 out/build/release/aegis-agent /out/aegis-agent

# Only the DCGM client library is needed: the agent dlopen()s it and talks to a remote nv-hostengine.
# libdcgm 4.7.0-1 is the earliest release that runs diagnostics on MIG-enabled GPUs.
FROM builder AS dcgm
ARG TARGETARCH
ARG DCGM_VERSION=4.7.0-1
RUN set -eu; \
    case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
      amd64) repo=x86_64; arch=amd64 ;; \
      arm64) repo=sbsa;   arch=arm64 ;; \
      *) echo "unsupported arch" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /tmp/libdcgm.deb \
      "https://developer.download.nvidia.com/compute/cuda/repos/debian13/${repo}/libdcgm_${DCGM_VERSION}_${arch}.deb"; \
    dpkg-deb -x /tmp/libdcgm.deb /tmp/libdcgm; \
    mkdir -p /out/lib; \
    find /tmp/libdcgm -name 'libdcgm.so.4*' -exec cp -a {} /out/lib/ \;; \
    test -e /out/lib/libdcgm.so.4

FROM ${RUNTIME_IMAGE} AS runtime
COPY --from=dcgm /out/lib/ /usr/local/lib/aegis/
COPY --from=build /out/aegis-agent /usr/local/bin/aegis-agent
ENV AEGIS_DCGM_LIBRARY_PATH=/usr/local/lib/aegis/libdcgm.so.4
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s CMD ["/usr/local/bin/aegis-agent", "--healthcheck"]
ENTRYPOINT ["/usr/local/bin/aegis-agent"]

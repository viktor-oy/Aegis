# Context is the repo root (needs proto/ and contracts/): docker build -f services/agent/Dockerfile .
# builder: toolchain + vcpkg (`make agent-*` runs here), deps: prebuilt C++ deps (slow, cached),
# build: release binary, runtime: distroless, non-root

ARG DEBIAN_IMAGE=debian:trixie-20261005-slim@sha256:a29215f6a35e51e22adffa17f89e9d2ef06214e64a2bad10d765c46aea49f11f
ARG NVML_MOCK_IMAGE=ghcr.io/nvidia/nvml-mock:0.6.0@sha256:ef08b511cf20ea55f49fee7dcf2b97ec252d4107968e1c08dd450643e89b981d
ARG RUNTIME_IMAGE=gcr.io/distroless/cc-debian13@sha256:08476c244888bfb425bae1ae4dd7c17f093e972aab8426883d97f3c6f280f7c1

FROM ${DEBIAN_IMAGE} AS builder

# dated snapshot so rebuilds get the same packages; plain http is fine, apt checks signatures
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

# vcpkg 2026.07.29 needs CMake >= 4, trixie has 3.31. Same version as mise.toml
ARG CMAKE_VERSION=4.4.4
ARG CMAKE_SHA256_X86_64=e5bb807f7728cb60cd8b27ebc97a2edb469b68655f21e844a600c3575b76f5bb
ARG CMAKE_SHA256_AARCH64=a1b6cc63636a0e55c63257cf3315a8a5f129e42fade25db1afea4ff8ab06f25e
RUN set -eu; arch="$(uname -m)"; \
    case "$arch" in x86_64) sum="${CMAKE_SHA256_X86_64}" ;; aarch64) sum="${CMAKE_SHA256_AARCH64}" ;; *) exit 1 ;; esac; \
    curl -fsSL -o /tmp/cmake.tgz "https://github.com/Kitware/CMake/releases/download/v${CMAKE_VERSION}/cmake-${CMAKE_VERSION}-linux-${arch}.tar.gz"; \
    echo "${sum}  /tmp/cmake.tgz" | sha256sum -c -; \
    tar -xzf /tmp/cmake.tgz -C /opt; ln -s "/opt/cmake-${CMAKE_VERSION}-linux-${arch}" /opt/cmake; rm /tmp/cmake.tgz
ENV PATH=/opt/cmake/bin:${PATH}

# tag 2026.07.29, same commit as the vcpkg.json baseline
ARG VCPKG_COMMIT=9e593bb18ea69cc5095e012465dcd675a822ed0d
ENV VCPKG_ROOT=/opt/vcpkg \
    VCPKG_DISABLE_METRICS=1 \
    VCPKG_FORCE_SYSTEM_BINARIES=1
RUN git clone --filter=blob:none https://github.com/microsoft/vcpkg.git "${VCPKG_ROOT}" \
 && git -C "${VCPKG_ROOT}" checkout --quiet "${VCPKG_COMMIT}" \
 && "${VCPKG_ROOT}/bootstrap-vcpkg.sh" -disableMetrics

# python for the black-box tests, and a pinned clang-format so formatting doesn't depend on the machine
COPY tests/integration/agent/requirements.txt /tmp/agent-test-requirements.txt
RUN python3 -m venv /opt/aegis-py \
 && /opt/aegis-py/bin/pip install --no-cache-dir --no-deps -r /tmp/agent-test-requirements.txt clang-format==23.1.3 \
 && /opt/aegis-py/bin/pip check
ENV PATH=/opt/aegis-py/bin:${PATH}

# test-only: nvml-mock's libnvidia-ml.so and nvml-mock-ctl for the black-box tests, never in runtime
FROM ${NVML_MOCK_IMAGE} AS nvml-mock

# NVML/DCGM headers for the build, libdcgm (dlopen()ed) for runtime. DCGM 4.7 is the first with MIG diags
FROM builder AS nvidia
ARG TARGETARCH
RUN set -eu; \
    case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
      amd64) repo=x86_64 arch=amd64 \
             nvml=aebb99f3300c7705e07d04aa753a609b480facd95fb5465db93ba30ed9fd52cf \
             dcgm_dev=8cc87f30ecc4db206b8916d6a0487f22321ae73f290e494d4ee0a54e98ad217f \
             dcgm=514701e86f9c156653bd62f9f2a96be89c15f3b20f2ba2225d3360be4d6a1634 ;; \
      arm64) repo=sbsa arch=arm64 \
             nvml=6360d40de1676871758bf4e3b79c0287477420f5fb6f7db0f9b4f6582521fba3 \
             dcgm_dev=650dd3ff009d9b04ad7784a7b15df1fbfb6bb20abba46da84b409af97cc0b7bc \
             dcgm=06548e9a79d71229854f8b0996c7d158fcce02f3d03efe4670ff1148c185eb40 ;; \
      *) echo "unsupported arch" >&2; exit 1 ;; \
    esac; \
    fetch() { \
      curl -fsSL -o /tmp/p.deb "https://developer.download.nvidia.com/compute/cuda/repos/debian13/${repo}/$1_${arch}.deb"; \
      echo "$2  /tmp/p.deb" | sha256sum -c -; \
      dpkg-deb -x /tmp/p.deb /tmp/x; }; \
    fetch cuda-nvml-dev-13-4_13.4.92-1 "$nvml"; \
    fetch datacenter-gpu-manager-4-dev_4.7.0-1 "$dcgm_dev"; \
    fetch libdcgm_4.7.0-1 "$dcgm"; \
    mkdir -p /out/include /out/lib; \
    cp /tmp/x/usr/local/cuda-13.4/targets/*/include/nvml.h /tmp/x/usr/include/datacenter-gpu-manager-4/dcgm_*.h /out/include/; \
    cp -a /tmp/x/usr/lib/*/libdcgm.so.4* /out/lib/; \
    test -e /out/lib/libdcgm.so.4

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
# CMakeLists.txt skips manifest installs when this is set
ENV VCPKG_INSTALLED_DIR=/opt/vcpkg_installed
# after the slow layer, so a mock or header bump doesn't rebuild gRPC
COPY --from=nvml-mock /usr/local/lib/libnvidia-ml.so.1 /opt/nvml-mock/lib/libnvidia-ml.so.1
COPY --from=nvml-mock /usr/local/bin/nvml-mock-ctl /opt/nvml-mock/bin/nvml-mock-ctl
# a default system include dir: no CMake include paths, and their warnings stay out of ours
COPY --from=nvidia /out/include/ /usr/local/include/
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

FROM ${RUNTIME_IMAGE} AS runtime
COPY --from=nvidia /out/lib/ /usr/local/lib/aegis/
COPY --from=build /out/aegis-agent /usr/local/bin/aegis-agent
ENV AEGIS_DCGM_LIBRARY_PATH=/usr/local/lib/aegis/libdcgm.so.4
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s CMD ["/usr/local/bin/aegis-agent", "--healthcheck"]
ENTRYPOINT ["/usr/local/bin/aegis-agent"]

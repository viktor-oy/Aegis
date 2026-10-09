# Context is the repo root: docker build -f services/agent/Dockerfile .
# builder: toolchain + vcpkg (`make agent-*` runs here), deps: prebuilt C++ deps (slow, cached)

ARG DEBIAN_IMAGE=debian:trixie-20261005-slim@sha256:a29215f6a35e51e22adffa17f89e9d2ef06214e64a2bad10d765c46aea49f11f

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

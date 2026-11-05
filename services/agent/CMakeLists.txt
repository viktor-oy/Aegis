cmake_minimum_required(VERSION 3.28)

# --- vcpkg wiring (must happen before project()) -------------------------------------------------
# Every build uses the same release-only triplet as host and target; see cmake/triplets.
set(VCPKG_OVERLAY_TRIPLETS "${CMAKE_CURRENT_SOURCE_DIR}/cmake/triplets" CACHE STRING "")
set(VCPKG_TARGET_TRIPLET "aegis-linux-release" CACHE STRING "")
set(VCPKG_HOST_TRIPLET "aegis-linux-release" CACHE STRING "")
# The builder image ships the deps prebuilt; reuse them instead of rebuilding gRPC per preset.
if(DEFINED ENV{VCPKG_INSTALLED_DIR} AND NOT DEFINED VCPKG_INSTALLED_DIR)
  set(VCPKG_INSTALLED_DIR "$ENV{VCPKG_INSTALLED_DIR}" CACHE PATH "Prebuilt vcpkg dependencies")
  set(VCPKG_MANIFEST_INSTALL OFF CACHE BOOL "")
endif()

project(aegis_agent VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

option(AEGIS_BUILD_TESTS "Build unit tests and benchmarks" ON)
option(AEGIS_WERROR "Treat warnings as errors" ON)
option(AEGIS_CLANG_TIDY "Run clang-tidy while compiling" OFF)
option(AEGIS_FUZZ "Build libFuzzer targets (clang only)" OFF)
set(AEGIS_SANITIZE "" CACHE STRING "Comma separated -fsanitize list, e.g. address,undefined or thread")
set(AEGIS_REPO_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../.." CACHE PATH "Monorepo root (proto/, contracts/)")

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
include(AegisFlags)

find_package(Threads REQUIRED)
find_package(absl CONFIG REQUIRED)
find_package(protobuf CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(re2 CONFIG REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(httplib CONFIG REQUIRED)

if(AEGIS_CLANG_TIDY)
  find_program(AEGIS_CLANG_TIDY_EXE NAMES clang-tidy-19 clang-tidy REQUIRED)
  set(CMAKE_CXX_CLANG_TIDY "${AEGIS_CLANG_TIDY_EXE};--quiet")
endif()

# --- generated code ------------------------------------------------------------------------------
include(AegisProto)
include(AegisRedactionSpec)

# --- core: everything that is not vendor specific -----------------------------------------------
add_library(aegis_core STATIC
  src/admin/admin_server.cc
  src/artifacts/artifact_store.cc
  src/artifacts/summarizer.cc
  src/artifacts/xid.cc
  src/common/json.cc
  src/common/time.cc
  src/config/config.cc
  src/config/env.cc
  src/diag/diagnostic_buffer.cc
  src/gpu/provider.cc
  src/gpu/types.cc
  src/health/health.cc
  src/identity/identity.cc
  src/log/log.cc
  src/sanitize/pseudonymizer.cc
  src/sanitize/sanitizer.cc
  src/sdc/sdc_scheduler.cc
  src/sdc/sdc_tracker.cc
  src/sim/simulation.cc
  src/transport/backoff.cc
  src/transport/discovery.cc
  src/transport/stream_client.cc
  src/transport/telemetry_mapper.cc
)
target_include_directories(aegis_core PUBLIC src)
target_link_libraries(aegis_core
  PUBLIC aegis_proto aegis_redaction_spec absl::status absl::statusor absl::strings absl::time
         absl::synchronization absl::random_random gRPC::grpc++ Threads::Threads
  PRIVATE re2::re2 OpenSSL::Crypto httplib::httplib)
aegis_target_flags(aegis_core)
# GCC 14 at -O2/-O3 reports "potential null pointer dereference" inside abseil's Cord iterator once
# it's inlined into grpc::ProtoBufferWriter::WriteCord. The diagnostic comes from the optimiser, so
# -isystem doesn't hide it. This file is the only one that instantiates the writer.
set_source_files_properties(src/transport/stream_client.cc PROPERTIES COMPILE_OPTIONS -Wno-null-dereference)

# --- vendor packages: each one exposes a single factory header -----------------------------------
add_library(aegis_gpu_nvidia STATIC
  src/gpu/nvidia/nvidia_provider.cc
  src/gpu/nvidia/internal/dcgm_api.cc
  src/gpu/nvidia/internal/dcgm_sdc_probe.cc
  src/gpu/nvidia/internal/nvml_api.cc
  src/gpu/nvidia/internal/nvml_device.cc
  src/gpu/nvidia/internal/state_dump.cc
  src/gpu/nvidia/internal/xid_watcher.cc
)
target_link_libraries(aegis_gpu_nvidia PUBLIC aegis_core PRIVATE ${CMAKE_DL_LIBS})
# The vendored NVIDIA headers are C and full of things our warning set dislikes.
target_include_directories(aegis_gpu_nvidia SYSTEM PRIVATE third_party/nvml third_party/dcgm)
aegis_target_flags(aegis_gpu_nvidia)

add_library(aegis_gpu_synthetic STATIC
  src/gpu/synthetic/synthetic_provider.cc
)
target_link_libraries(aegis_gpu_synthetic PUBLIC aegis_core)
aegis_target_flags(aegis_gpu_synthetic)

# --- application wiring --------------------------------------------------------------------------
add_library(aegis_app STATIC
  src/app/agent.cc
  src/app/collector.cc
  src/gpu/registry.cc
)
target_link_libraries(aegis_app PUBLIC aegis_core aegis_gpu_nvidia aegis_gpu_synthetic)
aegis_target_flags(aegis_app)

add_executable(aegis-agent src/main.cc)
target_link_libraries(aegis-agent PRIVATE aegis_app)
aegis_target_flags(aegis-agent)

if(AEGIS_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
  add_subdirectory(bench)
endif()
if(AEGIS_FUZZ)
  add_subdirectory(tests/fuzz)
endif()

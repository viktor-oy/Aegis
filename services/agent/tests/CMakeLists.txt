find_package(GTest CONFIG REQUIRED)
include(GoogleTest)

add_executable(aegis_agent_tests
  unit/admin_server_test.cc
  unit/artifact_store_test.cc
  unit/bounded_queue_test.cc
  unit/collector_test.cc
  unit/config_test.cc
  unit/dcgm_probe_test.cc
  unit/diagnostic_buffer_test.cc
  unit/discovery_backoff_test.cc
  unit/health_test.cc
  unit/identity_test.cc
  unit/json_test.cc
  unit/nvidia_provider_test.cc
  unit/pseudonymizer_test.cc
  unit/registry_test.cc
  unit/sanitizer_test.cc
  unit/sdc_scheduler_test.cc
  unit/sdc_tracker_test.cc
  unit/stream_client_test.cc
  unit/summarizer_test.cc
  unit/synthetic_provider_test.cc
  unit/telemetry_mapper_test.cc
  unit/time_test.cc
)
target_link_libraries(aegis_agent_tests PRIVATE aegis_app httplib::httplib GTest::gtest_main GTest::gmock)
# Package internals are visible to tests on purpose (fake NVML/DCGM tables), nowhere else.
target_include_directories(aegis_agent_tests SYSTEM PRIVATE ${CMAKE_SOURCE_DIR}/third_party/nvml
                                                          ${CMAKE_SOURCE_DIR}/third_party/dcgm)
target_compile_definitions(aegis_agent_tests PRIVATE
  AEGIS_REDACTION_VECTORS="${AEGIS_REPO_ROOT}/contracts/redaction/vectors.json")
aegis_target_flags(aegis_agent_tests)
if(AEGIS_SANITIZE MATCHES "thread")
  # TSan's shadow memory can't cope with the mmap randomization of recent kernels (6.x, 32+ bits):
  # "unexpected memory mapping". Run the tests with ASLR off; see `make agent-tsan`.
  set_target_properties(aegis_agent_tests PROPERTIES CROSSCOMPILING_EMULATOR "setarch;-R")
endif()
# Under TSan, skip the tests whose threads live inside gRPC / the HTTP server: vcpkg builds gRPC and
# abseil without TSan, so TSan can't see their internal locking and reports races in their frames
# that aren't real. Those tests still run under ASan/UBSan and the debug preset; TSan covers the
# agent's own synchronization (queue, health beats, SDC scheduler, collector, timestamper).
set(_aegis_test_filter "")
if(AEGIS_SANITIZE MATCHES "thread")
  set(_aegis_test_filter TEST_FILTER "-StreamClientTest.*:AdminTest.ServesHealthReadyAndBundleOverHttp:AdminTest.RejectsOversizedBodies")
endif()
# Discover at test time, not build time, so a sanitizer build never runs the binary while linking.
gtest_discover_tests(aegis_agent_tests DISCOVERY_MODE PRE_TEST DISCOVERY_TIMEOUT 60 ${_aegis_test_filter})

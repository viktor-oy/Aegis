find_package(GTest CONFIG REQUIRED)
include(GoogleTest)

add_executable(aegis_agent_tests
  unit/admin_server_test.cc
  unit/artifact_store_test.cc
  unit/bounded_queue_test.cc
  unit/collector_test.cc
  unit/config_test.cc
  unit/dcgm_probe_test.cc
  unit/discovery_backoff_test.cc
  unit/health_test.cc
  unit/identity_test.cc
  unit/json_test.cc
  unit/log_test.cc
  unit/nvidia_provider_test.cc
  unit/pseudonymizer_test.cc
  unit/registry_test.cc
  unit/sanitizer_test.cc
  unit/sdc_scheduler_test.cc
  unit/stream_client_test.cc
  unit/summarizer_test.cc
  unit/synthetic_provider_test.cc
  unit/telemetry_mapper_test.cc
  unit/time_test.cc
)
target_link_libraries(aegis_agent_tests PRIVATE aegis_app httplib::httplib GTest::gtest_main GTest::gmock)
target_compile_definitions(aegis_agent_tests PRIVATE
  AEGIS_REDACTION_VECTORS="${AEGIS_REPO_ROOT}/contracts/redaction/vectors.json")
aegis_target_flags(aegis_agent_tests)
if(AEGIS_SANITIZE MATCHES "thread")
  # TSan breaks on 6.x kernels' mmap randomization; run with ASLR off (make agent-tsan)
  set_target_properties(aegis_agent_tests PROPERTIES CROSSCOMPILING_EMULATOR "setarch;-R")
endif()
# vcpkg's gRPC and abseil aren't TSan-built, so TSan reports false races in their frames; skip
# the tests that run inside them (ASan and debug still cover them).
set(_aegis_test_filter "")
if(AEGIS_SANITIZE MATCHES "thread")
  set(_aegis_test_filter TEST_FILTER "-StreamClientTest.*:AdminTest.ServesHealthAndReadyOverHttp:AdminTest.RejectsOversizedBodies")
endif()
# discover at test time, so a sanitizer build never runs the binary while linking
gtest_discover_tests(aegis_agent_tests DISCOVERY_MODE PRE_TEST DISCOVERY_TIMEOUT 60 ${_aegis_test_filter})

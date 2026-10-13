find_package(GTest CONFIG REQUIRED)
include(GoogleTest)

add_executable(aegis_agent_tests
  unit/bounded_queue_test.cc
  unit/config_test.cc
  unit/health_test.cc
  unit/identity_test.cc
  unit/json_test.cc
  unit/pseudonymizer_test.cc
  unit/sanitizer_test.cc
  unit/summarizer_test.cc
  unit/time_test.cc
)
target_link_libraries(aegis_agent_tests PRIVATE aegis_core GTest::gtest_main GTest::gmock)
target_compile_definitions(aegis_agent_tests PRIVATE
  AEGIS_REDACTION_VECTORS="${AEGIS_REPO_ROOT}/contracts/redaction/vectors.json")
aegis_target_flags(aegis_agent_tests)
if(AEGIS_SANITIZE MATCHES "thread")
  # TSan breaks on 6.x kernels' mmap randomization; run with ASLR off (make agent-tsan)
  set_target_properties(aegis_agent_tests PROPERTIES CROSSCOMPILING_EMULATOR "setarch;-R")
endif()
# discover at test time, so a sanitizer build never runs the binary while linking
gtest_discover_tests(aegis_agent_tests DISCOVERY_MODE PRE_TEST DISCOVERY_TIMEOUT 60)

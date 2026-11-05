# libFuzzer targets; only built by the fuzz preset (clang). Run e.g.
#   out/build/fuzz/tests/fuzz/sanitizer_fuzz -max_total_time=60
foreach(target sanitizer_fuzz summarizer_fuzz)
  add_executable(${target} ${target}.cc)
  target_link_libraries(${target} PRIVATE aegis_core)
  target_compile_options(${target} PRIVATE -fsanitize=fuzzer,address,undefined)
  target_link_options(${target} PRIVATE -fsanitize=fuzzer,address,undefined)
endforeach()

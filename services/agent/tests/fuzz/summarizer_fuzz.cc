#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string_view>

#include "artifacts/summarizer.h"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  const std::string_view in(reinterpret_cast<const char*>(data), size);  // NOLINT
  const std::string s = aegis::SummarizeStacktrace(in, 2048);
  if (s.size() > 2048) {
    std::fprintf(stderr, "invariant violated: summary is %zu bytes, cap is 2048\n", s.size());
    std::abort();  // not __builtin_trap(): libFuzzer saves the input on SIGABRT
  }
  return 0;
}

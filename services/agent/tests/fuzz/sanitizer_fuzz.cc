#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string_view>

#include "sanitize/sanitizer.h"

// Hostile input straight from a crashing process: anything goes. The invariants we care about:
// no crash, valid UTF-8 out, no line over the cap.

namespace {
// abort(), not __builtin_trap(): libFuzzer handles SIGABRT and saves the input; SIGTRAP just
// kills the process and the reproducer is gone.
[[noreturn]] void Violated(const char* what) {
  std::fprintf(stderr, "invariant violated: %s\n", what);
  std::abort();
}
}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  static const auto* sanitizer = aegis::Sanitizer::Create()->release();
  const std::string_view in(reinterpret_cast<const char*>(data), size);  // NOLINT
  const aegis::SanitizeResult r = sanitizer->Sanitize(in);
  if (aegis::RepairUtf8(r.text) != r.text) Violated("output is not valid UTF-8");
  std::size_t line = 0;
  for (const char c : r.text) {
    line = c == '\n' ? 0 : line + 1;
    if (line > 512 + 32) Violated("line longer than the cap");
  }
  return 0;
}

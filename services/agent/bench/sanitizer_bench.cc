#include <benchmark/benchmark.h>

#include "absl/strings/str_cat.h"
#include "sanitize/sanitizer.h"

namespace {

// Rough throughput on a stack-trace-shaped input with a few secrets sprinkled in. Matters
// because every artifact refresh goes through here on the collector thread.
std::string Trace(std::size_t frames) {
  std::string s = "Traceback (most recent call last):\n";
  for (std::size_t i = 0; i < frames; ++i) {
    absl::StrAppend(&s, "  File \"/home/alice/serve/model.py\", line ", i, ", in forward peer=10.0.0.", i % 250, "\n");
  }
  absl::StrAppend(&s, "RuntimeError: token=abcd1234efgh for bob@example.com\n");
  return s;
}

void BM_Sanitize(benchmark::State& state) {
  const auto sanitizer = *aegis::Sanitizer::Create();
  const std::string input = Trace(static_cast<std::size_t>(state.range(0)));
  for (auto _ : state) benchmark::DoNotOptimize(sanitizer->Sanitize(input));
  state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(input.size()));
}
BENCHMARK(BM_Sanitize)->Arg(10)->Arg(200);

}  // namespace

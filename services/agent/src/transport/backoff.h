#pragma once

#include <cstdint>
#include <optional>
#include <random>

#include "absl/time/time.h"

namespace aegis {

// "Full Jitter" from the AWS architecture blog: sleep = uniform(0, min(cap, base * 2^attempt)).
// Same parameters and attempt counting as the Python agent (first upper bound is 2*base).
class FullJitterBackoff {
 public:
  explicit FullJitterBackoff(absl::Duration base = absl::Milliseconds(250), absl::Duration cap = absl::Seconds(15),
                             std::optional<uint64_t> seed = std::nullopt);

  absl::Duration NextSleep();
  void Reset() { attempt_ = 0; }
  [[nodiscard]] int attempt() const { return attempt_; }
  [[nodiscard]] absl::Duration UpperBound(int attempt) const;

 private:
  absl::Duration base_;
  absl::Duration cap_;
  int attempt_ = 0;
  std::mt19937_64 rng_;
};

}  // namespace aegis

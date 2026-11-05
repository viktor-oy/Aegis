#include "transport/backoff.h"

#include <algorithm>

namespace aegis {

FullJitterBackoff::FullJitterBackoff(absl::Duration base, absl::Duration cap, std::optional<uint64_t> seed)
    : base_(base), cap_(cap), rng_(seed.value_or(std::random_device{}())) {}

absl::Duration FullJitterBackoff::UpperBound(int attempt) const {
  // Clamp the exponent: 2^62 * 250ms overflows long before it matters, the cap wins anyway.
  const int exp = std::clamp(attempt, 0, 30);
  return std::min(cap_, base_ * static_cast<double>(uint64_t{1} << exp));
}

absl::Duration FullJitterBackoff::NextSleep() {
  ++attempt_;
  std::uniform_real_distribution<double> dist(0.0, 1.0);
  return UpperBound(attempt_) * dist(rng_);
}

}  // namespace aegis

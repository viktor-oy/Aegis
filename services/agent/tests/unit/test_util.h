#pragma once

#include <chrono>
#include <mutex>

#include "absl/time/time.h"
#include "common/time.h"

namespace aegis::testing {

// A clock tests can move by hand, wall and steady independently (that's the point: NTP moves the
// wall clock around while the steady clock keeps going).
class FakeClock final : public Clock {
 public:
  explicit FakeClock(absl::Time start = absl::FromUnixSeconds(1791000000)) : wall_(start) {}
  [[nodiscard]] absl::Time Now() const override {
    std::lock_guard lock(mu_);
    return wall_;
  }
  [[nodiscard]] std::chrono::steady_clock::time_point Steady() const override {
    std::lock_guard lock(mu_);
    return steady_;
  }
  void Advance(absl::Duration d) {
    std::lock_guard lock(mu_);
    wall_ += d;
    steady_ += absl::ToChronoNanoseconds(d);
  }
  void StepWall(absl::Duration d) {
    std::lock_guard lock(mu_);
    wall_ += d;
  }

 private:
  mutable std::mutex mu_;
  absl::Time wall_;
  std::chrono::steady_clock::time_point steady_{std::chrono::hours(1000)};
};

}  // namespace aegis::testing

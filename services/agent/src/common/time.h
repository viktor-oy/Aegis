#pragma once

#include <chrono>
#include <mutex>
#include <string>

#include "absl/time/clock.h"
#include "absl/time/time.h"

namespace aegis {

// wall and steady time behind one interface, so tests can move clocks
class Clock {
 public:
  virtual ~Clock() = default;
  [[nodiscard]] virtual absl::Time Now() const = 0;
  [[nodiscard]] virtual std::chrono::steady_clock::time_point Steady() const = 0;
};

class SystemClock final : public Clock {
 public:
  [[nodiscard]] absl::Time Now() const override { return absl::Now(); }
  [[nodiscard]] std::chrono::steady_clock::time_point Steady() const override {
    return std::chrono::steady_clock::now();
  }
  static const SystemClock& Instance();
};

// The CP drops any sample not newer than the last one, and NTP can step the wall clock back. So each
// stamp is >= 1us after the previous one; after a step back they crawl until wall time catches up.
class MonotonicTimestamper {
 public:
  explicit MonotonicTimestamper(const Clock& clock) : clock_(clock) {}
  absl::Time Next();

 private:
  const Clock& clock_;
  std::mutex mu_;
  absl::Time last_ = absl::InfinitePast();
};

// RFC 3339 UTC with microseconds ("2026-10-09T12:00:00.000123Z"), parsed by the CP as RFC3339Nano
std::string FormatRfc3339(absl::Time t);

}  // namespace aegis

#pragma once

#include <chrono>
#include <mutex>
#include <string>

#include "absl/time/clock.h"
#include "absl/time/time.h"

namespace aegis {

// Wall and monotonic time behind one seam, so tests can step clocks backwards and forwards.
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

// The control plane uses agent timestamps as a strict sequence: Window::IsFresh drops anything
// that is not newer than the previous sample. Wall clocks get stepped backwards by NTP, and when
// that happened the CP silently dropped every sample until the clock caught up, which then
// looked like a missed heartbeat. So we never hand out a timestamp that isn't at least 1us
// after the last one. Under a step back the stamps just crawl forward until wall time catches up.
class MonotonicTimestamper {
 public:
  explicit MonotonicTimestamper(const Clock& clock) : clock_(clock) {}
  absl::Time Next();

 private:
  const Clock& clock_;
  std::mutex mu_;
  absl::Time last_ = absl::InfinitePast();
};

// RFC 3339, UTC, microsecond precision ("2026-10-09T12:00:00.000123Z"). Go's RFC3339Nano parser
// on the CP side accepts this.
std::string FormatRfc3339(absl::Time t);

}  // namespace aegis

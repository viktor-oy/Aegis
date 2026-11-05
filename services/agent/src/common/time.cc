#include "common/time.h"

namespace aegis {

const SystemClock& SystemClock::Instance() {
  static const SystemClock clock;
  return clock;
}

absl::Time MonotonicTimestamper::Next() {
  const absl::Time now = absl::Floor(clock_.Now() - absl::UnixEpoch(), absl::Microseconds(1)) + absl::UnixEpoch();
  std::lock_guard lock(mu_);
  last_ = now > last_ ? now : last_ + absl::Microseconds(1);
  return last_;
}

std::string FormatRfc3339(absl::Time t) {
  return absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", t, absl::UTCTimeZone());
}

}  // namespace aegis

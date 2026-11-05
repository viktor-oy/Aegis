#include "common/time.h"

#include <gtest/gtest.h>

#include "test_util.h"

namespace aegis {
namespace {

TEST(MonotonicTimestamper, FollowsWallClockNormally) {
  testing::FakeClock clock;
  MonotonicTimestamper ts(clock);
  const absl::Time a = ts.Next();
  clock.Advance(absl::Seconds(5));
  const absl::Time b = ts.Next();
  EXPECT_EQ(b - a, absl::Seconds(5));
}

// The CP drops any sample that isn't newer than the last one. An NTP step back must not turn
// into a run of "stale" samples (and from there into a false missed_heartbeat).
TEST(MonotonicTimestamper, NeverGoesBackwardsWhenWallClockSteps) {
  testing::FakeClock clock;
  MonotonicTimestamper ts(clock);
  const absl::Time before = ts.Next();
  clock.StepWall(-absl::Seconds(30));
  absl::Time prev = before;
  for (int i = 0; i < 100; ++i) {
    const absl::Time t = ts.Next();
    ASSERT_GT(t, prev);
    prev = t;
  }
  // Once the wall clock catches up, stamps track it again.
  clock.StepWall(absl::Seconds(60));
  EXPECT_EQ(ts.Next(), absl::Floor(clock.Now() - absl::UnixEpoch(), absl::Microseconds(1)) + absl::UnixEpoch());
}

TEST(MonotonicTimestamper, SameInstantStillStrictlyIncreasing) {
  testing::FakeClock clock;
  MonotonicTimestamper ts(clock);
  const absl::Time a = ts.Next();
  const absl::Time b = ts.Next();
  EXPECT_EQ(b - a, absl::Microseconds(1));
  // And the difference survives formatting, which is what the CP actually compares.
  EXPECT_LT(FormatRfc3339(a), FormatRfc3339(b));
}

TEST(FormatRfc3339, UtcMicroseconds) {
  const absl::Time t = absl::FromUnixMicros(1791000000123456);
  EXPECT_EQ(FormatRfc3339(t), "2026-10-03T04:00:00.123456Z");
}

}  // namespace
}  // namespace aegis

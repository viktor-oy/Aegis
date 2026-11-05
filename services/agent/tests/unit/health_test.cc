#include "health/health.h"

#include <gtest/gtest.h>

#include "absl/strings/match.h"
#include "test_util.h"

namespace aegis {
namespace {

TEST(HealthRegistry, StalledThreadFailsLiveness) {
  testing::FakeClock clock;
  HealthRegistry h(clock);
  auto& collector = h.RegisterBeat("collector", absl::Seconds(5));
  auto& stream = h.RegisterBeat("stream", absl::Seconds(10));
  EXPECT_TRUE(h.Liveness().ok);

  clock.Advance(absl::Seconds(16));  // > 3 periods for the collector only
  stream.Tick();
  const HealthReport r = h.Liveness();
  EXPECT_FALSE(r.ok);
  EXPECT_TRUE(absl::StrContains(r.ToJson(), R"("collector":{"status":"failing")"));
  EXPECT_TRUE(absl::StrContains(r.ToJson(), R"("stream":{"status":"ok")"));
  collector.Tick();
  EXPECT_TRUE(h.Liveness().ok);
}

TEST(HealthRegistry, BusyBudgetCoversLongLegitimateBlocks) {
  testing::FakeClock clock;
  HealthRegistry h(clock);
  auto& sdc = h.RegisterBeat("sdc", absl::Seconds(10));
  sdc.BusyFor(absl::Minutes(6));
  clock.Advance(absl::Minutes(5));
  EXPECT_TRUE(h.Liveness().ok);
  clock.Advance(absl::Minutes(2));
  EXPECT_FALSE(h.Liveness().ok);
}

TEST(HealthRegistry, ReadinessAggregatesDegradedAndFailing) {
  testing::FakeClock clock;
  HealthRegistry h(clock);
  h.RegisterReadiness("a", [] { return CheckResult::Ok(); });
  h.RegisterReadiness("b", [] { return CheckResult::Degraded("not connected"); });
  HealthReport r = h.Readiness();
  EXPECT_TRUE(r.ok);
  EXPECT_TRUE(r.degraded);
  EXPECT_TRUE(absl::StrContains(r.ToJson(), R"("status":"degraded")"));
  h.RegisterReadiness("c", [] { return CheckResult::Failing("no samples"); });
  r = h.Readiness();
  EXPECT_FALSE(r.ok);
  EXPECT_TRUE(r.ToJson().starts_with(R"({"status":"failing")"));
}

}  // namespace
}  // namespace aegis

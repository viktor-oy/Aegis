#include <gtest/gtest.h>

#include "transport/backoff.h"
#include "transport/discovery.h"

namespace aegis {
namespace {

// Ported from tests/unit/agent/test_backoff.py and test_client.py.
TEST(FullJitterBackoff, FirstSleepWithinTwiceBase) {
  FullJitterBackoff b(absl::Milliseconds(250), absl::Seconds(15), 7);
  const absl::Duration s = b.NextSleep();
  EXPECT_GE(s, absl::ZeroDuration());
  EXPECT_LE(s, absl::Milliseconds(500));
  EXPECT_EQ(b.attempt(), 1);
}

TEST(FullJitterBackoff, UpperBoundGrowsThenCaps) {
  FullJitterBackoff b(absl::Milliseconds(250), absl::Seconds(15), 7);
  EXPECT_LT(b.UpperBound(1), b.UpperBound(3));
  EXPECT_EQ(b.UpperBound(20), absl::Seconds(15));
  EXPECT_EQ(b.UpperBound(1000), absl::Seconds(15));  // no overflow
  for (int i = 0; i < 200; ++i) EXPECT_LE(b.NextSleep(), absl::Seconds(15));
}

TEST(FullJitterBackoff, ResetStartsOver) {
  FullJitterBackoff b(absl::Milliseconds(250), absl::Seconds(15), 7);
  b.NextSleep();
  b.NextSleep();
  b.Reset();
  EXPECT_EQ(b.attempt(), 0);
}

TEST(ControlPlaneDiscovery, RoundRobinOverBootstrap) {
  ControlPlaneDiscovery d({"url1", "url2"}, FullJitterBackoff({}, absl::Seconds(15), 1));
  EXPECT_EQ(d.NextTarget(), "url1");
  EXPECT_EQ(d.NextTarget(), "url2");
  EXPECT_EQ(d.NextTarget(), "url1");
}

TEST(ControlPlaneDiscovery, AcceptPinsAndRedirectOverrides) {
  ControlPlaneDiscovery d({"url1", "url2"}, FullJitterBackoff({}, absl::Seconds(15), 1));
  d.Accept("url2");
  EXPECT_EQ(d.NextTarget(), "url2");
  EXPECT_EQ(d.NextTarget(), "url2");
  d.Redirect("cp-1.headless:50051");
  EXPECT_EQ(d.NextTarget(), "cp-1.headless:50051");
}

TEST(ControlPlaneDiscovery, OwnerFailedFallsBackToBootstrapWithBackoff) {
  ControlPlaneDiscovery d({"url1"}, FullJitterBackoff(absl::Milliseconds(250), absl::Seconds(15), 1));
  d.Redirect("hint");
  const absl::Duration sleep = d.OwnerFailed();
  EXPECT_GE(sleep, absl::ZeroDuration());
  EXPECT_FALSE(d.owner_hint().has_value());
  EXPECT_EQ(d.NextTarget(), "url1");
}

}  // namespace
}  // namespace aegis

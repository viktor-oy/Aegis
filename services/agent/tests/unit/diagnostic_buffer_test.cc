#include "diag/diagnostic_buffer.h"

#include <gtest/gtest.h>

#include "absl/strings/match.h"
#include "sanitize/sanitizer.h"

namespace aegis {
namespace {

TEST(DiagnosticBuffer, EmptyBundleHasPythonShape) {
  DiagnosticBuffer b;
  auto s = *Sanitizer::Create();
  const std::string json =
      b.RenderBundle({"ns--pod", "node", "inc", "inspection", "api-req", "partial", absl::Now()}, *s);
  EXPECT_TRUE(absl::StrContains(json, R"("worker_id":"ns--pod")"));
  EXPECT_TRUE(
      absl::StrContains(json, R"("failure_indicators":{"failure_type":"inspection","synthetic_failure":"unknown")"));
  EXPECT_TRUE(absl::StrContains(json, R"("suspected_cause_hints":["control-plane detected inspection"])"));
}

TEST(DiagnosticBuffer, BoundedAndSanitizesLogs) {
  DiagnosticBuffer b(2);
  for (int i = 0; i < 5; ++i) {
    TelemetryRecord r;
    r.temperature_celsius = 90.0 + i;
    b.AddTelemetry(r);
  }
  EXPECT_EQ(b.telemetry_size(), 2U);
  b.AddLog("connecting to postgres://admin:hunter2@db:5432 with password=hunter2");
  b.AddEvent("heartbeat_suppressed", R"({"mode":"freeze"})", absl::Now());
  TelemetryRecord last;
  last.temperature_celsius = 91;
  last.model_server_healthy = false;
  b.AddTelemetry(last);
  auto s = *Sanitizer::Create();
  const std::string json = b.RenderBundle({"w", "n", "i", "gpu_overheat", "c", "partial", absl::Now()}, *s);
  EXPECT_FALSE(absl::StrContains(json, "hunter2"));
  EXPECT_TRUE(absl::StrContains(json, R"("payload":{"mode":"freeze"})"));
  EXPECT_TRUE(absl::StrContains(json, "local model-server health probe failed"));
  EXPECT_TRUE(absl::StrContains(json, "GPU temperature exceeded sustained threshold"));
}

}  // namespace
}  // namespace aegis

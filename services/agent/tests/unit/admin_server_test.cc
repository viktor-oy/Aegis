#include "admin/admin_server.h"

#include <gtest/gtest.h>

#include "absl/strings/match.h"
#include "health/health.h"
#include "httplib.h"
#include "sim/simulation.h"
#include "test_util.h"

namespace aegis {
namespace {

class AdminTest : public ::testing::Test {
 protected:
  AdminServer Make(DataSource source) {
    return AdminServer({"127.0.0.1", 0, source}, health_, sim_, {[] { return std::string(R"({"ok":true})"); }});
  }
  testing::FakeClock clock_;
  HealthRegistry health_{clock_};
  SimulationState sim_;
};

TEST_F(AdminTest, SimulateValidatesLikeThePythonApi) {
  AdminServer s = Make(DataSource::kSynthetic);
  EXPECT_EQ(s.HandleSimulate(R"({"mode":"model_crash","correlation_id":"c-1"})").status, 200);
  EXPECT_EQ(sim_.mode(), "model_crash");
  EXPECT_EQ(sim_.forced_correlation_id(), "c-1");
  EXPECT_EQ(s.HandleSimulate(R"({"mode":"meltdown"})").status, 400);
  EXPECT_EQ(s.HandleSimulate(R"({"nomode":1})").status, 400);
  EXPECT_EQ(s.HandleSimulate("not json").status, 400);
}

TEST_F(AdminTest, GpuMockOnlyAllowsAgentProcessModes) {
  AdminServer s = Make(DataSource::kGpuMock);
  EXPECT_EQ(s.HandleSimulate(R"({"mode":"missed_heartbeat"})").status, 200);
  const auto r = s.HandleSimulate(R"({"mode":"overheat"})");
  EXPECT_EQ(r.status, 400);
  EXPECT_TRUE(absl::StrContains(r.body, "nvml-mock-ctl"));
}

TEST_F(AdminTest, ServesHealthReadyAndBundleOverHttp) {
  auto& beat = health_.RegisterBeat("collector", absl::Seconds(1));
  health_.RegisterReadiness("x", [] { return CheckResult::Degraded("not connected"); });
  AdminServer s = Make(DataSource::kGpu);
  ASSERT_TRUE(s.Start().ok());
  httplib::Client c("127.0.0.1", s.port());
  auto h = c.Get("/health");
  ASSERT_TRUE(h);
  EXPECT_EQ(h->status, 200);
  EXPECT_TRUE(h->body.starts_with(R"({"status":"ok")"));
  auto r = c.Get("/ready");
  EXPECT_EQ(r->status, 200);  // degraded is still ready
  EXPECT_EQ(c.Get("/diagnostics/buffer")->body, R"({"ok":true})");
  EXPECT_EQ(c.Post("/simulate", R"({"mode":"normal"})", "application/json")->status, 404);  // not for GPU

  clock_.Advance(absl::Seconds(10));
  EXPECT_EQ(c.Get("/health")->status, 503);
  beat.Tick();
  EXPECT_EQ(c.Get("/health")->status, 200);
  s.Stop();
}

TEST_F(AdminTest, RejectsOversizedBodies) {
  AdminServer s = Make(DataSource::kSynthetic);
  ASSERT_TRUE(s.Start().ok());
  httplib::Client c("127.0.0.1", s.port());
  auto r = c.Post("/simulate", std::string(10000, ' '), "application/json");
  ASSERT_TRUE(r);
  EXPECT_EQ(r->status, 413);
  s.Stop();
}

}  // namespace
}  // namespace aegis

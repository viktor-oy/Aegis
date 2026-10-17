#include "gpu/synthetic/synthetic_provider.h"

#include <gtest/gtest.h>

#include "absl/strings/match.h"
#include "sanitize/pseudonymizer.h"
#include "sim/simulation.h"
#include "test_util.h"

namespace aegis::gpu {
namespace {

class SyntheticTest : public ::testing::Test {
 protected:
  std::unique_ptr<GpuProvider> Make(std::string model = "") {
    auto p = MakeSyntheticProvider({"ns--pod", std::move(model), 17}, {&clock_, &pseudo_}, sim_);
    EXPECT_TRUE(p->Init().ok());
    return p;
  }
  testing::FakeClock clock_;
  Pseudonymizer pseudo_{"k"};
  SimulationState sim_;
};

// Same numbers as the Python SyntheticCollector so dashboards and tests keep their meaning.
TEST_F(SyntheticTest, NormalModeMatchesThePythonCollector) {
  auto p = Make();
  const Sample s = *p->Collect();
  ASSERT_EQ(s.devices.size(), 1U);
  const DeviceSample& d = s.devices[0];
  EXPECT_GE(d.temperature_celsius, 62);
  EXPECT_LE(d.temperature_celsius, 66);
  EXPECT_EQ(d.memory_used_bytes * 2, d.memory_total_bytes);
  EXPECT_DOUBLE_EQ(d.utilization, 0.74);
  EXPECT_DOUBLE_EQ(d.power_watts, 230);
  EXPECT_EQ(s.model_server.healthy, true);
  EXPECT_EQ(s.model_server.queue_depth, 2U);
  EXPECT_EQ(s.synthetic_failure, "normal");
  EXPECT_TRUE(d.uuid.starts_with("GPU-"));
}

TEST_F(SyntheticTest, FaultModes) {
  auto p = Make();
  sim_.Set("overheat", std::nullopt);
  EXPECT_GE(p->Collect()->devices[0].temperature_celsius, 91);
  sim_.Set("vram_pressure", std::nullopt);
  const auto v = p->Collect()->devices[0];
  EXPECT_GE(static_cast<double>(v.memory_used_bytes) / static_cast<double>(v.memory_total_bytes), 0.95);
  sim_.Set("latency_spike", std::nullopt);
  EXPECT_GE(*p->Collect()->model_server.latency_ms, 3100);
  sim_.Set("ecc_burst", std::nullopt);
  EXPECT_EQ(p->Collect()->devices[0].ecc_uncorrected_volatile, 12U);
  EXPECT_EQ(p->Collect()->devices[0].ecc_uncorrected_volatile, 24U);
  sim_.Set("model_crash", std::nullopt);
  const Sample crash = *p->Collect();
  EXPECT_EQ(crash.model_server.healthy, false);
  EXPECT_EQ(crash.synthetic_failure, "model_crash");
}

TEST_F(SyntheticTest, ModelCrashProducesAStacktraceWithPlantedSecrets) {
  auto p = Make();
  sim_.Set("model_crash", std::nullopt);
  ASSERT_TRUE(p->Collect().ok());
  const auto artifacts = p->CaptureArtifacts();
  ASSERT_EQ(artifacts.size(), 2U);
  EXPECT_EQ(artifacts[1].kind, ArtifactKind::kStacktrace);
  // Raw on purpose: the artifact store is the one that scrubs.
  EXPECT_TRUE(absl::StrContains(artifacts[1].content, "alice@example.com"));
}

TEST_F(SyntheticTest, SdcModeLooksIdleAndFailsTheTest) {
  auto p = Make();
  sim_.Set("sdc", std::nullopt);
  const DeviceSample d = p->Collect()->devices[0];
  EXPECT_EQ(d.compute_processes, 0U);
  EXPECT_DOUBLE_EQ(d.utilization, 0);
  ASSERT_TRUE(p->sdc().Available());
  const SdcRunResult r = p->sdc().Run(d, SdcConfig{}, {});
  EXPECT_EQ(r.verdict, SdcVerdict::kFail);
  EXPECT_EQ(r.error_codes, std::vector<std::string>{"DCGM_FR_FAULTY_MEMORY"});
  sim_.Set("normal", std::nullopt);
  EXPECT_EQ(p->sdc().Run(d, SdcConfig{}, {}).verdict, SdcVerdict::kPass);
}

TEST_F(SyntheticTest, ModelHintPicksAProfileOrFails) {
  auto p = Make("H100");
  EXPECT_EQ(p->system().model, "NVIDIA H100 80GB HBM3");
  auto bad = MakeSyntheticProvider({"ns--pod", "Voodoo5", 17}, {&clock_, &pseudo_}, sim_);
  EXPECT_FALSE(bad->Init().ok());
}

}  // namespace
}  // namespace aegis::gpu

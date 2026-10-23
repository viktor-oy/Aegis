#include "sdc/sdc_scheduler.h"

#include <gtest/gtest.h>

#include "test_util.h"

namespace aegis {
namespace {

class FakeProbe final : public gpu::SdcProbe {
 public:
  [[nodiscard]] bool Available() const override { return available; }
  [[nodiscard]] std::string_view Source() const override { return "fake"; }
  gpu::SdcRunResult Run(const gpu::DeviceSample& gpu, const SdcConfig& c, const std::stop_token&) override {
    ++runs;
    gpu::SdcRunResult r;
    r.gpu_uuid = gpu.uuid;
    r.test = c.test;
    r.verdict = gpu::SdcVerdict::kFail;
    r.error_codes = {"DCGM_FR_FAULTY_MEMORY"};
    r.message = "mismatch reported by node 10.0.0.9";
    return r;
  }
  bool Connect() override {
    ++connects;
    available = connect_succeeds;
    return available;
  }
  bool available = true;
  bool connect_succeeds = false;
  int runs = 0;
  int connects = 0;
};

gpu::DeviceSample Gpu(std::string uuid, double util, uint32_t procs) {
  gpu::DeviceSample d;
  d.uuid = std::move(uuid);
  d.utilization = util;
  d.compute_processes = procs;
  d.health = gpu::Health::kOk;
  return d;
}

class SdcSchedulerTest : public ::testing::Test {
 protected:
  SdcSchedulerTest() : health_(clock_), beat_(health_.RegisterBeat("sdc", absl::Seconds(10))) {
    config_.interval = absl::Hours(24);
    config_.jitter = 0.1;
    config_.idle_window = absl::Minutes(5);
    sanitizer_ = *Sanitizer::Create();
  }
  SdcScheduler Make() {
    return {config_, probe_, *sanitizer_, clock_, beat_, [this](const gpu::SdcRunResult&) { ++sunk_; }, /*seed=*/42};
  }
  testing::FakeClock clock_;
  HealthRegistry health_;
  HealthRegistry::Beat& beat_;
  SdcConfig config_;
  FakeProbe probe_;
  std::unique_ptr<Sanitizer> sanitizer_;
  int sunk_ = 0;
};

TEST_F(SdcSchedulerTest, BusyGpuIsNeverTested) {
  SdcScheduler s = Make();
  for (int i = 0; i < 100; ++i) {
    s.Observe({Gpu("GPU-1", 0.74, 1)});
    clock_.Advance(absl::Hours(1));
  }
  EXPECT_FALSE(s.PickDue(clock_.Steady()).has_value());
}

TEST_F(SdcSchedulerTest, IdleGpuIsTestedOnlyAfterTheIdleWindow) {
  SdcScheduler s = Make();
  s.Observe({Gpu("GPU-1", 0.0, 0)});
  clock_.Advance(absl::Hours(25));  // past any first-run jitter, but idle_since was set at t=0
  s.Observe({Gpu("GPU-1", 0.0, 0)});
  ASSERT_TRUE(s.PickDue(clock_.Steady()).has_value());

  // A blip of activity resets the idle clock.
  s.Observe({Gpu("GPU-1", 0.5, 1)});
  s.Observe({Gpu("GPU-1", 0.0, 0)});
  EXPECT_FALSE(s.PickDue(clock_.Steady()).has_value());
  clock_.Advance(absl::Minutes(6));
  EXPECT_TRUE(s.PickDue(clock_.Steady()).has_value());
}

TEST_F(SdcSchedulerTest, RescheduledWithinJitterAfterARun) {
  SdcScheduler s = Make();
  s.Observe({Gpu("GPU-1", 0.0, 0)});
  clock_.Advance(absl::Hours(25));
  auto due = s.PickDue(clock_.Steady());
  ASSERT_TRUE(due.has_value());
  s.RunOne(*due, {});
  EXPECT_EQ(probe_.runs, 1);
  EXPECT_EQ(sunk_, 1);
  const auto latest = s.Latest().front();
  EXPECT_EQ(latest.run.message, "mismatch reported by node [REDACTED:ipv4]");
  EXPECT_EQ(latest.run.run_id, 1U);

  clock_.Advance(absl::Hours(21));  // < 24h * 0.9
  EXPECT_FALSE(s.PickDue(clock_.Steady()).has_value());
  clock_.Advance(absl::Hours(6));  // > 24h * 1.1
  EXPECT_TRUE(s.PickDue(clock_.Steady()).has_value());
}

TEST_F(SdcSchedulerTest, LostGpuIsNotIdle) {
  SdcScheduler s = Make();
  auto lost = Gpu("GPU-1", 0.0, 0);
  lost.health = gpu::Health::kLost;
  s.Observe({lost});
  clock_.Advance(absl::Hours(30));
  s.Observe({lost});
  EXPECT_FALSE(s.PickDue(clock_.Steady()).has_value());
}

TEST_F(SdcSchedulerTest, FirstRunsAreSpreadAcrossTheInterval) {
  // 50 agents starting at once should not all be due in the same hour.
  config_.idle_window = absl::ZeroDuration();
  int due_in_first_hour = 0;
  for (uint64_t seed = 0; seed < 50; ++seed) {
    SdcScheduler s(config_, probe_, *sanitizer_, clock_, beat_, nullptr, seed);
    s.Observe({Gpu("GPU-x", 0.0, 0)});
    if (s.PickDue(clock_.Steady() + std::chrono::hours(1))) ++due_in_first_hour;
  }
  EXPECT_LT(due_in_first_hour, 15);
}

TEST_F(SdcSchedulerTest, UnavailableProbeIsRetriedOncePerPeriod) {
  probe_.available = false;
  auto s = Make();
  s.MaybeReconnect();
  EXPECT_EQ(probe_.connects, 0);  // Init just tried; the first retry waits a full period

  clock_.Advance(absl::Seconds(61));
  s.MaybeReconnect();
  s.MaybeReconnect();
  EXPECT_EQ(probe_.connects, 1);

  probe_.connect_succeeds = true;
  clock_.Advance(absl::Seconds(61));
  s.MaybeReconnect();
  EXPECT_EQ(probe_.connects, 2);
  EXPECT_TRUE(probe_.available);

  clock_.Advance(absl::Minutes(5));
  s.MaybeReconnect();
  EXPECT_EQ(probe_.connects, 2);  // available: nothing to do
}

gpu::SdcRunResult Result(gpu::SdcVerdict v, std::vector<std::string> codes = {}) {
  gpu::SdcRunResult r;
  r.gpu_uuid = "GPU-1";
  r.test = "diagnostic";
  r.verdict = v;
  r.error_codes = std::move(codes);
  return r;
}

TEST_F(SdcSchedulerTest, CountsConsecutiveFailuresPerCode) {
  SdcScheduler s = Make();
  s.Record(Result(gpu::SdcVerdict::kFail, {"DCGM_FR_FAULTY_MEMORY"}));
  s.Record(Result(gpu::SdcVerdict::kFail, {"DCGM_FR_FAULTY_MEMORY", "DCGM_FR_XID_ERROR"}));
  auto v = s.Latest().front();
  EXPECT_EQ(v.consecutive_failures_by_code.at("DCGM_FR_FAULTY_MEMORY"), 2U);
  EXPECT_EQ(v.consecutive_failures_by_code.at("DCGM_FR_XID_ERROR"), 1U);
  // a failure without the code breaks that code's streak
  s.Record(Result(gpu::SdcVerdict::kFail, {"DCGM_FR_XID_ERROR"}));
  v = s.Latest().front();
  EXPECT_FALSE(v.consecutive_failures_by_code.contains("DCGM_FR_FAULTY_MEMORY"));
  EXPECT_EQ(v.consecutive_failures_by_code.at("DCGM_FR_XID_ERROR"), 2U);
}

TEST_F(SdcSchedulerTest, PassClearsStreaksButSkipOrErrorIsNoEvidence) {
  SdcScheduler s = Make();
  s.Record(Result(gpu::SdcVerdict::kFail, {"DCGM_FR_NAN_VALUE"}));
  s.Record(Result(gpu::SdcVerdict::kSkip));
  s.Record(Result(gpu::SdcVerdict::kError));
  EXPECT_EQ(s.Latest().front().consecutive_failures_by_code.at("DCGM_FR_NAN_VALUE"), 1U);
  EXPECT_EQ(s.Latest().front().run.verdict, gpu::SdcVerdict::kError);
  s.Record(Result(gpu::SdcVerdict::kPass));
  EXPECT_TRUE(s.Latest().front().consecutive_failures_by_code.empty());
}

TEST_F(SdcSchedulerTest, DuplicateCodesInOneRunCountOnce) {
  SdcScheduler s = Make();
  s.Record(Result(gpu::SdcVerdict::kFail, {"DCGM_FR_FAULTY_MEMORY", "DCGM_FR_FAULTY_MEMORY"}));
  EXPECT_EQ(s.Latest().front().consecutive_failures_by_code.at("DCGM_FR_FAULTY_MEMORY"), 1U);
}

}  // namespace
}  // namespace aegis

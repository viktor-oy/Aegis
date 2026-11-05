#include "app/collector.h"

#include <gtest/gtest.h>

#include "gpu/synthetic/synthetic_provider.h"
#include "test_util.h"

namespace aegis {
namespace {

struct CollectorFixture : ::testing::Test {
  CollectorFixture()
      : health(clock),
        beat(health.RegisterBeat("collector", absl::Seconds(1))),
        sdc_beat(health.RegisterBeat("sdc", absl::Seconds(1))),
        timestamper(clock),
        queue(4) {
    config.worker_id = WorkerId("aegis-system--agent-1");
    config.node_id = NodeId("node-1");
    config.heartbeat_interval = absl::Seconds(1);
    sanitizer = *Sanitizer::Create();
    artifacts = std::make_unique<ArtifactStore>(*sanitizer, ArtifactLimits{});
    provider = gpu::MakeSyntheticProvider({config.worker_id.str(), "", 17}, {&clock, &pseudo}, sim);
    EXPECT_TRUE(provider->Init().ok());
    scheduler =
        std::make_unique<SdcScheduler>(config.sdc, provider->sdc(), tracker, *sanitizer, clock, sdc_beat, nullptr, 1);
    collector = std::make_unique<Collector>(CollectorDeps{config, *provider, sim, timestamper, pseudo, *artifacts,
                                                          *scheduler, tracker, buffer, queue, beat, clock});
  }
  testing::FakeClock clock;
  AgentConfig config;
  SimulationState sim;
  Pseudonymizer pseudo{"k"};
  std::unique_ptr<Sanitizer> sanitizer;
  std::unique_ptr<ArtifactStore> artifacts;
  HealthRegistry health;
  HealthRegistry::Beat& beat;
  HealthRegistry::Beat& sdc_beat;
  MonotonicTimestamper timestamper;
  BoundedQueue<aegis::v1::AgentTelemetry> queue;
  SdcTracker tracker;
  DiagnosticBuffer buffer;
  std::unique_ptr<gpu::GpuProvider> provider;
  std::unique_ptr<SdcScheduler> scheduler;
  std::unique_ptr<Collector> collector;
};

TEST_F(CollectorFixture, TickQueuesATelemetrySampleWithIdentity) {
  collector->Tick();
  auto msg = queue.TryPop();
  ASSERT_TRUE(msg.has_value());
  EXPECT_EQ(msg->worker_id(), "aegis-system--agent-1");
  EXPECT_EQ(msg->node_id(), "node-1");
  EXPECT_EQ(msg->correlation_id(), "aegis-system--agent-1-1");
  EXPECT_EQ(msg->gpus_size(), 1);
  EXPECT_EQ(msg->system().data_source(), "SYNTHETIC");
  EXPECT_EQ(msg->lifecycle(), aegis::v1::LIFECYCLE_UNSPECIFIED);
  EXPECT_EQ(buffer.telemetry_size(), 1U);
  EXPECT_EQ(artifacts->Snapshot().size(), 1U);  // the state dump
  EXPECT_TRUE(collector->Readiness().state == CheckResult::State::kOk);
}

TEST_F(CollectorFixture, ForcedCorrelationIdSticks) {
  sim.Set("normal", "corr-from-scenario");
  collector->Tick();
  collector->Tick();
  EXPECT_EQ(queue.TryPop()->correlation_id(), "corr-from-scenario");
  EXPECT_EQ(queue.TryPop()->correlation_id(), "corr-from-scenario");
}

TEST_F(CollectorFixture, SuppressionModesSendNothing) {
  for (const char* mode : {"missed_heartbeat", "freeze", "network_partition"}) {
    sim.Set(mode, std::nullopt);
    collector->Tick();
    EXPECT_FALSE(queue.TryPop().has_value()) << mode;
  }
}

TEST_F(CollectorFixture, TimestampsStayStrictlyIncreasingAcrossAClockStep) {
  collector->Tick();
  clock.StepWall(-absl::Minutes(2));
  collector->Tick();
  const auto a = queue.TryPop();
  const auto b = queue.TryPop();
  EXPECT_LT(a->timestamp(), b->timestamp());
}

TEST_F(CollectorFixture, FinalMessageSaysShuttingDown) {
  collector->Tick();
  const auto final_msg = collector->BuildFinalMessage();
  EXPECT_EQ(final_msg.lifecycle(), aegis::v1::LIFECYCLE_SHUTTING_DOWN);
  EXPECT_EQ(final_msg.gpus_size(), 1);
}

TEST_F(CollectorFixture, ReadinessFailsWhenSamplesStopComing) {
  collector->Tick();
  clock.Advance(absl::Seconds(10));
  EXPECT_EQ(collector->Readiness().state, CheckResult::State::kFailing);
}

}  // namespace
}  // namespace aegis

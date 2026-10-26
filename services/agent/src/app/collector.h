#pragma once

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>

#include "aegis/v1/aegis.pb.h"
#include "artifacts/artifact_store.h"
#include "common/time.h"
#include "concurrency/bounded_queue.h"
#include "config/config.h"
#include "gpu/provider.h"
#include "health/health.h"
#include "sanitize/pseudonymizer.h"
#include "sdc/sdc_scheduler.h"
#include "sim/simulation.h"
#include "transport/telemetry_mapper.h"

namespace aegis {

struct CollectorDeps {
  const AgentConfig& config;
  gpu::GpuProvider& provider;
  const SimulationState& simulation;
  MonotonicTimestamper& timestamper;
  const Pseudonymizer& pseudonymizer;
  ArtifactStore& artifacts;
  SdcScheduler& sdc_scheduler;
  BoundedQueue<aegis::v1::AgentTelemetry>& queue;
  HealthRegistry::Beat& beat;
  const Clock& clock;
};

// Every heartbeat: sample, refresh artifacts, feed the SDC scheduler, queue telemetry.
// Steady-clock deadlines, so a slow NVML call doesn't make the cadence drift.
class Collector {
 public:
  explicit Collector(CollectorDeps deps) : d_(deps), started_(deps.clock.Steady()) {}

  void Run(const std::stop_token& stop);
  void Tick();  // one iteration; exposed for tests

  // SHUTTING_DOWN, built from the last good sample
  aegis::v1::AgentTelemetry BuildFinalMessage();
  [[nodiscard]] CheckResult Readiness() const;

 private:
  CollectorDeps d_;
  uint64_t sequence_ = 0;
  mutable std::mutex mu_;
  std::optional<gpu::Sample> last_sample_;
  std::optional<std::chrono::steady_clock::time_point> last_success_;
  std::string last_error_;
  std::chrono::steady_clock::time_point started_;
};

}  // namespace aegis

#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <stop_token>
#include <string>
#include <vector>

#include "common/time.h"
#include "config/config.h"
#include "gpu/provider.h"
#include "health/health.h"
#include "sanitize/sanitizer.h"
#include "sdc/sdc_tracker.h"

namespace aegis {

// Decides *when it is polite* to run an SDC test, nothing more:
//  - only on an idle GPU (no compute processes, utilization under the threshold for idle_window),
//    because the DCGM diagnostic owns the whole GPU for test_duration;
//  - every `interval` with +/- jitter, so a DaemonSet rollout doesn't test every idle GPU in the
//    cluster in the same second;
//  - one GPU at a time.
class SdcScheduler {
 public:
  using Steady = std::chrono::steady_clock;
  using ResultSink = std::function<void(const gpu::SdcRunResult&)>;

  // `sanitizer` scrubs the DCGM/probe message before it is recorded; it ends up in telemetry.
  SdcScheduler(SdcConfig config, gpu::SdcProbe& probe, SdcTracker& tracker, const Sanitizer& sanitizer,
               const Clock& clock, HealthRegistry::Beat& beat, ResultSink sink, uint64_t seed);

  // Called by the collector with every sample.
  void Observe(const std::vector<gpu::DeviceSample>& devices);
  // Thread body.
  void Run(const std::stop_token& stop);

  // Exposed for tests: the GPU that should be tested now, if any.
  std::optional<gpu::DeviceSample> PickDue(Steady::time_point now);
  // Runs the probe once on `gpu` and reschedules it. Exposed for tests.
  void RunOne(const gpu::DeviceSample& gpu, const std::stop_token& stop);
  // Retries probe.Connect() at most once per kReconnectEvery while the probe is unavailable.
  // Exposed for tests.
  void MaybeReconnect();

  // nv-hostengine usually comes back within seconds of a restart; once a minute is plenty and
  // keeps an absent hostengine from costing a connect timeout every poll.
  static constexpr std::chrono::minutes kReconnectEvery{1};

 private:
  struct GpuState {
    gpu::DeviceSample last;
    std::optional<Steady::time_point> idle_since;
    Steady::time_point next_run;
  };
  Steady::duration Jittered(double low, double high);

  const SdcConfig config_;
  gpu::SdcProbe& probe_;
  SdcTracker& tracker_;
  const Sanitizer& sanitizer_;
  const Clock& clock_;
  HealthRegistry::Beat& beat_;
  ResultSink sink_;
  std::mutex mu_;
  std::mt19937_64 rng_;
  std::map<std::string, GpuState> gpus_;
  uint64_t next_run_id_ = 1;
  // The provider already tried once during Init, so the first retry waits a full period.
  Steady::time_point next_connect_;
};

}  // namespace aegis

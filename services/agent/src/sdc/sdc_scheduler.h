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

namespace aegis {

// Runs SDC tests one GPU at a time, only on idle GPUs (the diagnostic owns the whole GPU), every
// `interval` +/- jitter so a rollout doesn't test the whole cluster at once. Counts failure streaks;
// deciding it's an SDC is the CP's job.
class SdcScheduler {
 public:
  using Steady = std::chrono::steady_clock;
  using ResultSink = std::function<void(const gpu::SdcRunResult&)>;

  // `sanitizer` scrubs the probe message, which ends up in telemetry
  SdcScheduler(SdcConfig config, gpu::SdcProbe& probe, const Sanitizer& sanitizer, const Clock& clock,
               HealthRegistry::Beat& beat, ResultSink sink, uint64_t seed);

  // called by the collector with every sample
  void Observe(const std::vector<gpu::DeviceSample>& devices);
  void Run(const std::stop_token& stop);
  // one entry per (gpu, test), sent with every sample
  [[nodiscard]] std::vector<gpu::SdcResultView> Latest() const;

  // exposed for tests
  std::optional<gpu::DeviceSample> PickDue(Steady::time_point now);
  void RunOne(const gpu::DeviceSample& gpu, const std::stop_token& stop);
  void Record(const gpu::SdcRunResult& run);
  void MaybeReconnect();

  // hostengine restarts take seconds; retrying more often only adds connect timeouts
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
  const Sanitizer& sanitizer_;
  const Clock& clock_;
  HealthRegistry::Beat& beat_;
  ResultSink sink_;
  mutable std::mutex mu_;
  std::mt19937_64 rng_;
  std::map<std::string, GpuState> gpus_;
  std::map<std::pair<std::string, std::string>, gpu::SdcResultView> latest_;
  uint64_t next_run_id_ = 1;
  // Init already tried once
  Steady::time_point next_connect_;
};

}  // namespace aegis

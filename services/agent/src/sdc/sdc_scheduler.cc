#include "sdc/sdc_scheduler.h"

#include <algorithm>

#include "concurrency/interruptible.h"
#include "log/log.h"

namespace aegis {

SdcScheduler::SdcScheduler(SdcConfig config, gpu::SdcProbe& probe, const Sanitizer& sanitizer, const Clock& clock,
                           HealthRegistry::Beat& beat, ResultSink sink, uint64_t seed)
    : config_(std::move(config)),
      probe_(probe),
      sanitizer_(sanitizer),
      clock_(clock),
      beat_(beat),
      sink_(std::move(sink)),
      rng_(seed),
      next_connect_(clock.Steady() + kReconnectEvery) {}

SdcScheduler::Steady::duration SdcScheduler::Jittered(double low, double high) {
  std::uniform_real_distribution<double> dist(low, high);
  const double seconds = absl::ToDoubleSeconds(config_.interval) * dist(rng_);
  return std::chrono::duration_cast<Steady::duration>(std::chrono::duration<double>(seconds));
}

void SdcScheduler::Observe(const std::vector<gpu::DeviceSample>& devices) {
  const auto now = clock_.Steady();
  std::lock_guard lock(mu_);
  for (const auto& d : devices) {
    auto [it, inserted] = gpus_.try_emplace(d.uuid);
    GpuState& st = it->second;
    if (inserted) {
      // spread first tests over an interval, not all right after startup
      st.next_run = now + Jittered(0.0, 1.0);
    }
    st.last = d;
    const bool idle =
        d.health != gpu::Health::kLost && d.compute_processes == 0 && d.utilization < config_.idle_utilization;
    if (!idle) {
      st.idle_since.reset();
    } else if (!st.idle_since) {
      st.idle_since = now;
    }
  }
}

std::optional<gpu::DeviceSample> SdcScheduler::PickDue(Steady::time_point now) {
  std::lock_guard lock(mu_);
  const GpuState* best = nullptr;
  for (const auto& [uuid, st] : gpus_) {
    if (now < st.next_run || !st.idle_since) continue;
    if (now - *st.idle_since < absl::ToChronoNanoseconds(config_.idle_window)) continue;
    if (best == nullptr || st.next_run < best->next_run) best = &st;
  }
  if (best == nullptr) return std::nullopt;
  return best->last;
}

void SdcScheduler::RunOne(const gpu::DeviceSample& gpu, const std::stop_token& stop) {
  uint64_t run_id = 0;
  {
    std::lock_guard lock(mu_);
    run_id = next_run_id_++;
  }
  log::Info("SDC", "SDC_RUN_START", "starting SDC test",
            {{"gpu_uuid", gpu.uuid}, {"test", config_.test}, {"source", std::string(probe_.Source())}});
  // the diagnostic blocks for the whole test, that's not a stall
  beat_.BusyFor(config_.test_duration + absl::Minutes(5));
  gpu::SdcRunResult result = probe_.Run(gpu, config_, stop);
  beat_.Tick();
  result.run_id = run_id;
  if (result.gpu_uuid.empty()) result.gpu_uuid = gpu.uuid;
  if (result.test.empty()) result.test = config_.test;
  result.message = sanitizer_.Sanitize(result.message).text;
  log::Info("SDC", "SDC_RUN_DONE", "SDC test finished",
            {{"gpu_uuid", result.gpu_uuid}, {"verdict", std::string(gpu::SdcVerdictName(result.verdict))}});
  Record(result);
  if (sink_) sink_(result);
  std::lock_guard lock(mu_);
  if (auto it = gpus_.find(gpu.uuid); it != gpus_.end()) {
    it->second.next_run = clock_.Steady() + Jittered(1.0 - config_.jitter, 1.0 + config_.jitter);
  }
}

void SdcScheduler::MaybeReconnect() {
  const auto now = clock_.Steady();
  if (probe_.Available() || now < next_connect_) return;
  next_connect_ = now + kReconnectEvery;
  // dcgmConnect_v2 can sit in its 5 s timeout
  beat_.BusyFor(absl::Seconds(30));
  if (probe_.Connect()) {
    log::Info("SDC", "SDC_PROBE_BACK", "SDC probe available again", {{"source", std::string(probe_.Source())}});
  }
  beat_.Tick();
}

void SdcScheduler::Record(const gpu::SdcRunResult& run) {
  std::lock_guard lock(mu_);
  gpu::SdcResultView& view = latest_[{run.gpu_uuid, run.test}];
  switch (run.verdict) {
    case gpu::SdcVerdict::kFail: {
      absl::btree_map<std::string, uint32_t> next;
      for (const std::string& code : run.error_codes) {
        if (next.contains(code)) continue;
        const auto it = view.consecutive_failures_by_code.find(code);
        next[code] = (it == view.consecutive_failures_by_code.end() ? 0U : it->second) + 1U;
      }
      view.consecutive_failures_by_code = std::move(next);
      break;
    }
    case gpu::SdcVerdict::kPass:
    case gpu::SdcVerdict::kWarn:
      view.consecutive_failures_by_code.clear();
      break;
    case gpu::SdcVerdict::kSkip:
    case gpu::SdcVerdict::kError:
    case gpu::SdcVerdict::kUnspecified:
      break;  // the test didn't run: no evidence, the streak stays as is
  }
  view.run = run;
}

std::vector<gpu::SdcResultView> SdcScheduler::Latest() const {
  std::lock_guard lock(mu_);
  std::vector<gpu::SdcResultView> out;
  out.reserve(latest_.size());
  for (const auto& [key, view] : latest_) out.push_back(view);
  return out;
}

void SdcScheduler::Run(const std::stop_token& stop) {
  const auto poll = std::clamp(absl::ToChronoMilliseconds(config_.interval / 10), std::chrono::milliseconds(100),
                               std::chrono::milliseconds(10000));
  while (!stop.stop_requested()) {
    beat_.Tick();
    if (config_.enabled) {
      MaybeReconnect();
      if (probe_.Available()) {
        if (auto due = PickDue(clock_.Steady())) RunOne(*due, stop);
      }
    }
    InterruptibleSleep(stop, poll);
  }
}

}  // namespace aegis

#include "app/collector.h"

#include "absl/strings/str_cat.h"
#include "common/json.h"
#include "log/log.h"

namespace aegis {
namespace {

TelemetryRecord ToRecord(const aegis::v1::AgentTelemetry& m) {
  TelemetryRecord r;
  r.timestamp = m.timestamp();
  r.correlation_id = m.correlation_id();
  r.gpu_count = static_cast<uint32_t>(m.gpus_size());
  r.gpu_utilization = m.gpu_utilization();
  r.vram_used_bytes = m.vram_used_bytes();
  r.vram_total_bytes = m.vram_total_bytes();
  r.temperature_celsius = m.temperature_celsius();
  r.power_watts = m.power_watts();
  r.ecc_error_count = m.ecc_error_count();
  if (m.has_model_server_healthy()) r.model_server_healthy = m.model_server_healthy();
  if (m.has_inference_latency_ms()) r.inference_latency_ms = m.inference_latency_ms();
  r.synthetic_failure = m.synthetic_failure();
  return r;
}

}  // namespace

void Collector::Tick() {
  d_.beat.Tick();
  if (d_.simulation.SuppressesHeartbeat()) {
    JsonWriter w;
    w.BeginObject().Field("mode", d_.simulation.mode()).EndObject();
    d_.buffer.AddEvent("heartbeat_suppressed", std::move(w).Take(), d_.clock.Now());
    return;
  }

  auto sample = d_.provider.Collect();
  if (!sample.ok()) {
    log::Warn("COLLECTOR", "COLLECT_FAILED", "telemetry collection failed",
              {{"error", std::string(sample.status().message())}});
    JsonWriter w;
    w.BeginObject().Field("error", sample.status().message()).EndObject();
    d_.buffer.AddEvent("telemetry_collection_failed", std::move(w).Take(), d_.clock.Now());
    std::lock_guard lock(mu_);
    last_error_ = std::string(sample.status().message());
    return;
  }

  d_.sdc_scheduler.Observe(sample->devices);
  for (const gpu::RawArtifact& a : d_.provider.CaptureArtifacts()) {
    if (d_.artifacts.Put(a)) {
      log::Debug("COLLECTOR", "ARTIFACT_UPDATED", "artifact changed",
                 {{"kind", std::string(gpu::ArtifactKindName(a.kind))}, {"gpu_uuid", a.gpu_uuid}});
    }
  }

  ++sequence_;
  const std::string correlation_id =
      d_.simulation.forced_correlation_id().value_or(absl::StrCat(d_.config.worker_id.str(), "-", sequence_));
  aegis::v1::AgentTelemetry msg =
      BuildTelemetry({d_.config.worker_id.str(), d_.config.node_id.str(), d_.config.data_source}, d_.provider.system(),
                     *sample, d_.timestamper.Next(), correlation_id, d_.sdc_tracker.Latest(), d_.pseudonymizer);
  d_.buffer.AddTelemetry(ToRecord(msg));
  if (!d_.queue.Push(std::move(msg))) {
    log::Debug("COLLECTOR", "QUEUE_DROP", "telemetry queue full, dropped the oldest sample");
  }

  std::lock_guard lock(mu_);
  last_sample_ = *std::move(sample);
  last_success_ = d_.clock.Steady();
  last_error_.clear();
}

void Collector::Run(const std::stop_token& stop) {
  const auto interval = absl::ToChronoNanoseconds(d_.config.heartbeat_interval);
  auto next = d_.clock.Steady();
  std::mutex mu;
  std::condition_variable_any cv;
  while (!stop.stop_requested()) {
    Tick();
    next += interval;
    const auto now = d_.clock.Steady();
    if (next < now) next = now;  // we fell behind (slow driver); don't try to catch up in a burst
    std::unique_lock lock(mu);
    cv.wait_until(lock, stop, next, [] { return false; });
  }
}

aegis::v1::AgentTelemetry Collector::BuildFinalMessage() {
  gpu::Sample sample;
  {
    std::lock_guard lock(mu_);
    if (last_sample_) sample = *last_sample_;
  }
  aegis::v1::AgentTelemetry msg =
      BuildTelemetry({d_.config.worker_id.str(), d_.config.node_id.str(), d_.config.data_source}, d_.provider.system(),
                     sample, d_.timestamper.Next(), absl::StrCat(d_.config.worker_id.str(), "-shutdown"),
                     d_.sdc_tracker.Latest(), d_.pseudonymizer);
  msg.set_lifecycle(aegis::v1::LIFECYCLE_SHUTTING_DOWN);
  return msg;
}

CheckResult Collector::Readiness() const {
  std::lock_guard lock(mu_);
  const auto now = d_.clock.Steady();
  const auto budget = 2 * absl::ToChronoNanoseconds(d_.config.heartbeat_interval) + std::chrono::seconds(1);
  if (!last_success_) {
    if (now - started_ < budget) return CheckResult::Ok("warming up");
    return CheckResult::Failing(last_error_.empty() ? "no sample collected yet" : last_error_);
  }
  if (now - *last_success_ > budget && !d_.simulation.SuppressesHeartbeat()) {
    return CheckResult::Failing(absl::StrCat("last sample is stale", last_error_.empty() ? "" : ": ", last_error_));
  }
  return CheckResult::Ok();
}

}  // namespace aegis

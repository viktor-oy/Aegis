#include "diag/diagnostic_buffer.h"

#include <mutex>

#include "absl/strings/str_cat.h"
#include "common/json.h"
#include "common/time.h"
#include "sanitize/sanitizer.h"

namespace aegis {

template <typename T>
void DiagnosticBuffer::PushBounded(std::deque<T>& ring, T value) {
  std::unique_lock lock(mu_);
  if (ring.size() >= max_items_) ring.pop_front();
  ring.push_back(std::move(value));
}

void DiagnosticBuffer::AddTelemetry(TelemetryRecord record) {
  PushBounded(telemetry_, std::move(record));
}

void DiagnosticBuffer::AddEvent(std::string name, std::string payload_json, absl::Time at) {
  PushBounded(events_, Event{std::move(name), std::move(payload_json), at});
}

void DiagnosticBuffer::AddLog(std::string line) {
  PushBounded(logs_, std::move(line));
}

std::size_t DiagnosticBuffer::telemetry_size() const {
  std::shared_lock lock(mu_);
  return telemetry_.size();
}

std::string DiagnosticBuffer::RenderBundle(const BundleRequest& req, const Sanitizer& sanitizer) const {
  std::shared_lock lock(mu_);
  JsonWriter w;
  w.BeginObject()
      .Field("worker_id", req.worker_id)
      .Field("node_id", req.node_id)
      .Field("incident_id", req.incident_id)
      .Field("collected_at", FormatRfc3339(req.now))
      .Field("diagnostic_status", req.status)
      .Field("correlation_id", req.correlation_id);

  w.Key("telemetry_window").BeginArray();
  for (const auto& t : telemetry_) {
    w.BeginObject()
        .Field("timestamp", t.timestamp)
        .Field("correlation_id", t.correlation_id)
        .Field("gpu_count", t.gpu_count)
        .Field("gpu_utilization", t.gpu_utilization)
        .Field("vram_used_bytes", t.vram_used_bytes)
        .Field("vram_total_bytes", t.vram_total_bytes)
        .Field("temperature_celsius", t.temperature_celsius)
        .Field("power_watts", t.power_watts)
        .Field("ecc_error_count", t.ecc_error_count)
        .Field("synthetic_failure_flag", t.synthetic_failure);
    if (t.model_server_healthy) w.Field("model_server_healthy", *t.model_server_healthy);
    if (t.inference_latency_ms) w.Field("inference_latency_ms", *t.inference_latency_ms);
    w.EndObject();
  }
  w.EndArray();

  w.Key("logs").BeginArray();
  for (const auto& line : logs_) w.String(sanitizer.Sanitize(line).text);
  w.EndArray();

  w.Key("events").BeginArray();
  for (const auto& e : events_) {
    w.BeginObject()
        .Field("name", e.name)
        .Field("timestamp", FormatRfc3339(e.at))
        .Key("payload")
        .Raw(e.payload_json)
        .EndObject();
  }
  w.EndArray();

  // Same shape as the Python bundle, "unknown" when the buffer is empty.
  w.Key("failure_indicators").BeginObject().Field("failure_type", req.failure_type);
  std::vector<std::string> hints = {absl::StrCat("control-plane detected ", req.failure_type)};
  if (telemetry_.empty()) {
    for (const char* k : {"synthetic_failure", "model_server_healthy", "temperature_celsius", "vram_used_bytes",
                          "vram_total_bytes", "ecc_error_count"}) {
      w.Field(k, "unknown");
    }
  } else {
    const TelemetryRecord& last = telemetry_.back();
    w.Field("synthetic_failure", last.synthetic_failure);
    if (last.model_server_healthy) {
      w.Field("model_server_healthy", *last.model_server_healthy);
      if (!*last.model_server_healthy) hints.emplace_back("local model-server health probe failed");
    } else {
      w.Field("model_server_healthy", "unknown");
    }
    w.Field("temperature_celsius", last.temperature_celsius)
        .Field("vram_used_bytes", last.vram_used_bytes)
        .Field("vram_total_bytes", last.vram_total_bytes)
        .Field("ecc_error_count", last.ecc_error_count);
    if (last.temperature_celsius >= 85) hints.emplace_back("GPU temperature exceeded sustained threshold");
  }
  w.EndObject();
  w.Key("suspected_cause_hints").BeginArray();
  for (const auto& h : hints) w.String(h);
  w.EndArray();
  w.EndObject();
  return std::move(w).Take();
}

}  // namespace aegis

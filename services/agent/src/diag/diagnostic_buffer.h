#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <shared_mutex>
#include <string>

#include "absl/time/time.h"

namespace aegis {

class Sanitizer;

// What we keep per sample for local inspection. The full proto goes to the CP; this is the
// cheap, human-readable shadow of it.
struct TelemetryRecord {
  std::string timestamp;
  std::string correlation_id;
  uint32_t gpu_count = 0;
  double gpu_utilization = 0;
  uint64_t vram_used_bytes = 0;
  uint64_t vram_total_bytes = 0;
  double temperature_celsius = 0;
  double power_watts = 0;
  uint64_t ecc_error_count = 0;
  std::optional<bool> model_server_healthy;
  std::optional<double> inference_latency_ms;
  std::string synthetic_failure;
};

// Bounded rings of recent telemetry, events and log lines, readable while writers keep going.
// Rendered as the same JSON bundle the Python agent served at GET /diagnostics/buffer.
class DiagnosticBuffer {
 public:
  explicit DiagnosticBuffer(std::size_t max_items = 128) : max_items_(max_items) {}

  void AddTelemetry(TelemetryRecord record);
  void AddEvent(std::string name, std::string payload_json, absl::Time at);
  void AddLog(std::string line);

  struct BundleRequest {
    std::string worker_id;
    std::string node_id;
    std::string incident_id;
    std::string failure_type;
    std::string correlation_id;
    std::string status;
    absl::Time now;
  };
  // Everything free-text goes through the sanitizer on the way out.
  [[nodiscard]] std::string RenderBundle(const BundleRequest& request, const Sanitizer& sanitizer) const;
  [[nodiscard]] std::size_t telemetry_size() const;

 private:
  struct Event {
    std::string name;
    std::string payload_json;
    absl::Time at;
  };
  template <typename T>
  void PushBounded(std::deque<T>& ring, T value);

  const std::size_t max_items_;
  mutable std::shared_mutex mu_;
  std::deque<TelemetryRecord> telemetry_;
  std::deque<Event> events_;
  std::deque<std::string> logs_;
};

}  // namespace aegis

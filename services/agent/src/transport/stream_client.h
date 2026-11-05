#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>

#include "absl/time/time.h"
#include "aegis/v1/aegis.pb.h"
#include "artifacts/artifact_store.h"
#include "common/time.h"
#include "concurrency/bounded_queue.h"
#include "health/health.h"
#include "transport/discovery.h"

namespace aegis {

struct StreamOptions {
  absl::Duration connect_timeout = absl::Seconds(5);
  // How long to wait for the CP to ack the final SHUTTING_DOWN sample. Well inside the default
  // 30 s terminationGracePeriod.
  absl::Duration shutdown_ack_timeout = absl::Seconds(2);
};

struct StreamStatus {
  bool connected = false;
  std::string target;
  absl::Time last_accepted = absl::InfinitePast();
  uint64_t streams_opened = 0;
  uint64_t redirects = 0;
  uint64_t messages_sent = 0;
  bool shutdown_acked = false;
};

// Owns the bidi StreamTelemetry call. One writer (this thread) drains the telemetry queue and
// attaches artifacts the current CP hasn't seen; one reader thread handles directives.
// Reconnect policy is the Python agent's: redirect -> reconnect to the hint at once, clean close
// -> reconnect at once, RPC error -> forget the hint and back off with full jitter.
class StreamClient {
 public:
  using FinalMessage = std::function<aegis::v1::AgentTelemetry()>;

  StreamClient(StreamOptions options, ControlPlaneDiscovery discovery, BoundedQueue<aegis::v1::AgentTelemetry>& queue,
               const ArtifactStore& artifacts, HealthRegistry::Beat& beat, const Clock& clock,
               FinalMessage final_message);

  // Returns once stop is requested and the final message has been flushed (best effort).
  void Run(const std::stop_token& stop);
  [[nodiscard]] StreamStatus status() const;

 private:
  enum class End { kRedirect, kClosed, kFailed, kStopping };
  End RunStream(const std::string& target, const std::stop_token& stop);
  void SetConnected(bool connected, const std::string& target);

  const StreamOptions options_;
  ControlPlaneDiscovery discovery_;
  BoundedQueue<aegis::v1::AgentTelemetry>& queue_;
  const ArtifactStore& artifacts_;
  HealthRegistry::Beat& beat_;
  const Clock& clock_;
  FinalMessage final_message_;

  // A sample whose Write failed because the stream died under it (redirect, CP restart). It goes
  // first on the next stream: at-least-once across reconnects, and the CP's freshness check
  // drops it if it did make it through after all. Only touched by the writer thread.
  std::optional<aegis::v1::AgentTelemetry> carry_;

  mutable std::mutex status_mu_;
  StreamStatus status_;
};

}  // namespace aegis

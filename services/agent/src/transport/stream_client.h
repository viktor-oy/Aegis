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
  // wait for the SHUTTING_DOWN ack, well inside the 30 s terminationGracePeriod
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

// The bidi StreamTelemetry call: this thread writes the queue plus unseen artifacts, a reader thread
// handles directives. Redirect or clean close: reconnect at once; RPC error: full jitter backoff.
class StreamClient {
 public:
  using FinalMessage = std::function<aegis::v1::AgentTelemetry()>;

  StreamClient(StreamOptions options, ControlPlaneDiscovery discovery, BoundedQueue<aegis::v1::AgentTelemetry>& queue,
               const ArtifactStore& artifacts, HealthRegistry::Beat& beat, const Clock& clock,
               FinalMessage final_message);

  // returns after stop, once the final message is flushed (best effort)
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

  // a sample whose Write failed when the stream died; it goes first on the next stream (the CP drops
  // duplicates). Writer thread only.
  std::optional<aegis::v1::AgentTelemetry> carry_;

  mutable std::mutex status_mu_;
  StreamStatus status_;
};

}  // namespace aegis

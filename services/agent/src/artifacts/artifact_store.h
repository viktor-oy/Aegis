#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/btree_map.h"
#include "gpu/types.h"
#include "sanitize/sanitizer.h"

namespace aegis {

struct ArtifactLimits {
  std::size_t content_bytes = std::size_t{16} * 1024;
  std::size_t summary_bytes = std::size_t{2} * 1024;
  // Total artifact bytes attached to one telemetry message. Kafka's ~1 MiB message limit is the
  // real ceiling downstream; this keeps a single heartbeat far away from it.
  std::size_t per_message_bytes = std::size_t{48} * 1024;
};

// A sanitized, summarized, capped artifact, ready to go on the wire.
struct Artifact {
  gpu::ArtifactKind kind = gpu::ArtifactKind::kGpuStateDump;
  std::string gpu_uuid;
  std::string source;
  std::string summary;
  std::string content;
  std::string content_sha256;  // of the sanitized content before truncation
  uint64_t original_size_bytes = 0;
  bool truncated = false;
  absl::btree_map<std::string, uint32_t> redaction_counts;

  [[nodiscard]] std::size_t WireSize() const { return content.size() + summary.size() + 128; }
};

// Latest artifact per (kind, gpu). Producers Put() raw artifacts whenever they like; the store
// only replaces an entry when the sanitized content actually changed.
class ArtifactStore {
 public:
  ArtifactStore(const Sanitizer& sanitizer, ArtifactLimits limits) : sanitizer_(sanitizer), limits_(limits) {}

  // Returns true if this changed what we hold.
  bool Put(const gpu::RawArtifact& raw);
  [[nodiscard]] std::vector<Artifact> Snapshot() const;
  [[nodiscard]] const ArtifactLimits& limits() const { return limits_; }

 private:
  using Key = std::pair<gpu::ArtifactKind, std::string>;
  const Sanitizer& sanitizer_;
  ArtifactLimits limits_;
  mutable std::mutex mu_;
  std::map<Key, Artifact> artifacts_;
};

// Per-stream bookkeeping of what the control plane has already seen. A new stream (reconnect,
// redirect to another CP replica) starts empty, so the new owner gets everything once.
class ArtifactSendTracker {
 public:
  void Reset() { sent_.clear(); }
  // Picks changed artifacts that fit in `budget` bytes and marks them as sent. Whatever doesn't
  // fit stays unsent and goes out with a later message.
  std::vector<Artifact> Pick(const std::vector<Artifact>& current, std::size_t budget);

 private:
  // (kind, gpu) -> sha256 last sent on this stream. Bounded by the number of artifacts we hold.
  std::map<std::pair<gpu::ArtifactKind, std::string>, std::string> sent_;
};

}  // namespace aegis

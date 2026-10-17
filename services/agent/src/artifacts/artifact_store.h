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
  // artifact bytes per telemetry message, well under Kafka's ~1 MiB limit downstream
  std::size_t per_message_bytes = std::size_t{48} * 1024;
};

// sanitized, summarized and capped, ready for the wire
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

// latest artifact per (kind, gpu); an entry only changes when its sanitized content does
class ArtifactStore {
 public:
  ArtifactStore(const Sanitizer& sanitizer, ArtifactLimits limits) : sanitizer_(sanitizer), limits_(limits) {}

  // true if the entry changed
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

// what the CP has seen on this stream; a new stream starts empty, so a new owner gets everything once
class ArtifactSendTracker {
 public:
  void Reset() { sent_.clear(); }
  // changed artifacts that fit in `budget`, marked sent; the rest go out with a later message
  std::vector<Artifact> Pick(const std::vector<Artifact>& current, std::size_t budget);

 private:
  // (kind, gpu) -> sha256 last sent
  std::map<std::pair<gpu::ArtifactKind, std::string>, std::string> sent_;
};

}  // namespace aegis

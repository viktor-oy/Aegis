#include "artifacts/artifact_store.h"

#include "absl/strings/str_cat.h"
#include "artifacts/summarizer.h"
#include "sanitize/pseudonymizer.h"

namespace aegis {

bool ArtifactStore::Put(const gpu::RawArtifact& raw) {
  SanitizeResult clean = sanitizer_.Sanitize(raw.content);
  Artifact a;
  a.kind = raw.kind;
  a.gpu_uuid = raw.gpu_uuid;
  a.source = raw.source;
  a.original_size_bytes = clean.text.size();
  a.content_sha256 = Sha256Hex(clean.text);
  a.redaction_counts = std::move(clean.counts);

  if (raw.summary.empty()) {
    a.summary = raw.kind == gpu::ArtifactKind::kStacktrace ? SummarizeStacktrace(clean.text, limits_.summary_bytes)
                                                           : SummarizeText(clean.text, limits_.summary_bytes);
  } else {
    // Producer summaries are built from the same raw data, so they get the same scrubbing.
    SanitizeResult s = sanitizer_.Sanitize(raw.summary);
    a.summary = SummarizeText(s.text, limits_.summary_bytes);
    for (auto& [name, n] : s.counts) a.redaction_counts[name] += n;
  }

  if (clean.text.size() > limits_.content_bytes) {
    a.content = absl::StrCat(TruncateUtf8(clean.text, limits_.content_bytes), "\n[truncated]");
    a.truncated = true;
  } else {
    a.content = std::move(clean.text);
  }

  std::lock_guard lock(mu_);
  auto [it, inserted] = artifacts_.try_emplace(Key{a.kind, a.gpu_uuid});
  if (!inserted && it->second.content_sha256 == a.content_sha256 && it->second.summary == a.summary) {
    return false;
  }
  it->second = std::move(a);
  return true;
}

std::vector<Artifact> ArtifactStore::Snapshot() const {
  std::lock_guard lock(mu_);
  std::vector<Artifact> out;
  out.reserve(artifacts_.size());
  for (const auto& [key, a] : artifacts_) out.push_back(a);
  return out;
}

std::vector<Artifact> ArtifactSendTracker::Pick(const std::vector<Artifact>& current, std::size_t budget) {
  std::vector<Artifact> picked;
  std::size_t used = 0;
  for (const Artifact& a : current) {
    auto key = std::make_pair(a.kind, a.gpu_uuid);
    if (const auto it = sent_.find(key); it != sent_.end() && it->second == a.content_sha256) continue;
    // Always let one artifact through even if it alone exceeds the budget, otherwise a single
    // oversized one would block the queue forever. Content is already capped per artifact.
    if (!picked.empty() && used + a.WireSize() > budget) continue;
    used += a.WireSize();
    sent_[std::move(key)] = a.content_sha256;
    picked.push_back(a);
  }
  return picked;
}

}  // namespace aegis

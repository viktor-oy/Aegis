#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <vector>

#include "absl/time/time.h"
#include "transport/backoff.h"

namespace aegis {

// Which control-plane replica to talk to. Mirrors the Python ControlPlaneDiscovery:
//   - an owner hint (from a redirect or an accepted stream) wins,
//   - otherwise round-robin over the bootstrap URLs,
//   - failures clear the hint and back off with full jitter.
class ControlPlaneDiscovery {
 public:
  ControlPlaneDiscovery(std::vector<std::string> bootstrap_urls, FullJitterBackoff backoff);

  std::string NextTarget();
  void Accept(const std::string& target);
  void Redirect(const std::string& hint);
  absl::Duration OwnerFailed();
  [[nodiscard]] const std::optional<std::string>& owner_hint() const { return owner_hint_; }

 private:
  std::vector<std::string> bootstrap_;
  std::size_t next_ = 0;
  std::optional<std::string> owner_hint_;
  FullJitterBackoff backoff_;
};

}  // namespace aegis

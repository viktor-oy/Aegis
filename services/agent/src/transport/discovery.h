#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <vector>

#include "absl/time/time.h"
#include "transport/backoff.h"

namespace aegis {

// Which CP replica to use: the owner hint (redirect or accepted stream), else round-robin over
// the bootstrap URLs. Failures clear the hint and back off with full jitter.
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

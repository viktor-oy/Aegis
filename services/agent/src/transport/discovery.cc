#include "transport/discovery.h"

namespace aegis {

ControlPlaneDiscovery::ControlPlaneDiscovery(std::vector<std::string> bootstrap_urls, FullJitterBackoff backoff)
    : bootstrap_(std::move(bootstrap_urls)), backoff_(backoff) {}

std::string ControlPlaneDiscovery::NextTarget() {
  if (owner_hint_) return *owner_hint_;
  std::string target = bootstrap_[next_ % bootstrap_.size()];
  next_ = (next_ + 1) % bootstrap_.size();
  return target;
}

void ControlPlaneDiscovery::Accept(const std::string& target) {
  backoff_.Reset();
  owner_hint_ = target;
}

void ControlPlaneDiscovery::Redirect(const std::string& hint) {
  owner_hint_ = hint;
}

absl::Duration ControlPlaneDiscovery::OwnerFailed() {
  owner_hint_.reset();
  return backoff_.NextSleep();
}

}  // namespace aegis

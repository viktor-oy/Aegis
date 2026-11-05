#pragma once

#include <string>
#include <string_view>

namespace aegis {

// Keyed pseudonyms (HMAC-SHA256) for identifiers we want to correlate but never expose: board
// serials, process names. Same key -> same pseudonym across agents, so "this GPU again" still
// works in the postmortem without the serial leaving the node.
class Pseudonymizer {
 public:
  // An empty key means: generate a random one for this process. Pseudonyms then only match
  // within one agent lifetime, which is still better than leaking the value.
  explicit Pseudonymizer(std::string key);

  [[nodiscard]] std::string Pseudonymize(std::string_view kind, std::string_view value) const;
  [[nodiscard]] bool ephemeral() const { return ephemeral_; }

 private:
  std::string key_;
  bool ephemeral_ = false;
};

std::string Sha256Hex(std::string_view data);

}  // namespace aegis

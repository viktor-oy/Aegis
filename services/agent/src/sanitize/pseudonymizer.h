#pragma once

#include <string>
#include <string_view>

namespace aegis {

// HMAC-SHA256 pseudonyms for IDs we correlate but never expose (serials, process names).
// Same key, same pseudonym across agents.
class Pseudonymizer {
 public:
  // empty key: random per process, so pseudonyms only match within one run
  explicit Pseudonymizer(std::string key);

  [[nodiscard]] std::string Pseudonymize(std::string_view kind, std::string_view value) const;
  [[nodiscard]] bool ephemeral() const { return ephemeral_; }

 private:
  std::string key_;
  bool ephemeral_ = false;
};

std::string Sha256Hex(std::string_view data);

}  // namespace aegis

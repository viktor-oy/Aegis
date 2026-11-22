#include "sanitize/pseudonymizer.h"

#include <algorithm>
#include <array>
#include <cstdlib>

#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#include <openssl/sha.h>

#include "absl/strings/escaping.h"
#include "absl/strings/str_cat.h"

namespace aegis {
namespace {

std::string ToHex(const unsigned char* data, std::size_t len) {
  return absl::BytesToHexString(std::string_view(reinterpret_cast<const char*>(data), len));  // NOLINT
}

}  // namespace

Pseudonymizer::Pseudonymizer(std::string key) : key_(std::move(key)) {
  if (!key_.empty()) return;
  std::array<unsigned char, 32> random{};
  // RAND_bytes only fails if the CSPRNG can't be seeded, at which point nothing else is safe either.
  if (RAND_bytes(random.data(), static_cast<int>(random.size())) != 1) std::abort();
  key_.assign(reinterpret_cast<const char*>(random.data()), random.size());  // NOLINT
  ephemeral_ = true;
}

std::string Pseudonymizer::Pseudonymize(std::string_view kind, std::string_view value) const {
  if (value.empty()) return {};
  const std::string message = absl::StrCat(kind, ":", value);
  std::array<unsigned char, EVP_MAX_MD_SIZE> mac{};
  unsigned int mac_len = 0;
  // unsigned char may alias any object, so viewing the string's bytes this way is well-defined.
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
  const auto* bytes = reinterpret_cast<const unsigned char*>(message.data());
  HMAC(EVP_sha256(), key_.data(), static_cast<int>(key_.size()), bytes, message.size(), mac.data(), &mac_len);
  // 64 bits is plenty to tell a fleet's GPUs apart and short enough to read in an incident report.
  return absl::StrCat("ps_", ToHex(mac.data(), std::min<std::size_t>(mac_len, 8)));
}

std::string Sha256Hex(std::string_view data) {
  std::array<unsigned char, SHA256_DIGEST_LENGTH> digest{};
  SHA256(reinterpret_cast<const unsigned char*>(data.data()), data.size(), digest.data());  // NOLINT
  return ToHex(digest.data(), digest.size());
}

}  // namespace aegis

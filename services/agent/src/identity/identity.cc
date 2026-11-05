#include "identity/identity.h"

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"

namespace aegis {
namespace {

constexpr bool IsAlnumLower(char c) {
  return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
}

absl::Status ValidateDnsLike(std::string_view what, std::string_view value, std::size_t max_len) {
  if (value.empty()) return absl::InvalidArgumentError(absl::StrCat(what, " is empty"));
  if (value.size() > max_len) {
    return absl::InvalidArgumentError(absl::StrCat(what, " is longer than ", max_len, " characters"));
  }
  for (const char c : value) {
    if (!IsAlnumLower(c) && c != '-' && c != '.') {
      return absl::InvalidArgumentError(absl::StrCat(what, " '", value, "' contains '", std::string_view(&c, 1),
                                                     "'; only lowercase alphanumerics, '-' and '.' are allowed"));
    }
  }
  if (!IsAlnumLower(value.front()) || !IsAlnumLower(value.back())) {
    return absl::InvalidArgumentError(
        absl::StrCat(what, " '", value, "' must start and end with an alphanumeric character"));
  }
  return absl::OkStatus();
}

}  // namespace

absl::StatusOr<WorkerId> ParseWorkerId(std::string_view value) {
  // 253 (namespace) + "--" + 253 (pod) is the theoretical max; real ones are far shorter.
  if (auto st = ValidateDnsLike("AEGIS_WORKER_ID", value, 508); !st.ok()) return st;
  return WorkerId(std::string(value));
}

absl::StatusOr<NodeId> ParseNodeId(std::string_view value) {
  if (auto st = ValidateDnsLike("AEGIS_NODE_ID", value, 253); !st.ok()) return st;
  return NodeId(std::string(value));
}

}  // namespace aegis

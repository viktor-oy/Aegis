#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "absl/container/btree_map.h"
#include "absl/status/statusor.h"

namespace re2 {
class RE2;
}

namespace aegis {

struct RedactionRuleSpec {
  const char* name;
  const char* pattern;
  const char* replacement;
  bool repeat_until_stable;
};

struct SanitizeResult {
  std::string text;
  absl::btree_map<std::string, uint32_t> counts;  // rule name -> replacements; never the values
  bool lines_truncated = false;
};

// Zero-trust scrubbing for anything free-text that leaves the node (stack traces, DCGM messages,
// log lines). Rules come from contracts/redaction/patterns.json, the same file the composer uses
// as a second line of defence before the LLM call.
//
// RE2 rather than std::regex: linear time (no catastrophic backtracking on hostile input) and no
// recursion that can blow the stack on a 16 KiB stack trace.
class Sanitizer {
 public:
  static absl::StatusOr<std::unique_ptr<Sanitizer>> Create();
  ~Sanitizer();
  Sanitizer(const Sanitizer&) = delete;
  Sanitizer& operator=(const Sanitizer&) = delete;

  // Full pipeline: repair UTF-8, strip ANSI escapes and control chars, apply the rules, cap lines.
  [[nodiscard]] SanitizeResult Sanitize(std::string_view input) const;
  // Rules only; what the shared golden vectors check.
  [[nodiscard]] SanitizeResult ApplyRules(std::string_view input) const;

  [[nodiscard]] std::size_t rule_count() const { return rules_.size(); }

 private:
  struct Rule {
    std::string name;
    std::unique_ptr<re2::RE2> re;
    std::string replacement;
    bool repeat_until_stable;
  };
  Sanitizer() = default;
  std::vector<Rule> rules_;
};

// Building blocks, exposed for tests and for callers that only need normalization.
std::string RepairUtf8(std::string_view input);            // invalid sequences -> U+FFFD
std::string StripTerminalControl(std::string_view input);  // ANSI CSI/OSC + C0 controls except \n \t
std::string CapLineLength(std::string_view input, std::size_t max_bytes, bool* truncated);

}  // namespace aegis

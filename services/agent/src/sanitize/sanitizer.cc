#include "sanitize/sanitizer.h"

#include <utility>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "re2/re2.h"

namespace aegis {
namespace {

#include "aegis/redaction_spec.inc"

constexpr std::string_view kReplacementChar = "\xEF\xBF\xBD";
constexpr std::string_view kTruncatedMarker = " [line truncated]";
constexpr int kMaxRepeatPasses = 4;  // repeat rules exist for adjacent matches; 4 is plenty

// Length of a valid UTF-8 sequence starting at s[i], or 0 if it isn't one.
std::size_t ValidUtf8Length(std::string_view s, std::size_t i) {
  const auto b0 = static_cast<unsigned char>(s[i]);
  auto cont = [&](std::size_t k) {
    return i + k < s.size() && (static_cast<unsigned char>(s[i + k]) & 0xC0U) == 0x80U;
  };
  if (b0 < 0x80U) return 1;
  if (b0 >= 0xC2U && b0 <= 0xDFU) return cont(1) ? 2 : 0;
  if (b0 >= 0xE0U && b0 <= 0xEFU) {
    if (!cont(1) || !cont(2)) return 0;
    const auto b1 = static_cast<unsigned char>(s[i + 1]);
    if (b0 == 0xE0U && b1 < 0xA0U) return 0;   // overlong
    if (b0 == 0xEDU && b1 >= 0xA0U) return 0;  // UTF-16 surrogates
    return 3;
  }
  if (b0 >= 0xF0U && b0 <= 0xF4U) {
    if (!cont(1) || !cont(2) || !cont(3)) return 0;
    const auto b1 = static_cast<unsigned char>(s[i + 1]);
    if (b0 == 0xF0U && b1 < 0x90U) return 0;   // overlong
    if (b0 == 0xF4U && b1 >= 0x90U) return 0;  // > U+10FFFF
    return 4;
  }
  return 0;
}

}  // namespace

std::string RepairUtf8(std::string_view input) {
  // proto3 strings must be valid UTF-8 and the Go side rejects the whole message otherwise, so a
  // single bad byte in a crash log would cost us the heartbeat. Not worth it.
  std::string out;
  out.reserve(input.size());
  for (std::size_t i = 0; i < input.size();) {
    const std::size_t n = ValidUtf8Length(input, i);
    if (n == 0) {
      out.append(kReplacementChar);
      ++i;
    } else {
      out.append(input.substr(i, n));
      i += n;
    }
  }
  return out;
}

std::string StripTerminalControl(std::string_view input) {
  std::string out;
  out.reserve(input.size());
  for (std::size_t i = 0; i < input.size(); ++i) {
    const auto c = static_cast<unsigned char>(input[i]);
    if (c == 0x1BU) {
      // ESC [ ... final-byte (CSI), ESC ] ... BEL/ST (OSC), or a short escape (below).
      if (i + 1 < input.size() && input[i + 1] == '[') {
        i += 2;
        const auto csi_final = [](char ch) { return ch >= '@' && ch <= '~'; };
        while (i < input.size() && !csi_final(input[i])) ++i;
      } else if (i + 1 < input.size() && input[i + 1] == ']') {
        i += 2;
        // OSC ends at BEL or at ST (ESC backslash).
        const auto at_st = [&input](std::size_t j) {
          return input[j] == '\x1b' && j + 1 < input.size() && input[j + 1] == '\\';
        };
        while (i < input.size() && input[i] != '\a' && !at_st(i)) ++i;
        if (i < input.size() && input[i] == '\x1b') ++i;
      } else {
        // ESC 7, ESC c, ESC ( B: intermediates 0x20-0x2F, then one final byte 0x30-0x7E (ECMA-48).
        // Anything else is not part of the escape and stays. Dropping "ESC + next byte" blindly
        // split UTF-8 sequences (ESC before an e-acute left a stray continuation byte); the fuzzer
        // found that one.
        const auto byte_at = [&input](std::size_t j) { return static_cast<unsigned char>(input[j]); };
        std::size_t j = i + 1;
        while (j < input.size() && byte_at(j) >= 0x20U && byte_at(j) <= 0x2FU) ++j;
        if (j < input.size() && byte_at(j) >= 0x30U && byte_at(j) <= 0x7EU) i = j;
      }
      continue;
    }
    if (c == '\n' || c == '\t' || (c >= 0x20U && c != 0x7FU)) out.push_back(static_cast<char>(c));
  }
  return out;
}

std::string CapLineLength(std::string_view input, std::size_t max_bytes, bool* truncated) {
  std::string out;
  out.reserve(input.size());
  std::size_t start = 0;
  while (start <= input.size()) {
    const std::size_t nl = input.find('\n', start);
    const std::size_t end = nl == std::string_view::npos ? input.size() : nl;
    std::string_view line = input.substr(start, end - start);
    if (line.size() > max_bytes) {
      std::size_t cut = max_bytes;
      // Back up to a code point boundary so we don't manufacture invalid UTF-8 ourselves.
      while (cut > 0 && (static_cast<unsigned char>(line[cut]) & 0xC0U) == 0x80U) --cut;
      out.append(line.substr(0, cut));
      out.append(kTruncatedMarker);
      if (truncated != nullptr) *truncated = true;
    } else {
      out.append(line);
    }
    if (nl == std::string_view::npos) break;
    out.push_back('\n');
    start = nl + 1;
  }
  return out;
}

absl::StatusOr<std::unique_ptr<Sanitizer>> Sanitizer::Create() {
  std::unique_ptr<Sanitizer> s(new Sanitizer());
  RE2::Options options;
  options.set_log_errors(false);
  for (const RedactionRuleSpec& spec : kRedactionRules) {
    auto re = std::make_unique<RE2>(spec.pattern, options);
    if (!re->ok()) {
      return absl::InternalError(absl::StrCat("redaction rule ", spec.name, " does not compile: ", re->error()));
    }
    std::string why;
    if (!re->CheckRewriteString(spec.replacement, &why)) {
      return absl::InternalError(absl::StrCat("redaction rule ", spec.name, " has a bad replacement: ", why));
    }
    s->rules_.push_back(Rule{spec.name, std::move(re), spec.replacement, spec.repeat_until_stable});
  }
  return s;
}

Sanitizer::~Sanitizer() = default;

SanitizeResult Sanitizer::ApplyRules(std::string_view input) const {
  SanitizeResult result;
  result.text = std::string(input);
  for (const Rule& rule : rules_) {
    for (int pass = 0; pass < kMaxRepeatPasses; ++pass) {
      const int n = RE2::GlobalReplace(&result.text, *rule.re, rule.replacement);
      if (n > 0) result.counts[rule.name] += static_cast<uint32_t>(n);
      if (n == 0 || !rule.repeat_until_stable) break;
    }
  }
  return result;
}

SanitizeResult Sanitizer::Sanitize(std::string_view input) const {
  SanitizeResult result = ApplyRules(StripTerminalControl(RepairUtf8(input)));
  result.text = CapLineLength(result.text, kMaxLineLength, &result.lines_truncated);
  return result;
}

}  // namespace aegis

#include "artifacts/summarizer.h"

#include <algorithm>
#include <vector>

#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/str_split.h"
#include "absl/strings/strip.h"

namespace aegis {
namespace {

constexpr std::size_t kMaxFrames = 8;

bool IsErrorLine(std::string_view line) {
  // Python tracebacks, C++ terminate/abort, CUDA runtime errors, signals from crash handlers.
  static constexpr std::string_view kMarkers[] = {"Traceback",
                                                  "Error",
                                                  "Exception",
                                                  "error:",
                                                  "SIGSEGV",
                                                  "SIGABRT",
                                                  "SIGBUS",
                                                  "SIGFPE",
                                                  "Segmentation fault",
                                                  "terminate called",
                                                  "Aborted",
                                                  "CUDA error",
                                                  "NCCL",
                                                  "Fatal",
                                                  "panic:"};
  return std::ranges::any_of(kMarkers, [line](std::string_view m) { return absl::StrContains(line, m); });
}

bool IsFrameLine(std::string_view line) {
  const std::string_view t = absl::StripLeadingAsciiWhitespace(line);
  return absl::StartsWith(t, "File \"") || absl::StartsWith(t, "at ") ||
         (t.size() > 1 && t[0] == '#' && t[1] >= '0' && t[1] <= '9') || absl::StartsWith(t, "frame #");
}

}  // namespace

std::string TruncateUtf8(std::string_view text, std::size_t max_bytes) {
  if (text.size() <= max_bytes) return std::string(text);
  std::size_t cut = max_bytes;
  while (cut > 0 && (static_cast<unsigned char>(text[cut]) & 0xC0U) == 0x80U) --cut;
  return std::string(text.substr(0, cut));
}

std::string SummarizeText(std::string_view text, std::size_t max_bytes) {
  if (text.size() <= max_bytes) return std::string(text);
  constexpr std::string_view kEllipsis = "\n...";
  return absl::StrCat(TruncateUtf8(text, max_bytes > kEllipsis.size() ? max_bytes - kEllipsis.size() : 0), kEllipsis);
}

std::string SummarizeStacktrace(std::string_view trace, std::size_t max_bytes) {
  std::vector<std::string> keep;
  std::size_t frames = 0;
  std::string_view previous;
  std::size_t repeats = 0;
  auto flush_repeats = [&] {
    if (repeats > 0) keep.push_back(absl::StrCat("    ... previous frame repeated ", repeats, " more times"));
    repeats = 0;
  };

  for (std::string_view line : absl::StrSplit(trace, '\n')) {
    if (absl::StripAsciiWhitespace(line).empty()) continue;
    if (line == previous) {
      ++repeats;
      continue;
    }
    flush_repeats();
    previous = line;
    if (IsErrorLine(line)) {
      keep.emplace_back(line);
    } else if (IsFrameLine(line)) {
      if (frames < kMaxFrames) keep.emplace_back(line);
      ++frames;
    }
  }
  flush_repeats();
  if (frames > kMaxFrames) keep.push_back(absl::StrCat("    ... ", frames - kMaxFrames, " more frames"));
  if (keep.empty()) return SummarizeText(trace, max_bytes);
  return SummarizeText(absl::StrJoin(keep, "\n"), max_bytes);
}

}  // namespace aegis

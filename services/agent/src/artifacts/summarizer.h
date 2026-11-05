#pragma once

#include <cstddef>
#include <string>
#include <string_view>

namespace aegis {

// Deterministic summaries (no AI on the node). The composer only falls back to the summary when
// an artifact is too big to inline in the prompt, so these favour "what failed and where".

// Keeps the error/signal lines, the first frames, and collapses runs of identical frames, e.g. a
// recursion that otherwise fills the whole budget with the same line.
std::string SummarizeStacktrace(std::string_view trace, std::size_t max_bytes);

// Generic fallback: first lines up to the budget.
std::string SummarizeText(std::string_view text, std::size_t max_bytes);

// Cuts at a UTF-8 boundary, never mid code point.
std::string TruncateUtf8(std::string_view text, std::size_t max_bytes);

}  // namespace aegis

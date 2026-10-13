#pragma once

#include <cstddef>
#include <string>
#include <string_view>

namespace aegis {

// deterministic, no AI on the node; used when an artifact is too big for the prompt

// error/signal lines and the first frames; runs of identical frames (recursion) collapse
std::string SummarizeStacktrace(std::string_view trace, std::size_t max_bytes);

// Generic fallback: first lines up to the budget.
std::string SummarizeText(std::string_view text, std::size_t max_bytes);

// Cuts at a UTF-8 boundary, never mid code point.
std::string TruncateUtf8(std::string_view text, std::size_t max_bytes);

}  // namespace aegis

#include "config/env.h"

#include <cstdlib>

namespace aegis {

std::optional<std::string> ProcessEnv::Get(std::string_view name) const {
  // getenv needs a NUL-terminated name; the names are short literals, so the copy is cheap.
  const char* value = std::getenv(std::string(name).c_str());  // NOLINT(concurrency-mt-unsafe): read-only after startup
  if (value == nullptr) return std::nullopt;
  return std::string(value);
}

std::optional<std::string> MapEnv::Get(std::string_view name) const {
  const auto it = values_.find(name);
  if (it == values_.end()) return std::nullopt;
  return it->second;
}

}  // namespace aegis

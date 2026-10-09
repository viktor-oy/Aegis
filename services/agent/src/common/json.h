#pragma once

#include <string>

#include "nlohmann/json.hpp"

namespace aegis {

// insertion order, so dumps read top-down and hash the same every time
using Json = nlohmann::ordered_json;

// never throws: bad UTF-8 (driver strings, process names) becomes U+FFFD, NaN/Inf become null
inline std::string Dump(const Json& j, bool pretty = false) {
  return j.dump(pretty ? 2 : -1, ' ', false, Json::error_handler_t::replace);
}

}  // namespace aegis

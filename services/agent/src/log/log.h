#pragma once

#include <initializer_list>
#include <mutex>
#include <string>
#include <string_view>

#include "common/json.h"

namespace aegis::log {

enum class Level { kDebug, kInfo, kWarn, kError };

struct Field {
  std::string_view key;
  Json value;  // numbers and bools stay typed in JSON, like Go's slog
};

// same formats as services/pkg/pylogger: LOG_FORMAT=text|json, AEGIS_DEBUG=true
struct Options {
  bool json = false;
  bool debug = false;
  std::string instance_id;
};

void Configure(Options options);

void Write(Level level, std::string_view component, std::string_view event, std::string_view message,
           std::initializer_list<Field> fields = {});

inline void Debug(std::string_view component, std::string_view event, std::string_view message,
                  std::initializer_list<Field> fields = {}) {
  Write(Level::kDebug, component, event, message, fields);
}
inline void Info(std::string_view component, std::string_view event, std::string_view message,
                 std::initializer_list<Field> fields = {}) {
  Write(Level::kInfo, component, event, message, fields);
}
inline void Warn(std::string_view component, std::string_view event, std::string_view message,
                 std::initializer_list<Field> fields = {}) {
  Write(Level::kWarn, component, event, message, fields);
}
inline void Error(std::string_view component, std::string_view event, std::string_view message,
                  std::initializer_list<Field> fields = {}) {
  Write(Level::kError, component, event, message, fields);
}

}  // namespace aegis::log

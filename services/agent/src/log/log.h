#pragma once

#include <functional>
#include <initializer_list>
#include <mutex>
#include <string>
#include <string_view>

namespace aegis::log {

enum class Level { kDebug, kInfo, kWarn, kError };

struct Field {
  std::string_view key;
  std::string value;
};

// Same two formats as services/pkg/pylogger so agent, composer and CP logs read alike:
// LOG_FORMAT=text (default) or json, AEGIS_DEBUG=true for debug lines.
struct Options {
  bool json = false;
  bool debug = false;
  std::string instance_id;
};

void Configure(Options options);

// Every emitted line is also handed to the tee (the diagnostic buffer keeps the last N).
void SetTee(std::function<void(std::string_view)> tee);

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

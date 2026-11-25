#include "log/log.h"

#include <cstdio>

#include "absl/strings/ascii.h"
#include "absl/strings/str_format.h"
#include "absl/time/clock.h"
#include "common/json.h"

namespace aegis::log {
namespace {

struct State {
  std::mutex mu;
  Options options;
};

State& state() {
  static auto* s = new State();  // never destroyed: threads may still log during exit
  return *s;
}

std::string_view LevelName(Level level) {
  switch (level) {
    case Level::kDebug:
      return "DEBUG";
    case Level::kInfo:
      return "INFO";
    case Level::kWarn:
      return "WARN";
    case Level::kError:
      return "ERROR";
  }
  return "INFO";
}

std::string FormatText(const Options& o, Level level, std::string_view component, std::string_view event,
                       std::string_view message, std::initializer_list<Field> fields) {
  std::string line = absl::FormatTime("%Y-%m-%d %H:%M:%E3S", absl::Now(), absl::LocalTimeZone());
  absl::StrAppendFormat(&line, " [%-5s]", LevelName(level));
  if (!o.instance_id.empty()) absl::StrAppendFormat(&line, " [%s]", o.instance_id);
  if (!component.empty()) absl::StrAppendFormat(&line, " [%-15s]", absl::AsciiStrToUpper(component));
  if (!event.empty()) absl::StrAppendFormat(&line, " [%-15s]", absl::AsciiStrToUpper(event));
  absl::StrAppendFormat(&line, " | msg=\"%s\"", message);
  for (const auto& f : fields) {
    absl::StrAppendFormat(&line, " %s=\"%s\"", f.key, f.value.is_string() ? f.value.get<std::string>() : Dump(f.value));
  }
  return line;
}

std::string FormatJson(const Options& o, Level level, std::string_view component, std::string_view event,
                       std::string_view message, std::initializer_list<Field> fields) {
  Json j = {{"time", absl::FormatTime("%Y-%m-%dT%H:%M:%E3SZ", absl::Now(), absl::UTCTimeZone())},
            {"level", LevelName(level)},
            {"msg", message}};
  if (!component.empty()) j["component"] = component;
  if (!event.empty()) j["event"] = event;
  if (!o.instance_id.empty()) j["instance_id"] = o.instance_id;
  for (const auto& f : fields) j[std::string(f.key)] = f.value;
  return Dump(j);
}

}  // namespace

void Configure(Options options) {
  std::lock_guard lock(state().mu);
  state().options = std::move(options);
}

void Write(Level level, std::string_view component, std::string_view event, std::string_view message,
           std::initializer_list<Field> fields) {
  State& s = state();
  std::lock_guard lock(s.mu);
  if (level == Level::kDebug && !s.options.debug) return;
  std::string line = s.options.json ? FormatJson(s.options, level, component, event, message, fields)
                                    : FormatText(s.options, level, component, event, message, fields);
  line.push_back('\n');
  // nowhere to report a failed stdout write
  static_cast<void>(std::fwrite(line.data(), 1, line.size(), stdout));
  static_cast<void>(std::fflush(stdout));
}

}  // namespace aegis::log

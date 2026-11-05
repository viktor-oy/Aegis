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
  std::function<void(std::string_view)> tee;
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
  for (const auto& f : fields) absl::StrAppendFormat(&line, " %s=\"%s\"", f.key, f.value);
  return line;
}

std::string FormatJson(const Options& o, Level level, std::string_view component, std::string_view event,
                       std::string_view message, std::initializer_list<Field> fields) {
  JsonWriter w;
  w.BeginObject()
      .Field("time", absl::FormatTime("%Y-%m-%dT%H:%M:%E3SZ", absl::Now(), absl::UTCTimeZone()))
      .Field("level", LevelName(level))
      .Field("msg", message);
  if (!component.empty()) w.Field("component", component);
  if (!event.empty()) w.Field("event", event);
  if (!o.instance_id.empty()) w.Field("instance_id", o.instance_id);
  for (const auto& f : fields) w.Field(f.key, f.value);
  w.EndObject();
  return std::move(w).Take();
}

}  // namespace

void Configure(Options options) {
  std::lock_guard lock(state().mu);
  state().options = std::move(options);
}

void SetTee(std::function<void(std::string_view)> tee) {
  std::lock_guard lock(state().mu);
  state().tee = std::move(tee);
}

void Write(Level level, std::string_view component, std::string_view event, std::string_view message,
           std::initializer_list<Field> fields) {
  State& s = state();
  std::lock_guard lock(s.mu);
  if (level == Level::kDebug && !s.options.debug) return;
  std::string line = s.options.json ? FormatJson(s.options, level, component, event, message, fields)
                                    : FormatText(s.options, level, component, event, message, fields);
  line.push_back('\n');
  // Nowhere left to report a failed write to stdout, so the results are dropped on purpose.
  static_cast<void>(std::fwrite(line.data(), 1, line.size(), stdout));
  static_cast<void>(std::fflush(stdout));
  if (s.tee) s.tee(std::string_view(line).substr(0, line.size() - 1));
}

}  // namespace aegis::log

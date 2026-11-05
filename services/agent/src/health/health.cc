#include "health/health.h"

#include <string_view>

#include "absl/strings/str_cat.h"
#include "common/json.h"

namespace aegis {
namespace {

int64_t ToNs(std::chrono::steady_clock::time_point t) {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
}

std::string_view StateName(CheckResult::State s) {
  switch (s) {
    case CheckResult::State::kOk:
      return "ok";
    case CheckResult::State::kDegraded:
      return "degraded";
    case CheckResult::State::kFailing:
      return "failing";
  }
  return "failing";
}

}  // namespace

std::string HealthReport::ToJson() const {
  JsonWriter w;
  std::string_view status = "failing";
  if (ok) status = degraded ? "degraded" : "ok";
  w.BeginObject().Field("status", status).Key("checks").BeginObject();
  for (const auto& [name, r] : checks) {
    w.Key(name).BeginObject().Field("status", StateName(r.state));
    if (!r.detail.empty()) w.Field("detail", r.detail);
    w.EndObject();
  }
  w.EndObject().EndObject();
  return std::move(w).Take();
}

HealthRegistry::Beat::Beat(std::string name, absl::Duration period, const Clock& clock)
    : name_(std::move(name)),
      period_(absl::ToChronoNanoseconds(period)),
      clock_(clock),
      last_tick_ns_(ToNs(clock.Steady())) {}

void HealthRegistry::Beat::Tick() {
  last_tick_ns_.store(ToNs(clock_.Steady()), std::memory_order_relaxed);
  busy_until_ns_.store(0, std::memory_order_relaxed);
}

void HealthRegistry::Beat::BusyFor(absl::Duration budget) {
  const auto until = clock_.Steady() + absl::ToChronoNanoseconds(budget);
  busy_until_ns_.store(ToNs(until), std::memory_order_relaxed);
}

absl::Duration HealthRegistry::Beat::SinceLastTick(std::chrono::steady_clock::time_point now) const {
  return absl::Nanoseconds(ToNs(now) - last_tick_ns_.load(std::memory_order_relaxed));
}

bool HealthRegistry::Beat::Stalled(std::chrono::steady_clock::time_point now) const {
  const int64_t now_ns = ToNs(now);
  if (now_ns < busy_until_ns_.load(std::memory_order_relaxed)) return false;
  return now_ns - last_tick_ns_.load(std::memory_order_relaxed) > 3 * period_.count();
}

HealthRegistry::Beat& HealthRegistry::RegisterBeat(std::string name, absl::Duration period) {
  std::lock_guard lock(mu_);
  beats_.push_back(std::unique_ptr<Beat>(new Beat(std::move(name), period, clock_)));
  return *beats_.back();
}

void HealthRegistry::RegisterReadiness(std::string name, std::function<CheckResult()> check) {
  std::lock_guard lock(mu_);
  readiness_.emplace_back(std::move(name), std::move(check));
}

HealthReport HealthRegistry::Liveness() const {
  HealthReport report;
  const auto now = clock_.Steady();
  std::lock_guard lock(mu_);
  for (const auto& beat : beats_) {
    if (beat->Stalled(now)) {
      report.ok = false;
      report.checks.emplace_back(
          beat->name(),
          CheckResult::Failing(absl::StrCat("no progress for ", absl::FormatDuration(beat->SinceLastTick(now)))));
    } else {
      report.checks.emplace_back(beat->name(), CheckResult::Ok());
    }
  }
  return report;
}

HealthReport HealthRegistry::Readiness() const {
  HealthReport report;
  std::vector<std::pair<std::string, std::function<CheckResult()>>> checks;
  {
    std::lock_guard lock(mu_);
    checks = readiness_;
  }
  // Run outside the lock: checks may take their own locks.
  for (auto& [name, check] : checks) {
    CheckResult r = check();
    if (r.state == CheckResult::State::kFailing) report.ok = false;
    if (r.state == CheckResult::State::kDegraded) report.degraded = true;
    report.checks.emplace_back(name, std::move(r));
  }
  return report;
}

}  // namespace aegis

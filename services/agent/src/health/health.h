#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "absl/time/time.h"
#include "common/time.h"

namespace aegis {

struct CheckResult {
  enum class State { kOk, kDegraded, kFailing };
  State state = State::kOk;
  std::string detail;

  static CheckResult Ok(std::string detail = {}) { return {State::kOk, std::move(detail)}; }
  static CheckResult Degraded(std::string detail) { return {State::kDegraded, std::move(detail)}; }
  static CheckResult Failing(std::string detail) { return {State::kFailing, std::move(detail)}; }
};

struct HealthReport {
  bool ok = true;
  bool degraded = false;
  std::vector<std::pair<std::string, CheckResult>> checks;
  [[nodiscard]] std::string ToJson() const;
};

// Liveness: every long-running thread owns a Beat and ticks it from its loop. If a thread stops
// ticking for more than 3 periods it is wedged (deadlock, a hung driver call...) and kubelet
// should restart us. Readiness: "can this agent do its job", checked on demand.
class HealthRegistry {
 public:
  class Beat {
   public:
    void Tick();
    // A long, legitimate block (a 60 s DCGM diagnostic) that shouldn't count as a stall.
    void BusyFor(absl::Duration budget);
    [[nodiscard]] bool Stalled(std::chrono::steady_clock::time_point now) const;
    [[nodiscard]] const std::string& name() const { return name_; }
    [[nodiscard]] absl::Duration SinceLastTick(std::chrono::steady_clock::time_point now) const;

   private:
    friend class HealthRegistry;
    Beat(std::string name, absl::Duration period, const Clock& clock);
    std::string name_;
    std::chrono::nanoseconds period_;
    const Clock& clock_;
    std::atomic<int64_t> last_tick_ns_;
    std::atomic<int64_t> busy_until_ns_{0};
  };

  explicit HealthRegistry(const Clock& clock) : clock_(clock) {}

  Beat& RegisterBeat(std::string name, absl::Duration period);
  void RegisterReadiness(std::string name, std::function<CheckResult()> check);

  [[nodiscard]] HealthReport Liveness() const;
  [[nodiscard]] HealthReport Readiness() const;

 private:
  const Clock& clock_;
  mutable std::mutex mu_;
  std::vector<std::unique_ptr<Beat>> beats_;
  std::vector<std::pair<std::string, std::function<CheckResult()>>> readiness_;
};

}  // namespace aegis

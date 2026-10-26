#pragma once

#include <memory>
#include <thread>

#include "absl/status/statusor.h"
#include "config/config.h"

namespace aegis {

// Owns every thread: collector, CP stream (+ reader), SDC scheduler, admin API, XID watcher.
// Shutdown: stop sampling, send SHUTTING_DOWN, abort any SDC test, then close the admin API.
class Agent {
 public:
  // config errors surface here, so main() can exit with EX_CONFIG
  static absl::StatusOr<std::unique_ptr<Agent>> Create(AgentConfig config);
  ~Agent();
  Agent(const Agent&) = delete;
  Agent& operator=(const Agent&) = delete;

  absl::Status Start();
  void Shutdown();

 private:
  struct State;
  explicit Agent(std::unique_ptr<State> state);
  std::unique_ptr<State> s_;
};

}  // namespace aegis

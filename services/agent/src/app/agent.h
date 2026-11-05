#pragma once

#include <memory>
#include <thread>

#include "absl/status/statusor.h"
#include "config/config.h"

namespace aegis {

// Wires the agent together and owns every thread:
//   collector    samples the GPU provider every heartbeat interval
//   stream       gRPC telemetry stream to the owning control-plane replica (+ its reader thread)
//   sdc          idle-gated SDC tests
//   admin        HTTP API (cpp-httplib's own pool)
//   xid          NVML event wait (inside the NVIDIA provider)
// Shutdown order matters and is the reverse of the data flow: stop sampling, flush the
// SHUTTING_DOWN sample to the CP, abort any running SDC test, then close the admin API.
class Agent {
 public:
  // Everything that can fail on configuration happens here, so main() can map it to EX_CONFIG.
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

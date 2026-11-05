#pragma once

#include <mutex>
#include <optional>
#include <string>
#include <string_view>

namespace aegis {

// Fault-injection state driven by POST /simulate. Two families of modes:
//  - agent-process modes (missed_heartbeat, freeze, network_partition, restart) change what the
//    agent itself does, so they work with any data source, including GPU-MOCK;
//  - GPU / model-server modes only make sense for the SYNTHETIC source. With GPU-MOCK, GPU faults
//    belong to nvml-mock-ctl, not to us.
class SimulationState {
 public:
  explicit SimulationState(std::string mode = "normal") : mode_(std::move(mode)) {}

  // Same semantics as the Python agent: the forced correlation id sticks until the next call.
  void Set(std::string mode, std::optional<std::string> correlation_id);

  [[nodiscard]] std::string mode() const;
  [[nodiscard]] std::optional<std::string> forced_correlation_id() const;
  [[nodiscard]] bool SuppressesHeartbeat() const;

  [[nodiscard]] static bool IsKnownMode(std::string_view mode);
  [[nodiscard]] static bool IsAgentProcessMode(std::string_view mode);
  [[nodiscard]] static std::string_view KnownModesList();

 private:
  mutable std::mutex mu_;
  std::string mode_;
  std::optional<std::string> correlation_id_;
};

}  // namespace aegis

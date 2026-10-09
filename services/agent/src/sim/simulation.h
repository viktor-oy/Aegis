#pragma once

#include <mutex>
#include <optional>
#include <string>
#include <string_view>

namespace aegis {

// POST /simulate state. Agent-process modes (missed_heartbeat, freeze, network_partition, restart)
// work with any source; GPU/model-server modes are SYNTHETIC only (GPU-MOCK uses nvml-mock-ctl).
class SimulationState {
 public:
  explicit SimulationState(std::string mode = "normal") : mode_(std::move(mode)) {}

  // the forced correlation id sticks until the next call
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

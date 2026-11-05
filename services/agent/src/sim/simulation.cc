#include "sim/simulation.h"

#include <algorithm>
#include <array>

namespace aegis {
namespace {

constexpr std::array<std::string_view, 5> kAgentProcessModes = {"normal", "missed_heartbeat", "freeze",
                                                                "network_partition", "restart"};
constexpr std::array<std::string_view, 6> kSyntheticOnlyModes = {"vram_pressure", "overheat",    "latency_spike",
                                                                 "ecc_burst",     "model_crash", "sdc"};

template <std::size_t N>
bool Contains(const std::array<std::string_view, N>& modes, std::string_view mode) {
  return std::ranges::find(modes, mode) != modes.end();
}

}  // namespace

void SimulationState::Set(std::string mode, std::optional<std::string> correlation_id) {
  std::lock_guard lock(mu_);
  mode_ = std::move(mode);
  correlation_id_ = std::move(correlation_id);
}

std::string SimulationState::mode() const {
  std::lock_guard lock(mu_);
  return mode_;
}

std::optional<std::string> SimulationState::forced_correlation_id() const {
  std::lock_guard lock(mu_);
  return correlation_id_;
}

bool SimulationState::SuppressesHeartbeat() const {
  std::lock_guard lock(mu_);
  return mode_ == "missed_heartbeat" || mode_ == "freeze" || mode_ == "network_partition";
}

bool SimulationState::IsKnownMode(std::string_view mode) {
  return Contains(kAgentProcessModes, mode) || Contains(kSyntheticOnlyModes, mode);
}

bool SimulationState::IsAgentProcessMode(std::string_view mode) {
  return Contains(kAgentProcessModes, mode);
}

std::string_view SimulationState::KnownModesList() {
  return "normal, vram_pressure, overheat, latency_spike, missed_heartbeat, freeze, ecc_burst, "
         "model_crash, network_partition, restart, sdc";
}

}  // namespace aegis

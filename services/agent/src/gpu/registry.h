#pragma once

#include <memory>

#include "absl/status/statusor.h"
#include "config/config.h"
#include "gpu/provider.h"

namespace aegis {
class SimulationState;
}

namespace aegis::gpu {

// Picks and initializes the provider for this agent:
//   SYNTHETIC            -> the synthetic provider
//   GPU / GPU-MOCK       -> AEGIS_GPU_VENDOR if set (verified against the hardware), otherwise
//                           autodetect through each registered vendor's probe
// Any failure is a configuration problem and the agent exits with EX_CONFIG (78). We never fall
// back to synthetic data on a GPU node.
absl::StatusOr<std::unique_ptr<GpuProvider>> SelectProvider(const AgentConfig& config, ProviderContext context,
                                                            const SimulationState& simulation);

// The declared GPU type has to match what the driver reports. Exposed for tests.
absl::Status VerifyTypeHint(const GpuTypeHint& hint, const SystemInfo& system);

}  // namespace aegis::gpu

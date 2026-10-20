#pragma once

#include <memory>

#include "absl/status/statusor.h"
#include "config/config.h"
#include "gpu/provider.h"

namespace aegis {
class SimulationState;
}

namespace aegis::gpu {

// SYNTHETIC -> synthetic provider; GPU / GPU-MOCK -> AEGIS_GPU_VENDOR (verified) or autodetect.
// Any failure exits 78 (EX_CONFIG): a GPU node never falls back to synthetic data.
absl::StatusOr<std::unique_ptr<GpuProvider>> SelectProvider(const AgentConfig& config, ProviderContext context,
                                                            const SimulationState& simulation);

// the declared GPU type must match the driver; exposed for tests
absl::Status VerifyTypeHint(const GpuTypeHint& hint, const SystemInfo& system);

}  // namespace aegis::gpu

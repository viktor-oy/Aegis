#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "gpu/provider.h"

namespace aegis {
class SimulationState;
}

namespace aegis::gpu {

struct SyntheticOptions {
  std::string worker_id;
  std::string model_hint;  // AEGIS_GPU_MODEL picks a profile (h100, a100, l4); empty = generic
  uint64_t seed = 17;
};

// SYNTHETIC: port of the Python SyntheticCollector, for fast tests and machines without GPU tooling.
// Realistic GPU simulation is nvml-mock's job (GPU-MOCK).
std::unique_ptr<GpuProvider> MakeSyntheticProvider(SyntheticOptions options, ProviderContext context,
                                                   const SimulationState& simulation);

}  // namespace aegis::gpu

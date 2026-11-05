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

// SYNTHETIC data source: a small port of the Python SyntheticCollector (same numbers, same
// modes). Real GPU simulation lives in nvml-mock (GPU-MOCK); this exists for fast black-box
// tests and for machines with no GPU tooling at all.
std::unique_ptr<GpuProvider> MakeSyntheticProvider(SyntheticOptions options, ProviderContext context,
                                                   const SimulationState& simulation);

}  // namespace aegis::gpu

#pragma once

// The NVIDIA package's only public header. NVML, DCGM, the XID watcher and the dump builder live
// in internal/: nothing outside this package (and its tests) includes those, which keeps NVML and
// DCGM types from leaking into the rest of the agent.

#include <memory>
#include <string>

#include "absl/status/statusor.h"
#include "gpu/provider.h"

namespace aegis::gpu::nvidia {

struct NvidiaOptions {
  std::string nvml_library;     // empty: libnvidia-ml.so.1
  std::string dcgm_library;     // empty: libdcgm.so.4
  std::string dcgm_hostengine;  // empty: no active SDC tests
  std::string type_source = "autodetect";
};

// Autodetection probe: true when an NVML library loads, initializes and reports >= 1 GPU.
bool ProbeNvidia(const NvidiaOptions& options);

std::unique_ptr<GpuProvider> MakeNvidiaProvider(NvidiaOptions options, ProviderContext context);

}  // namespace aegis::gpu::nvidia

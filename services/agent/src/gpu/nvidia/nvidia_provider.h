#pragma once

// The NVIDIA package's only public header; NVML and DCGM types stay in internal/.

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

// autodetect: NVML loads, initializes and reports a GPU
bool ProbeNvidia(const NvidiaOptions& options);

std::unique_ptr<GpuProvider> MakeNvidiaProvider(NvidiaOptions options, ProviderContext context);

}  // namespace aegis::gpu::nvidia

#pragma once

#include <memory>
#include <vector>

#include "gpu/nvidia/internal/dcgm_api.h"
#include "gpu/nvidia/internal/nvml_api.h"
#include "gpu/nvidia/nvidia_provider.h"

namespace aegis::gpu::nvidia {

// Test seam: build the provider around already-loaded (or fake) API tables.
std::unique_ptr<GpuProvider> MakeNvidiaProviderWithApis(NvidiaOptions options, ProviderContext context,
                                                        std::shared_ptr<NvmlApi> nvml, std::shared_ptr<DcgmApi> dcgm);

}  // namespace aegis::gpu::nvidia

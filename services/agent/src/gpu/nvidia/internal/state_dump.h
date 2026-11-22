#pragma once

#include <vector>

#include "artifacts/xid.h"
#include "gpu/nvidia/internal/nvml_api.h"
#include "gpu/nvidia/internal/nvml_device.h"
#include "gpu/types.h"

namespace aegis {
class Pseudonymizer;
}

namespace aegis::gpu::nvidia {

// Throttle-reason bits worth naming in an incident report (NVML clocks event reasons).
std::vector<std::string> DecodeThrottleReasons(uint64_t reasons);

// GPU_STATE_DUMP for one device. No fast-moving gauges (they're in every sample), so the hash only
// changes, and the dump is only resent, when something meaningful does.
RawArtifact BuildStateDump(const NvmlApi& api, const DeviceIdentity& identity, const DeviceSample& sample,
                           const SystemInfo& system, const std::vector<XidEvent>& xid_history,
                           const Pseudonymizer& pseudonymizer);

}  // namespace aegis::gpu::nvidia

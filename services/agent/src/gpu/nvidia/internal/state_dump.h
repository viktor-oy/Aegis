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

// Throttle-reason bits worth naming in a postmortem (NVML clocks event reasons).
std::vector<std::string> DecodeThrottleReasons(uint64_t reasons);

// GPU_STATE_DUMP for one device. Deliberately leaves out fast-moving gauges (utilization,
// power, current clocks, temperature): those are in every telemetry sample already, and keeping
// them out means the dump's hash only changes when something meaningful does, so we only
// resend it then.
RawArtifact BuildStateDump(const NvmlApi& api, const DeviceIdentity& identity, const DeviceSample& sample,
                           const SystemInfo& system, const std::vector<XidEvent>& xid_history,
                           const Pseudonymizer& pseudonymizer);

}  // namespace aegis::gpu::nvidia

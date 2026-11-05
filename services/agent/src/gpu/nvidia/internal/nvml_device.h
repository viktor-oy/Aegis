#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "gpu/nvidia/internal/nvml_api.h"
#include "gpu/types.h"

namespace aegis::gpu::nvidia {

// Identity that doesn't change while the driver is loaded. Cached at Init so a GPU that falls
// off the bus can still be reported by UUID (as LOST) instead of just vanishing.
struct DeviceIdentity {
  uint32_t index = 0;
  nvmlDevice_t handle = nullptr;
  std::string uuid;
  std::string name;
  std::string pci_bus_id;
  std::string serial;
};

DeviceIdentity ReadIdentity(const NvmlApi& api, nvmlDevice_t handle, uint32_t index);

// One full sample. Any NVML_ERROR_GPU_IS_LOST marks the device LOST and stops querying it;
// NOT_SUPPORTED / FUNCTION_NOT_FOUND / missing symbols just leave the field at its default.
DeviceSample ReadDevice(const NvmlApi& api, const DeviceIdentity& identity);

std::string VirtualizationModeName(nvmlGpuVirtualizationMode_t mode);

// "NVIDIA H100 80GB HBM3 MIG 1g.10gb" -> "1g.10gb"
std::string MigProfileFromName(const std::string& mig_name);

}  // namespace aegis::gpu::nvidia

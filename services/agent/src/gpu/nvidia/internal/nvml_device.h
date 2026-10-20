#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "gpu/nvidia/internal/nvml_api.h"
#include "gpu/types.h"

namespace aegis::gpu::nvidia {

// cached at Init, so a GPU that falls off the bus is still reported (as LOST) by UUID
struct DeviceIdentity {
  uint32_t index = 0;
  nvmlDevice_t handle = nullptr;
  std::string uuid;
  std::string name;
  std::string pci_bus_id;
  std::string serial;
};

DeviceIdentity ReadIdentity(const NvmlApi& api, nvmlDevice_t handle, uint32_t index);

// GPU_IS_LOST marks the device LOST and stops querying it; unsupported calls leave the default
DeviceSample ReadDevice(const NvmlApi& api, const DeviceIdentity& identity);

std::string VirtualizationModeName(nvmlGpuVirtualizationMode_t mode);

// "NVIDIA H100 80GB HBM3 MIG 1g.10gb" -> "1g.10gb"
std::string MigProfileFromName(const std::string& mig_name);

}  // namespace aegis::gpu::nvidia

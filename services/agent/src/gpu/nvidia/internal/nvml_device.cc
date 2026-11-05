#include "gpu/nvidia/internal/nvml_device.h"

#include <array>
#include <cstring>
#include <utility>

namespace aegis::gpu::nvidia {
namespace {

// Calls an optional NVML entry point. Returns false (and leaves outputs alone) when the symbol
// is missing or the call fails; flags `lost` when the GPU has dropped off the bus.
template <typename Fn, typename... Args>
bool Call(Fn fn, bool& lost, Args&&... args) {
  if (fn == nullptr || lost) return false;
  const nvmlReturn_t r = fn(std::forward<Args>(args)...);
  if (r == NVML_ERROR_GPU_IS_LOST) lost = true;
  return r == NVML_SUCCESS;
}

template <std::size_t N>
std::string FromBuffer(const std::array<char, N>& buf) {
  return std::string(buf.data(), strnlen(buf.data(), N));
}

}  // namespace

std::string VirtualizationModeName(nvmlGpuVirtualizationMode_t mode) {
  switch (mode) {
    case NVML_GPU_VIRTUALIZATION_MODE_NONE:
      return "NONE";
    case NVML_GPU_VIRTUALIZATION_MODE_PASSTHROUGH:
      return "PASSTHROUGH";
    case NVML_GPU_VIRTUALIZATION_MODE_VGPU:
      return "VGPU";
    case NVML_GPU_VIRTUALIZATION_MODE_HOST_VGPU:
      return "HOST_VGPU";
    case NVML_GPU_VIRTUALIZATION_MODE_HOST_VSGA:
      return "HOST_VSGA";
    default:
      return "UNKNOWN";
  }
}

std::string MigProfileFromName(const std::string& mig_name) {
  const auto pos = mig_name.rfind(" MIG ");
  return pos == std::string::npos ? std::string() : mig_name.substr(pos + 5);
}

DeviceIdentity ReadIdentity(const NvmlApi& api, nvmlDevice_t handle, uint32_t index) {
  DeviceIdentity id;
  id.index = index;
  id.handle = handle;
  bool lost = false;
  std::array<char, NVML_DEVICE_UUID_V2_BUFFER_SIZE> uuid{};
  if (Call(api.uuid, lost, handle, uuid.data(), static_cast<unsigned int>(uuid.size()))) id.uuid = FromBuffer(uuid);
  std::array<char, NVML_DEVICE_NAME_V2_BUFFER_SIZE> name{};
  if (Call(api.name, lost, handle, name.data(), static_cast<unsigned int>(name.size()))) id.name = FromBuffer(name);
  nvmlPciInfo_t pci{};
  if (Call(api.pci_info, lost, handle, &pci))
    id.pci_bus_id = std::string(pci.busId, strnlen(pci.busId, sizeof(pci.busId)));
  std::array<char, NVML_DEVICE_SERIAL_BUFFER_SIZE> serial{};
  if (Call(api.serial, lost, handle, serial.data(), static_cast<unsigned int>(serial.size()))) {
    id.serial = FromBuffer(serial);
  }
  return id;
}

DeviceSample ReadDevice(const NvmlApi& api, const DeviceIdentity& id) {
  DeviceSample d;
  d.index = id.index;
  d.uuid = id.uuid;
  d.name = id.name;
  d.pci_bus_id = id.pci_bus_id;
  d.serial = id.serial;
  nvmlDevice_t h = id.handle;
  bool lost = false;

  // Re-reading the UUID is the cheapest "are you still there" we have.
  std::array<char, NVML_DEVICE_UUID_V2_BUFFER_SIZE> uuid{};
  if (api.uuid(h, uuid.data(), static_cast<unsigned int>(uuid.size())) == NVML_ERROR_GPU_IS_LOST) {
    d.health = Health::kLost;
    return d;
  }

  nvmlUtilization_t util{};
  if (Call(api.utilization, lost, h, &util)) d.utilization = util.gpu / 100.0;
  nvmlMemory_t mem{};
  if (Call(api.memory_info, lost, h, &mem)) {
    d.memory_used_bytes = mem.used;
    d.memory_total_bytes = mem.total;
  }

  nvmlTemperature_t temp{};
  temp.version = nvmlTemperature_v1;
  temp.sensorType = NVML_TEMPERATURE_GPU;
  if (Call(api.temperature_v, lost, h, &temp)) {
    d.temperature_celsius = temp.temperature;
  } else {
    unsigned int t = 0;
    if (Call(api.temperature, lost, h, NVML_TEMPERATURE_GPU, &t)) d.temperature_celsius = t;
  }

  unsigned int milliwatts = 0;
  if (Call(api.power_usage, lost, h, &milliwatts)) d.power_watts = milliwatts / 1000.0;
  unsigned long long reasons = 0;
  if (Call(api.clocks_event_reasons, lost, h, &reasons)) d.throttle_reasons = reasons;

  unsigned long long ecc = 0;
  if (Call(api.total_ecc_errors, lost, h, NVML_MEMORY_ERROR_TYPE_CORRECTED, NVML_VOLATILE_ECC, &ecc)) {
    d.ecc_corrected_volatile = ecc;
  }
  if (Call(api.total_ecc_errors, lost, h, NVML_MEMORY_ERROR_TYPE_UNCORRECTED, NVML_VOLATILE_ECC, &ecc)) {
    d.ecc_uncorrected_volatile = ecc;
  }
  unsigned int corr_rows = 0;
  unsigned int unc_rows = 0;
  unsigned int pending = 0;
  unsigned int failure = 0;
  if (Call(api.remapped_rows, lost, h, &corr_rows, &unc_rows, &pending, &failure)) {
    d.remap_pending = pending != 0;
    d.remap_failure = failure != 0;
  }

  // Count compute processes only: that is what the SDC idle gate cares about. Names are read in
  // the state dump, where they get pseudonymized.
  unsigned int count = 0;
  if (api.compute_processes != nullptr && !lost) {
    const nvmlReturn_t r = api.compute_processes(h, &count, nullptr);
    if (r == NVML_ERROR_GPU_IS_LOST) lost = true;
    if (r == NVML_SUCCESS || r == NVML_ERROR_INSUFFICIENT_SIZE) d.compute_processes = count;
  }

  unsigned int mig_current = 0;
  unsigned int mig_pending = 0;
  if (Call(api.mig_mode, lost, h, &mig_current, &mig_pending)) d.mig_enabled = mig_current == NVML_DEVICE_MIG_ENABLE;
  unsigned int max_mig = 0;
  if (d.mig_enabled && Call(api.max_mig_devices, lost, h, &max_mig)) {
    for (unsigned int i = 0; i < max_mig; ++i) {
      nvmlDevice_t mig = nullptr;
      // NOT_FOUND for unpopulated slots is normal; keep going.
      if (!Call(api.mig_device_by_index, lost, h, i, &mig) || mig == nullptr) continue;
      MigDevice m;
      m.index = i;
      std::array<char, NVML_DEVICE_UUID_V2_BUFFER_SIZE> mig_uuid{};
      if (Call(api.uuid, lost, mig, mig_uuid.data(), static_cast<unsigned int>(mig_uuid.size())))
        m.uuid = FromBuffer(mig_uuid);
      std::array<char, NVML_DEVICE_NAME_V2_BUFFER_SIZE> mig_name{};
      if (Call(api.name, lost, mig, mig_name.data(), static_cast<unsigned int>(mig_name.size()))) {
        m.profile = MigProfileFromName(FromBuffer(mig_name));
      }
      Call(api.gpu_instance_id, lost, mig, &m.gpu_instance_id);
      Call(api.compute_instance_id, lost, mig, &m.compute_instance_id);
      d.mig_devices.push_back(std::move(m));
    }
  }

  nvmlGpuVirtualizationMode_t vmode = NVML_GPU_VIRTUALIZATION_MODE_NONE;
  if (Call(api.virtualization_mode, lost, h, &vmode)) d.virtualization_mode = VirtualizationModeName(vmode);
  if (vmode == NVML_GPU_VIRTUALIZATION_MODE_HOST_VGPU && api.active_vgpus != nullptr && !lost) {
    unsigned int n = 0;
    nvmlReturn_t r = api.active_vgpus(h, &n, nullptr);
    if ((r == NVML_SUCCESS || r == NVML_ERROR_INSUFFICIENT_SIZE) && n > 0) {
      std::vector<nvmlVgpuInstance_t> ids(n);
      if (api.active_vgpus(h, &n, ids.data()) == NVML_SUCCESS) {
        ids.resize(n);
        for (const nvmlVgpuInstance_t vid : ids) {
          VgpuInstance v;
          v.instance_id = vid;
          std::array<char, NVML_DEVICE_UUID_V2_BUFFER_SIZE> vuuid{};
          if (Call(api.vgpu_uuid, lost, vid, vuuid.data(), static_cast<unsigned int>(vuuid.size())))
            v.uuid = FromBuffer(vuuid);
          nvmlVgpuTypeId_t type = 0;
          if (Call(api.vgpu_type, lost, vid, &type)) {
            std::array<char, NVML_DEVICE_NAME_V2_BUFFER_SIZE> tname{};
            auto size = static_cast<unsigned int>(tname.size());
            if (Call(api.vgpu_type_name, lost, type, tname.data(), &size)) v.type_name = FromBuffer(tname);
          }
          d.vgpu_instances.push_back(std::move(v));
        }
      }
    }
  }

  if (lost) {
    d.health = Health::kLost;
  } else {
    d.health = (d.remap_pending || d.remap_failure) ? Health::kDegraded : Health::kOk;
  }
  return d;
}

}  // namespace aegis::gpu::nvidia

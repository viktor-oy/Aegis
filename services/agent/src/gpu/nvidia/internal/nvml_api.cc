#include "gpu/nvidia/internal/nvml_api.h"

#include <dlfcn.h>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"

namespace aegis::gpu::nvidia {
namespace {

template <typename Fn>
void Resolve(void* handle, const char* symbol, Fn& out) {
  // POSIX guarantees object-pointer <-> function-pointer conversion through dlsym's void*.
  out = reinterpret_cast<Fn>(dlsym(handle, symbol));  // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

}  // namespace

NvmlApi::~NvmlApi() {
  if (handle_ != nullptr) dlclose(handle_);
}

std::string NvmlApi::Error(nvmlReturn_t r) const {
  if (error_string != nullptr) return error_string(r);
  return absl::StrCat("NVML error ", static_cast<int>(r));
}

absl::StatusOr<std::shared_ptr<NvmlApi>> NvmlApi::Load(const std::string& path) {
  const std::string lib = path.empty() ? "libnvidia-ml.so.1" : path;
  void* handle = dlopen(lib.c_str(), RTLD_NOW | RTLD_LOCAL);
  if (handle == nullptr) {
    const char* err = dlerror();  // NOLINT(concurrency-mt-unsafe): glibc keeps dlerror state per thread
    return absl::NotFoundError(absl::StrCat("cannot load ", lib, ": ", err == nullptr ? "unknown error" : err));
  }
  auto api = std::make_shared<NvmlApi>();
  api->handle_ = handle;
  api->library_ = lib;

  Resolve(handle, "nvmlInit_v2", api->init);
  Resolve(handle, "nvmlShutdown", api->shutdown);
  Resolve(handle, "nvmlErrorString", api->error_string);
  Resolve(handle, "nvmlDeviceGetCount_v2", api->device_count);
  Resolve(handle, "nvmlDeviceGetHandleByIndex_v2", api->handle_by_index);
  Resolve(handle, "nvmlDeviceGetUUID", api->uuid);
  Resolve(handle, "nvmlDeviceGetName", api->name);
  if (api->init == nullptr || api->shutdown == nullptr || api->device_count == nullptr ||
      api->handle_by_index == nullptr || api->uuid == nullptr || api->name == nullptr) {
    return absl::FailedPreconditionError(absl::StrCat(lib, " is missing core NVML entry points"));
  }

  Resolve(handle, "nvmlSystemGetDriverVersion", api->driver_version);
  Resolve(handle, "nvmlSystemGetCudaDriverVersion_v2", api->cuda_driver_version);
  Resolve(handle, "nvmlSystemGetProcessName", api->process_name);
  Resolve(handle, "nvmlDeviceGetPciInfo_v3", api->pci_info);
  Resolve(handle, "nvmlDeviceGetSerial", api->serial);
  Resolve(handle, "nvmlDeviceGetVbiosVersion", api->vbios_version);
  Resolve(handle, "nvmlDeviceGetUtilizationRates", api->utilization);
  Resolve(handle, "nvmlDeviceGetMemoryInfo", api->memory_info);
  Resolve(handle, "nvmlDeviceGetTemperatureV", api->temperature_v);
  Resolve(handle, "nvmlDeviceGetTemperature", api->temperature);
  Resolve(handle, "nvmlDeviceGetTemperatureThreshold", api->temperature_threshold);
  Resolve(handle, "nvmlDeviceGetPowerUsage", api->power_usage);
  Resolve(handle, "nvmlDeviceGetPowerManagementLimit", api->power_limit);
  Resolve(handle, "nvmlDeviceGetCurrentClocksEventReasons", api->clocks_event_reasons);
  if (api->clocks_event_reasons == nullptr) {
    // Pre-12.x name for the same call.
    Resolve(handle, "nvmlDeviceGetCurrentClocksThrottleReasons", api->clocks_event_reasons);
  }
  Resolve(handle, "nvmlDeviceGetClockInfo", api->clock_info);
  Resolve(handle, "nvmlDeviceGetMaxClockInfo", api->max_clock_info);
  Resolve(handle, "nvmlDeviceGetTotalEccErrors", api->total_ecc_errors);
  Resolve(handle, "nvmlDeviceGetRemappedRows", api->remapped_rows);
  Resolve(handle, "nvmlDeviceGetRetiredPagesPendingStatus", api->retired_pages_pending);
  Resolve(handle, "nvmlDeviceGetPcieReplayCounter", api->pcie_replay_counter);
  Resolve(handle, "nvmlDeviceGetCurrPcieLinkGeneration", api->pcie_link_gen);
  Resolve(handle, "nvmlDeviceGetCurrPcieLinkWidth", api->pcie_link_width);
  Resolve(handle, "nvmlDeviceGetComputeRunningProcesses_v3", api->compute_processes);
  Resolve(handle, "nvmlDeviceGetMigMode", api->mig_mode);
  Resolve(handle, "nvmlDeviceGetMaxMigDeviceCount", api->max_mig_devices);
  Resolve(handle, "nvmlDeviceGetMigDeviceHandleByIndex", api->mig_device_by_index);
  Resolve(handle, "nvmlDeviceGetGpuInstanceId", api->gpu_instance_id);
  Resolve(handle, "nvmlDeviceGetComputeInstanceId", api->compute_instance_id);
  Resolve(handle, "nvmlDeviceGetVirtualizationMode", api->virtualization_mode);
  Resolve(handle, "nvmlDeviceGetActiveVgpus", api->active_vgpus);
  Resolve(handle, "nvmlVgpuInstanceGetUUID", api->vgpu_uuid);
  Resolve(handle, "nvmlVgpuInstanceGetType", api->vgpu_type);
  Resolve(handle, "nvmlVgpuTypeGetName", api->vgpu_type_name);
  Resolve(handle, "nvmlEventSetCreate", api->event_set_create);
  Resolve(handle, "nvmlEventSetFree", api->event_set_free);
  Resolve(handle, "nvmlEventSetWait_v2", api->event_set_wait);
  Resolve(handle, "nvmlDeviceRegisterEvents", api->register_events);
  Resolve(handle, "nvmlDeviceGetSupportedEventTypes", api->supported_event_types);
  return api;
}

}  // namespace aegis::gpu::nvidia

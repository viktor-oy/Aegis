#pragma once

#include <memory>
#include <string>

#include "absl/status/statusor.h"

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#include <nvml.h>

namespace aegis::gpu::nvidia {

// NVML via dlsym, not linked: one binary runs on the driver's libnvidia-ml.so and on nvml-mock's,
// and exits cleanly without either. Tests fill the table with fakes.
// (member, symbol). Load() checks the core calls; the rest may be null (old driver, nvml-mock).
#define AEGIS_NVML_FUNCTIONS(X)                                    \
  X(init, nvmlInit_v2)                                             \
  X(shutdown, nvmlShutdown)                                        \
  X(error_string, nvmlErrorString)                                 \
  X(device_count, nvmlDeviceGetCount_v2)                           \
  X(handle_by_index, nvmlDeviceGetHandleByIndex_v2)                \
  X(uuid, nvmlDeviceGetUUID)                                       \
  X(name, nvmlDeviceGetName)                                       \
  X(driver_version, nvmlSystemGetDriverVersion)                    \
  X(cuda_driver_version, nvmlSystemGetCudaDriverVersion_v2)        \
  X(process_name, nvmlSystemGetProcessName)                        \
  X(pci_info, nvmlDeviceGetPciInfo_v3)                             \
  X(serial, nvmlDeviceGetSerial)                                   \
  X(vbios_version, nvmlDeviceGetVbiosVersion)                      \
  X(utilization, nvmlDeviceGetUtilizationRates)                    \
  X(memory_info, nvmlDeviceGetMemoryInfo)                          \
  X(temperature_v, nvmlDeviceGetTemperatureV)                      \
  X(temperature, nvmlDeviceGetTemperature) /* pre-13.0 drivers */  \
  X(temperature_threshold, nvmlDeviceGetTemperatureThreshold)      \
  X(power_usage, nvmlDeviceGetPowerUsage)                          \
  X(power_limit, nvmlDeviceGetPowerManagementLimit)                \
  X(clocks_event_reasons, nvmlDeviceGetCurrentClocksEventReasons)  \
  X(clock_info, nvmlDeviceGetClockInfo)                            \
  X(max_clock_info, nvmlDeviceGetMaxClockInfo)                     \
  X(total_ecc_errors, nvmlDeviceGetTotalEccErrors)                 \
  X(remapped_rows, nvmlDeviceGetRemappedRows)                      \
  X(retired_pages_pending, nvmlDeviceGetRetiredPagesPendingStatus) \
  X(pcie_replay_counter, nvmlDeviceGetPcieReplayCounter)           \
  X(pcie_link_gen, nvmlDeviceGetCurrPcieLinkGeneration)            \
  X(pcie_link_width, nvmlDeviceGetCurrPcieLinkWidth)               \
  X(compute_processes, nvmlDeviceGetComputeRunningProcesses_v3)    \
  X(mig_mode, nvmlDeviceGetMigMode)                                \
  X(max_mig_devices, nvmlDeviceGetMaxMigDeviceCount)               \
  X(mig_device_by_index, nvmlDeviceGetMigDeviceHandleByIndex)      \
  X(gpu_instance_id, nvmlDeviceGetGpuInstanceId)                   \
  X(compute_instance_id, nvmlDeviceGetComputeInstanceId)           \
  X(virtualization_mode, nvmlDeviceGetVirtualizationMode)          \
  X(active_vgpus, nvmlDeviceGetActiveVgpus)                        \
  X(vgpu_uuid, nvmlVgpuInstanceGetUUID)                            \
  X(vgpu_type, nvmlVgpuInstanceGetType)                            \
  X(vgpu_type_name, nvmlVgpuTypeGetName)                           \
  X(event_set_create, nvmlEventSetCreate)                          \
  X(event_set_free, nvmlEventSetFree)                              \
  X(event_set_wait, nvmlEventSetWait_v2)                           \
  X(register_events, nvmlDeviceRegisterEvents)                     \
  X(supported_event_types, nvmlDeviceGetSupportedEventTypes)

struct NvmlApi {
// NOLINTNEXTLINE(bugprone-macro-parentheses): member is a name, not an expression
#define AEGIS_NVML_MEMBER(member, symbol) decltype(&(symbol)) member = nullptr;
  AEGIS_NVML_FUNCTIONS(AEGIS_NVML_MEMBER)
#undef AEGIS_NVML_MEMBER

  // empty path: libnvidia-ml.so.1 from the normal search path
  static absl::StatusOr<std::shared_ptr<NvmlApi>> Load(const std::string& path);

  NvmlApi() = default;
  ~NvmlApi();
  NvmlApi(const NvmlApi&) = delete;
  NvmlApi& operator=(const NvmlApi&) = delete;

  [[nodiscard]] std::string Error(nvmlReturn_t r) const;
  [[nodiscard]] std::string library() const { return library_; }

 private:
  void* handle_ = nullptr;
  std::string library_;
};

}  // namespace aegis::gpu::nvidia

#pragma GCC diagnostic pop

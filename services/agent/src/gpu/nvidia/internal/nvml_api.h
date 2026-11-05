#pragma once

#include <memory>
#include <string>

#include "absl/status/statusor.h"

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#include <nvml.h>

namespace aegis::gpu::nvidia {

// NVML through a table of function pointers resolved with dlsym. Two reasons:
//  - no link-time dependency, so one binary runs on real hardware (libnvidia-ml.so from the
//    driver) and under nvml-mock (its own libnvidia-ml.so), and fails cleanly where neither exists;
//  - tests fill the table with fakes, no mocking framework needed.
// Required entries are always set after Load(). Everything else may be null: older drivers and
// nvml-mock don't implement every call, and a missing symbol just means "capability absent".
struct NvmlApi {
  // required
  decltype(&nvmlInit_v2) init = nullptr;
  decltype(&nvmlShutdown) shutdown = nullptr;
  decltype(&nvmlErrorString) error_string = nullptr;
  decltype(&nvmlDeviceGetCount_v2) device_count = nullptr;
  decltype(&nvmlDeviceGetHandleByIndex_v2) handle_by_index = nullptr;
  decltype(&nvmlDeviceGetUUID) uuid = nullptr;
  decltype(&nvmlDeviceGetName) name = nullptr;

  // optional: system
  decltype(&nvmlSystemGetDriverVersion) driver_version = nullptr;
  decltype(&nvmlSystemGetCudaDriverVersion_v2) cuda_driver_version = nullptr;
  decltype(&nvmlSystemGetProcessName) process_name = nullptr;

  // optional: identity
  decltype(&nvmlDeviceGetPciInfo_v3) pci_info = nullptr;
  decltype(&nvmlDeviceGetSerial) serial = nullptr;
  decltype(&nvmlDeviceGetVbiosVersion) vbios_version = nullptr;

  // optional: gauges and counters
  decltype(&nvmlDeviceGetUtilizationRates) utilization = nullptr;
  decltype(&nvmlDeviceGetMemoryInfo) memory_info = nullptr;
  decltype(&nvmlDeviceGetTemperatureV) temperature_v = nullptr;
  decltype(&nvmlDeviceGetTemperature) temperature = nullptr;  // deprecated in 13.0, still what older drivers have
  decltype(&nvmlDeviceGetTemperatureThreshold) temperature_threshold = nullptr;
  decltype(&nvmlDeviceGetPowerUsage) power_usage = nullptr;
  decltype(&nvmlDeviceGetPowerManagementLimit) power_limit = nullptr;
  decltype(&nvmlDeviceGetCurrentClocksEventReasons) clocks_event_reasons = nullptr;
  decltype(&nvmlDeviceGetClockInfo) clock_info = nullptr;
  decltype(&nvmlDeviceGetMaxClockInfo) max_clock_info = nullptr;
  decltype(&nvmlDeviceGetTotalEccErrors) total_ecc_errors = nullptr;
  decltype(&nvmlDeviceGetRemappedRows) remapped_rows = nullptr;
  decltype(&nvmlDeviceGetRetiredPagesPendingStatus) retired_pages_pending = nullptr;
  decltype(&nvmlDeviceGetPcieReplayCounter) pcie_replay_counter = nullptr;
  decltype(&nvmlDeviceGetCurrPcieLinkGeneration) pcie_link_gen = nullptr;
  decltype(&nvmlDeviceGetCurrPcieLinkWidth) pcie_link_width = nullptr;
  decltype(&nvmlDeviceGetComputeRunningProcesses_v3) compute_processes = nullptr;

  // optional: virtual GPUs
  decltype(&nvmlDeviceGetMigMode) mig_mode = nullptr;
  decltype(&nvmlDeviceGetMaxMigDeviceCount) max_mig_devices = nullptr;
  decltype(&nvmlDeviceGetMigDeviceHandleByIndex) mig_device_by_index = nullptr;
  decltype(&nvmlDeviceGetGpuInstanceId) gpu_instance_id = nullptr;
  decltype(&nvmlDeviceGetComputeInstanceId) compute_instance_id = nullptr;
  decltype(&nvmlDeviceGetVirtualizationMode) virtualization_mode = nullptr;
  decltype(&nvmlDeviceGetActiveVgpus) active_vgpus = nullptr;
  decltype(&nvmlVgpuInstanceGetUUID) vgpu_uuid = nullptr;
  decltype(&nvmlVgpuInstanceGetType) vgpu_type = nullptr;
  decltype(&nvmlVgpuTypeGetName) vgpu_type_name = nullptr;

  // optional: events
  decltype(&nvmlEventSetCreate) event_set_create = nullptr;
  decltype(&nvmlEventSetFree) event_set_free = nullptr;
  decltype(&nvmlEventSetWait_v2) event_set_wait = nullptr;
  decltype(&nvmlDeviceRegisterEvents) register_events = nullptr;
  decltype(&nvmlDeviceGetSupportedEventTypes) supported_event_types = nullptr;

  // dlopen()s `path` (empty: libnvidia-ml.so.1 via the normal search path) and resolves the table.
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

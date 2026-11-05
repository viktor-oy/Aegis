#pragma once

#include <memory>
#include <string>

#include "absl/status/statusor.h"

#include <dcgm_agent.h>
#include <dcgm_errors.h>
#include <dcgm_structs.h>

namespace aegis::gpu::nvidia {

// DCGM client library behind dlopen, same reasoning as NvmlApi: the agent image carries
// libdcgm.so.4 but talks to a remote nv-hostengine (GPU Operator), and everything works without
// it except active SDC tests.
struct DcgmApi {
  decltype(&dcgmInit) init = nullptr;
  decltype(&dcgmShutdown) shutdown = nullptr;
  decltype(&dcgmConnect_v2) connect = nullptr;
  decltype(&dcgmDisconnect) disconnect = nullptr;
  decltype(&dcgmGetAllSupportedDevices) supported_devices = nullptr;
  decltype(&dcgmGetDeviceAttributes) device_attributes = nullptr;
  decltype(&dcgmActionValidate_v2) run_diagnostic = nullptr;
  decltype(&dcgmStopDiagnostic) stop_diagnostic = nullptr;
  decltype(&errorString) error_string = nullptr;

  static absl::StatusOr<std::shared_ptr<DcgmApi>> Load(const std::string& path);

  DcgmApi() = default;
  ~DcgmApi();
  DcgmApi(const DcgmApi&) = delete;
  DcgmApi& operator=(const DcgmApi&) = delete;

  [[nodiscard]] std::string Error(dcgmReturn_t r) const;

 private:
  void* handle_ = nullptr;
};

// DCGM_FR_FAULTY_MEMORY etc. Unknown codes come back as DCGM_FR_<n>.
std::string DcgmErrorCodeName(unsigned int code);

}  // namespace aegis::gpu::nvidia

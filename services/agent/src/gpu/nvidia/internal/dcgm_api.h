#pragma once

#include <memory>
#include <string>

#include "absl/status/statusor.h"

#include <dcgm_agent.h>
#include <dcgm_errors.h>
#include <dcgm_structs.h>

namespace aegis::gpu::nvidia {

// Same dlsym approach as NvmlApi. libdcgm and a remote nv-hostengine are only needed for SDC tests.
#define AEGIS_DCGM_FUNCTIONS(X)                    \
  X(init, dcgmInit)                                \
  X(shutdown, dcgmShutdown)                        \
  X(connect, dcgmConnect_v2)                       \
  X(disconnect, dcgmDisconnect)                    \
  X(supported_devices, dcgmGetAllSupportedDevices) \
  X(device_attributes, dcgmGetDeviceAttributes)    \
  X(run_diagnostic, dcgmActionValidate_v2)         \
  X(stop_diagnostic, dcgmStopDiagnostic)           \
  X(error_string, errorString)

struct DcgmApi {
// NOLINTNEXTLINE(bugprone-macro-parentheses): member is a name, not an expression
#define AEGIS_DCGM_MEMBER(member, symbol) decltype(&(symbol)) member = nullptr;
  AEGIS_DCGM_FUNCTIONS(AEGIS_DCGM_MEMBER)
#undef AEGIS_DCGM_MEMBER

  static absl::StatusOr<std::shared_ptr<DcgmApi>> Load(const std::string& path);

  DcgmApi() = default;
  ~DcgmApi();
  DcgmApi(const DcgmApi&) = delete;
  DcgmApi& operator=(const DcgmApi&) = delete;

  [[nodiscard]] std::string Error(dcgmReturn_t r) const;

 private:
  void* handle_ = nullptr;
};

// DCGM_FR_FAULTY_MEMORY etc., DCGM_FR_<n> when unknown
std::string DcgmErrorCodeName(unsigned int code);

}  // namespace aegis::gpu::nvidia

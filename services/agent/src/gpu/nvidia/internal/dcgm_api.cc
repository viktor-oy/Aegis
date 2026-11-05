#include "gpu/nvidia/internal/dcgm_api.h"

#include <dlfcn.h>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"

namespace aegis::gpu::nvidia {
namespace {

template <typename Fn>
void Resolve(void* handle, const char* symbol, Fn& out) {
  out = reinterpret_cast<Fn>(dlsym(handle, symbol));  // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

}  // namespace

DcgmApi::~DcgmApi() {
  if (handle_ != nullptr) dlclose(handle_);
}

std::string DcgmApi::Error(dcgmReturn_t r) const {
  if (error_string != nullptr) {
    if (const char* s = error_string(r); s != nullptr) return s;
  }
  return absl::StrCat("DCGM error ", static_cast<int>(r));
}

absl::StatusOr<std::shared_ptr<DcgmApi>> DcgmApi::Load(const std::string& path) {
  const std::string lib = path.empty() ? "libdcgm.so.4" : path;
  void* handle = dlopen(lib.c_str(), RTLD_NOW | RTLD_LOCAL);
  if (handle == nullptr) {
    const char* err = dlerror();  // NOLINT(concurrency-mt-unsafe): glibc keeps dlerror state per thread
    return absl::NotFoundError(absl::StrCat("cannot load ", lib, ": ", err == nullptr ? "unknown error" : err));
  }
  auto api = std::make_shared<DcgmApi>();
  api->handle_ = handle;
  Resolve(handle, "dcgmInit", api->init);
  Resolve(handle, "dcgmShutdown", api->shutdown);
  Resolve(handle, "dcgmConnect_v2", api->connect);
  Resolve(handle, "dcgmDisconnect", api->disconnect);
  Resolve(handle, "dcgmGetAllSupportedDevices", api->supported_devices);
  Resolve(handle, "dcgmGetDeviceAttributes", api->device_attributes);
  Resolve(handle, "dcgmActionValidate_v2", api->run_diagnostic);
  Resolve(handle, "dcgmStopDiagnostic", api->stop_diagnostic);
  Resolve(handle, "errorString", api->error_string);
  if (api->init == nullptr || api->connect == nullptr || api->run_diagnostic == nullptr ||
      api->supported_devices == nullptr || api->device_attributes == nullptr) {
    return absl::FailedPreconditionError(absl::StrCat(lib, " is missing DCGM entry points (need >= 4.7)"));
  }
  return api;
}

std::string DcgmErrorCodeName(unsigned int code) {
  switch (code) {
    case DCGM_FR_VOLATILE_DBE_DETECTED:
      return "DCGM_FR_VOLATILE_DBE_DETECTED";
    case DCGM_FR_PENDING_PAGE_RETIREMENTS:
      return "DCGM_FR_PENDING_PAGE_RETIREMENTS";
    case DCGM_FR_RETIRED_PAGES_DBE_LIMIT:
      return "DCGM_FR_RETIRED_PAGES_DBE_LIMIT";
    case DCGM_FR_CLOCKS_EVENT_THERMAL:
      return "DCGM_FR_CLOCKS_EVENT_THERMAL";
    case DCGM_FR_TEMP_VIOLATION:
      return "DCGM_FR_TEMP_VIOLATION";
    case DCGM_FR_INTERNAL:
      return "DCGM_FR_INTERNAL";
    case DCGM_FR_ABORTED:
      return "DCGM_FR_ABORTED";
    case DCGM_FR_TEST_DISABLED:
      return "DCGM_FR_TEST_DISABLED";
    case DCGM_FR_CUDA_API:
      return "DCGM_FR_CUDA_API";
    case DCGM_FR_FAULTY_MEMORY:
      return "DCGM_FR_FAULTY_MEMORY";
    case DCGM_FR_CUDA_UNBOUND:
      return "DCGM_FR_CUDA_UNBOUND";
    case DCGM_FR_CUDA_DBE:
      return "DCGM_FR_CUDA_DBE";
    case DCGM_FR_MEMORY_MISMATCH:
      return "DCGM_FR_MEMORY_MISMATCH";
    case DCGM_FR_L1TAG_MISCOMPARE:
      return "DCGM_FR_L1TAG_MISCOMPARE";
    case DCGM_FR_ROW_REMAP_FAILURE:
      return "DCGM_FR_ROW_REMAP_FAILURE";
    case DCGM_FR_UNCONTAINED_ERROR:
      return "DCGM_FR_UNCONTAINED_ERROR";
    case DCGM_FR_DBE_PENDING_PAGE_RETIREMENTS:
      return "DCGM_FR_DBE_PENDING_PAGE_RETIREMENTS";
    case DCGM_FR_UNCORRECTABLE_ROW_REMAP:
      return "DCGM_FR_UNCORRECTABLE_ROW_REMAP";
    case DCGM_FR_PENDING_ROW_REMAP:
      return "DCGM_FR_PENDING_ROW_REMAP";
    case DCGM_FR_XID_ERROR:
      return "DCGM_FR_XID_ERROR";
    case DCGM_FR_DBE_VIOLATION:
      return "DCGM_FR_DBE_VIOLATION";
    case DCGM_FR_GFLOPS_THRESHOLD_VIOLATION:
      return "DCGM_FR_GFLOPS_THRESHOLD_VIOLATION";
    case DCGM_FR_NAN_VALUE:
      return "DCGM_FR_NAN_VALUE";
    case DCGM_FR_TEST_SKIPPED:
      return "DCGM_FR_TEST_SKIPPED";
    case DCGM_FR_FALLEN_OFF_BUS:
      return "DCGM_FR_FALLEN_OFF_BUS";
    case DCGM_FR_CONTAINED_ERROR:
      return "DCGM_FR_CONTAINED_ERROR";
    default:
      return absl::StrCat("DCGM_FR_", code);
  }
}

}  // namespace aegis::gpu::nvidia

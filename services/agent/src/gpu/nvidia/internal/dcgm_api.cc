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
#define AEGIS_DCGM_RESOLVE(member, symbol) Resolve(handle, #symbol, api->member);
  AEGIS_DCGM_FUNCTIONS(AEGIS_DCGM_RESOLVE)
#undef AEGIS_DCGM_RESOLVE
  if (api->init == nullptr || api->connect == nullptr || api->run_diagnostic == nullptr ||
      api->supported_devices == nullptr || api->device_attributes == nullptr) {
    return absl::FailedPreconditionError(absl::StrCat(lib, " is missing DCGM entry points (need >= 4.7)"));
  }
  return api;
}

std::string DcgmErrorCodeName(unsigned int code) {
#define AEGIS_DCGM_FR(c) \
  case (c):              \
    return #c;
  switch (code) {
    AEGIS_DCGM_FR(DCGM_FR_VOLATILE_DBE_DETECTED)
    AEGIS_DCGM_FR(DCGM_FR_PENDING_PAGE_RETIREMENTS)
    AEGIS_DCGM_FR(DCGM_FR_RETIRED_PAGES_DBE_LIMIT)
    AEGIS_DCGM_FR(DCGM_FR_CLOCKS_EVENT_THERMAL)
    AEGIS_DCGM_FR(DCGM_FR_TEMP_VIOLATION)
    AEGIS_DCGM_FR(DCGM_FR_INTERNAL)
    AEGIS_DCGM_FR(DCGM_FR_ABORTED)
    AEGIS_DCGM_FR(DCGM_FR_TEST_DISABLED)
    AEGIS_DCGM_FR(DCGM_FR_CUDA_API)
    AEGIS_DCGM_FR(DCGM_FR_FAULTY_MEMORY)
    AEGIS_DCGM_FR(DCGM_FR_CUDA_UNBOUND)
    AEGIS_DCGM_FR(DCGM_FR_CUDA_DBE)
    AEGIS_DCGM_FR(DCGM_FR_MEMORY_MISMATCH)
    AEGIS_DCGM_FR(DCGM_FR_L1TAG_MISCOMPARE)
    AEGIS_DCGM_FR(DCGM_FR_ROW_REMAP_FAILURE)
    AEGIS_DCGM_FR(DCGM_FR_UNCONTAINED_ERROR)
    AEGIS_DCGM_FR(DCGM_FR_DBE_PENDING_PAGE_RETIREMENTS)
    AEGIS_DCGM_FR(DCGM_FR_UNCORRECTABLE_ROW_REMAP)
    AEGIS_DCGM_FR(DCGM_FR_PENDING_ROW_REMAP)
    AEGIS_DCGM_FR(DCGM_FR_XID_ERROR)
    AEGIS_DCGM_FR(DCGM_FR_DBE_VIOLATION)
    AEGIS_DCGM_FR(DCGM_FR_GFLOPS_THRESHOLD_VIOLATION)
    AEGIS_DCGM_FR(DCGM_FR_NAN_VALUE)
    AEGIS_DCGM_FR(DCGM_FR_TEST_SKIPPED)
    AEGIS_DCGM_FR(DCGM_FR_FALLEN_OFF_BUS)
    AEGIS_DCGM_FR(DCGM_FR_CONTAINED_ERROR)
    default:
      return absl::StrCat("DCGM_FR_", code);
  }
#undef AEGIS_DCGM_FR
}

}  // namespace aegis::gpu::nvidia

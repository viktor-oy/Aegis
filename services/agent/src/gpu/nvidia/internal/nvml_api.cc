#include "gpu/nvidia/internal/nvml_api.h"

#include <dlfcn.h>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"

namespace aegis::gpu::nvidia {
namespace {

template <typename Fn>
void Resolve(void* handle, const char* symbol, Fn& out) {
  // POSIX allows dlsym's void* to be cast to a function pointer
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

#define AEGIS_NVML_RESOLVE(member, symbol) Resolve(handle, #symbol, api->member);
  AEGIS_NVML_FUNCTIONS(AEGIS_NVML_RESOLVE)
#undef AEGIS_NVML_RESOLVE
  if (api->init == nullptr || api->shutdown == nullptr || api->device_count == nullptr ||
      api->handle_by_index == nullptr || api->uuid == nullptr || api->name == nullptr) {
    return absl::FailedPreconditionError(absl::StrCat(lib, " is missing core NVML entry points"));
  }
  if (api->clocks_event_reasons == nullptr) {
    Resolve(handle, "nvmlDeviceGetCurrentClocksThrottleReasons", api->clocks_event_reasons);  // pre-12.x name
  }
  return api;
}

}  // namespace aegis::gpu::nvidia

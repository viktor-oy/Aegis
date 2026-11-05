#include "gpu/provider.h"

namespace aegis::gpu {

SdcRunResult NullSdcProbe::Run(const DeviceSample& gpu, const SdcConfig& config, const std::stop_token& /*stop*/) {
  SdcRunResult r;
  r.gpu_uuid = gpu.uuid;
  r.gpu_index = gpu.index;
  r.test = config.test;
  r.verdict = SdcVerdict::kSkip;
  r.message = "no SDC capability for this provider";
  r.source = "none";
  return r;
}

}  // namespace aegis::gpu

#pragma once

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <string>

#include "common/time.h"
#include "gpu/nvidia/internal/dcgm_api.h"
#include "gpu/provider.h"

namespace aegis::gpu::nvidia {

// Active SDC test through DCGM's `diagnostic` plugin: sustained GEMM with every result checked
// against the expected value. A mismatch is DCGM_FR_FAULTY_MEMORY, a NaN where a number should
// be is DCGM_FR_NAN_VALUE. We pass DCGM's verdict through untouched; deciding it's an SDC (and
// asking for reproduction before quarantine) is the control plane's job.
class DcgmSdcProbe final : public SdcProbe {
 public:
  DcgmSdcProbe(std::shared_ptr<const DcgmApi> api, std::string hostengine, const Clock& clock);
  ~DcgmSdcProbe() override;
  DcgmSdcProbe(const DcgmSdcProbe&) = delete;
  DcgmSdcProbe& operator=(const DcgmSdcProbe&) = delete;

  [[nodiscard]] bool Available() const override { return connected_.load(); }
  [[nodiscard]] std::string_view Source() const override { return "dcgm-4.7.0"; }
  SdcRunResult Run(const DeviceSample& gpu, const SdcConfig& config, const std::stop_token& stop) override;

  // Connects and maps NVML UUIDs to DCGM gpu ids. Safe to call again after a failure or after
  // the hostengine went away mid-run (it restarts with the GPU Operator's DaemonSet).
  bool Connect() override;

 private:
  std::shared_ptr<const DcgmApi> api_;
  std::string hostengine_;
  const Clock& clock_;
  std::mutex mu_;
  std::atomic<bool> connected_{false};
  bool initialized_ = false;  // dcgmInit done; guarded by mu_
  dcgmHandle_t handle_ = 0;
  std::map<std::string, unsigned int> gpu_ids_;  // uuid -> DCGM gpu id (not always the NVML index)
};

}  // namespace aegis::gpu::nvidia

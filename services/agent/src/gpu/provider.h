#pragma once

#include <memory>
#include <stop_token>
#include <string_view>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "config/config.h"
#include "gpu/types.h"

namespace aegis {
class Clock;
class Pseudonymizer;
}  // namespace aegis

namespace aegis::gpu {

// active SDC test; reports what it saw, the CP decides whether it's an incident
class SdcProbe {
 public:
  virtual ~SdcProbe() = default;
  [[nodiscard]] virtual bool Available() const = 0;
  [[nodiscard]] virtual std::string_view Source() const = 0;
  // Blocks for the length of the test. Must return promptly once `stop` is requested.
  virtual SdcRunResult Run(const DeviceSample& gpu, const SdcConfig& config, const std::stop_token& stop) = 0;
  // retried while unavailable; may block for a daemon's connect timeout (nv-hostengine)
  virtual bool Connect() { return Available(); }
};

// Used when a provider has no SDC capability (or DCGM isn't reachable).
class NullSdcProbe final : public SdcProbe {
 public:
  [[nodiscard]] bool Available() const override { return false; }
  [[nodiscard]] std::string_view Source() const override { return "none"; }
  SdcRunResult Run(const DeviceSample& gpu, const SdcConfig& config, const std::stop_token& stop) override;
};

struct ProviderContext {
  const Clock* clock = nullptr;
  const Pseudonymizer* pseudonymizer = nullptr;
};

// one per vendor package. Collect/CaptureArtifacts run on the collector thread, sdc() on the SDC one
class GpuProvider {
 public:
  virtual ~GpuProvider() = default;
  virtual absl::Status Init() = 0;
  [[nodiscard]] virtual const SystemInfo& system() const = 0;
  virtual absl::StatusOr<Sample> Collect() = 0;
  // slow-moving state for the incident report, unsanitized (the store scrubs)
  virtual std::vector<RawArtifact> CaptureArtifacts() = 0;
  virtual SdcProbe& sdc() = 0;
};

}  // namespace aegis::gpu

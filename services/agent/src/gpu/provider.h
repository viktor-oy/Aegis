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

// Active silent-data-corruption test. Implementations report what the test saw; whether that is
// an SDC incident is the control plane's call (rule silent_data_corruption).
class SdcProbe {
 public:
  virtual ~SdcProbe() = default;
  [[nodiscard]] virtual bool Available() const = 0;
  [[nodiscard]] virtual std::string_view Source() const = 0;
  // Blocks for the length of the test. Must return promptly once `stop` is requested.
  virtual SdcRunResult Run(const DeviceSample& gpu, const SdcConfig& config, const std::stop_token& stop) = 0;
  // Retried by the scheduler while Available() is false. Probes that depend on a daemon (DCGM's
  // nv-hostengine) reconnect here, and may block for the daemon's connect timeout.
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

// A GPU vendor package (nvidia/, synthetic/) behind one interface. Thread-safety: Collect and
// CaptureArtifacts are called from the collector thread only; sdc() is used from the SDC thread.
class GpuProvider {
 public:
  virtual ~GpuProvider() = default;
  virtual absl::Status Init() = 0;
  [[nodiscard]] virtual const SystemInfo& system() const = 0;
  virtual absl::StatusOr<Sample> Collect() = 0;
  // Slow-moving state worth attaching to a postmortem. Unsanitized; the artifact store owns that.
  virtual std::vector<RawArtifact> CaptureArtifacts() = 0;
  virtual SdcProbe& sdc() = 0;
};

}  // namespace aegis::gpu

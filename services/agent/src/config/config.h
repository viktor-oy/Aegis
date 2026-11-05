#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "absl/status/statusor.h"
#include "absl/time/time.h"
#include "config/env.h"
#include "identity/identity.h"

namespace aegis {

// Where GPU data comes from. GPU and GPU_MOCK run the exact same NVIDIA code path; with GPU_MOCK
// the libnvidia-ml.so we load is nvml-mock's, and faults are injected with nvml-mock-ctl.
enum class DataSource { kGpu, kGpuMock, kSynthetic };
std::string_view DataSourceName(DataSource source);

// Optional GPU type declared by the operator. When set it picks the provider and is verified
// against what the driver reports; when empty we autodetect.
struct GpuTypeHint {
  std::string vendor;          // AEGIS_GPU_VENDOR, lowercased
  std::string model;           // AEGIS_GPU_MODEL, matched case-insensitively as a substring
  std::string driver_version;  // AEGIS_GPU_DRIVER_VERSION, exact or prefix match
  [[nodiscard]] bool empty() const { return vendor.empty() && model.empty() && driver_version.empty(); }
};

struct SdcConfig {
  bool enabled = true;
  std::string test = "diagnostic";
  absl::Duration interval = absl::Hours(24);
  double jitter = 0.1;  // +/- fraction of interval, so a DaemonSet doesn't test every GPU at once
  absl::Duration test_duration = absl::Seconds(60);
  double idle_utilization = 0.05;
  absl::Duration idle_window = absl::Minutes(5);
};

struct AgentConfig {
  WorkerId worker_id;
  NodeId node_id;
  std::vector<std::string> bootstrap_urls;
  DataSource data_source = DataSource::kSynthetic;
  std::string simulation_mode = "normal";
  absl::Duration heartbeat_interval = absl::Seconds(5);
  std::string api_bind = "0.0.0.0";
  uint16_t api_port = 8080;
  GpuTypeHint gpu_type;
  std::string nvml_library_path;     // empty: let the dynamic loader find libnvidia-ml.so.1
  std::string dcgm_library_path;     // empty: libdcgm.so.4
  std::string dcgm_hostengine_addr;  // empty: SDC diagnostics disabled
  bool mock_nvml_config_present = false;
  SdcConfig sdc;
  std::string redaction_key;  // empty: a random per-boot key (pseudonyms won't survive restarts)
  bool log_json = false;
  bool debug = false;

  static absl::StatusOr<AgentConfig> FromEnv(const Env& env);
};

}  // namespace aegis

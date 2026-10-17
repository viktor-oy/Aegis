#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "absl/container/btree_map.h"
#include "absl/time/time.h"

namespace aegis::gpu {

enum class Health { kUnknown, kOk, kDegraded, kLost };

struct MigDevice {
  uint32_t index = 0;
  std::string uuid;  // MIG-...
  uint32_t gpu_instance_id = 0;
  uint32_t compute_instance_id = 0;
  std::string profile;  // e.g. 1g.10gb
};

struct VgpuInstance {
  uint32_t instance_id = 0;
  std::string uuid;
  std::string type_name;
};

// one GPU at one moment, raw: serial and process names are pseudonymized later (mapper, dump)
struct DeviceSample {
  uint32_t index = 0;
  std::string uuid;
  std::string pci_bus_id;
  std::string name;
  std::string serial;
  Health health = Health::kUnknown;

  bool mig_enabled = false;
  std::vector<MigDevice> mig_devices;
  std::string virtualization_mode;  // NONE, PASSTHROUGH, VGPU, HOST_VGPU, ...
  std::vector<VgpuInstance> vgpu_instances;

  double utilization = 0;  // 0..1
  uint64_t memory_used_bytes = 0;
  uint64_t memory_total_bytes = 0;
  double temperature_celsius = 0;
  double power_watts = 0;
  uint64_t throttle_reasons = 0;
  uint64_t ecc_corrected_volatile = 0;
  uint64_t ecc_uncorrected_volatile = 0;
  bool remap_pending = false;
  bool remap_failure = false;
  std::vector<uint32_t> xids;  // since the previous sample
  uint32_t compute_processes = 0;
};

struct SystemInfo {
  std::string vendor;
  std::string model;
  std::string driver_version;
  std::string cuda_driver_version;
  std::string type_source;  // env | autodetect | synthetic
};

// The black-box model server, as far as we can see it. Unset means "no probe", not "unhealthy".
struct ModelServerSignals {
  std::optional<bool> healthy;
  std::optional<double> latency_ms;
  std::optional<uint64_t> queue_depth;
};

struct Sample {
  std::vector<DeviceSample> devices;
  ModelServerSignals model_server;
  std::string synthetic_failure;
};

enum class SdcVerdict { kUnspecified, kPass, kFail, kSkip, kWarn, kError };
std::string_view SdcVerdictName(SdcVerdict verdict);

// Raw outcome of one SDC test run on one GPU.
struct SdcRunResult {
  std::string gpu_uuid;
  uint32_t gpu_index = 0;
  std::string test;
  uint64_t run_id = 0;
  absl::Time started_at;
  absl::Time finished_at;
  SdcVerdict verdict = SdcVerdict::kUnspecified;
  std::vector<std::string> error_codes;  // DCGM_FR_* names
  std::string message;                   // unsanitized
  std::string source;
};

// Latest run plus how many runs in a row each code failed. The CP's silent_data_corruption rule
// reads "reproduced N times" from here, so it keeps no state of its own.
struct SdcResultView {
  SdcRunResult run;
  absl::btree_map<std::string, uint32_t> consecutive_failures_by_code;
};

enum class ArtifactKind { kGpuStateDump, kXidLog, kSdcReport, kStacktrace };
std::string_view ArtifactKindName(ArtifactKind kind);

// An artifact straight from its producer, before sanitizing, summarizing and capping.
struct RawArtifact {
  ArtifactKind kind = ArtifactKind::kGpuStateDump;
  std::string gpu_uuid;
  std::string source;
  std::string content;
  // set by producers that know their format (dumps, XID logs), else the store makes one
  std::string summary;
};

std::string_view HealthName(Health health);

}  // namespace aegis::gpu

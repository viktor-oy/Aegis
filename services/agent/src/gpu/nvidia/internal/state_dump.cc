#include "gpu/nvidia/internal/state_dump.h"

#include <array>
#include <cstring>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "common/json.h"
#include "sanitize/pseudonymizer.h"

namespace aegis::gpu::nvidia {
namespace {

template <typename Fn, typename... Args>
bool Ok(Fn fn, Args&&... args) {
  return fn != nullptr && fn(std::forward<Args>(args)...) == NVML_SUCCESS;
}

}  // namespace

std::vector<std::string> DecodeThrottleReasons(uint64_t reasons) {
  static constexpr std::pair<uint64_t, const char*> kBits[] = {
      {0x0004, "SW_POWER_CAP"},        {0x0008, "HW_SLOWDOWN"},    {0x0020, "SW_THERMAL_SLOWDOWN"},
      {0x0040, "HW_THERMAL_SLOWDOWN"}, {0x0080, "HW_POWER_BRAKE"}, {0x0200, "BOARD_LIMIT"},
      {0x0400, "RELIABILITY"},
  };
  std::vector<std::string> out;
  for (const auto& [bit, name] : kBits) {
    if ((reasons & bit) != 0) out.emplace_back(name);
  }
  return out;
}

RawArtifact BuildStateDump(const NvmlApi& api, const DeviceIdentity& id, const DeviceSample& s,
                           const SystemInfo& system, const std::vector<XidEvent>& xid_history,
                           const Pseudonymizer& pseudonymizer) {
  nvmlDevice_t h = id.handle;
  std::vector<std::string> anomalies;
  Json dump = {{"index", id.index},
               {"uuid", id.uuid},
               {"name", id.name},
               {"pci_bus_id", id.pci_bus_id},
               {"serial", pseudonymizer.Pseudonymize("gpu_serial", id.serial)},
               {"health", HealthName(s.health)},
               {"driver_version", system.driver_version},
               {"cuda_driver_version", system.cuda_driver_version}};

  std::array<char, 96> vbios{};
  if (Ok(api.vbios_version, h, vbios.data(), static_cast<unsigned int>(vbios.size()))) {
    dump["vbios_version"] = std::string(vbios.data(), strnlen(vbios.data(), vbios.size()));
  }
  unsigned int v = 0;
  if (Ok(api.power_limit, h, &v)) dump["power_limit_watts"] = v / 1000.0;
  if (Ok(api.temperature_threshold, h, NVML_TEMPERATURE_THRESHOLD_SLOWDOWN, &v)) dump["slowdown_temp_c"] = v;
  if (Ok(api.temperature_threshold, h, NVML_TEMPERATURE_THRESHOLD_SHUTDOWN, &v)) dump["shutdown_temp_c"] = v;
  if (Ok(api.max_clock_info, h, NVML_CLOCK_SM, &v)) dump["max_sm_clock_mhz"] = v;
  if (Ok(api.max_clock_info, h, NVML_CLOCK_MEM, &v)) dump["max_mem_clock_mhz"] = v;
  if (Ok(api.pcie_link_gen, h, &v)) dump["pcie_link_gen"] = v;
  if (Ok(api.pcie_link_width, h, &v)) dump["pcie_link_width"] = v;
  if (Ok(api.pcie_replay_counter, h, &v)) dump["pcie_replay_counter"] = v;

  Json ecc_json = Json::object();
  unsigned long long ecc = 0;
  if (Ok(api.total_ecc_errors, h, NVML_MEMORY_ERROR_TYPE_CORRECTED, NVML_VOLATILE_ECC, &ecc))
    ecc_json["corrected_volatile"] = ecc;
  if (Ok(api.total_ecc_errors, h, NVML_MEMORY_ERROR_TYPE_UNCORRECTED, NVML_VOLATILE_ECC, &ecc))
    ecc_json["uncorrected_volatile"] = ecc;
  if (Ok(api.total_ecc_errors, h, NVML_MEMORY_ERROR_TYPE_CORRECTED, NVML_AGGREGATE_ECC, &ecc))
    ecc_json["corrected_aggregate"] = ecc;
  if (Ok(api.total_ecc_errors, h, NVML_MEMORY_ERROR_TYPE_UNCORRECTED, NVML_AGGREGATE_ECC, &ecc))
    ecc_json["uncorrected_aggregate"] = ecc;
  dump["ecc"] = std::move(ecc_json);
  if (s.ecc_uncorrected_volatile > 0) {
    anomalies.push_back(absl::StrCat(s.ecc_uncorrected_volatile, " uncorrected ECC errors since driver load"));
  }

  unsigned int corr = 0;
  unsigned int unc = 0;
  unsigned int pending = 0;
  unsigned int failure = 0;
  if (Ok(api.remapped_rows, h, &corr, &unc, &pending, &failure)) {
    dump["remapped_rows"] = {
        {"correctable", corr}, {"uncorrectable", unc}, {"pending", pending != 0}, {"failure", failure != 0}};
    if (failure != 0) anomalies.emplace_back("row remapping FAILED (the GPU needs replacing)");
    if (pending != 0) anomalies.emplace_back("row remap pending (needs a GPU reset)");
  }
  nvmlEnableState_t retired = NVML_FEATURE_DISABLED;
  if (Ok(api.retired_pages_pending, h, &retired)) {
    dump["retired_pages_pending"] = retired == NVML_FEATURE_ENABLED;
    if (retired == NVML_FEATURE_ENABLED) anomalies.emplace_back("retired pages pending");
  }

  const auto throttle = DecodeThrottleReasons(s.throttle_reasons);
  dump["throttle_reasons"] = throttle;
  for (const auto& t : throttle) {
    if (t.starts_with("HW_")) anomalies.push_back(absl::StrCat("clocks held back by ", t));
  }

  dump["mig_enabled"] = s.mig_enabled;
  Json migs = Json::array();
  for (const auto& m : s.mig_devices) {
    migs.push_back({{"index", m.index},
                    {"uuid", m.uuid},
                    {"profile", m.profile},
                    {"gpu_instance_id", m.gpu_instance_id},
                    {"compute_instance_id", m.compute_instance_id}});
  }
  dump["mig_devices"] = std::move(migs);
  dump["virtualization_mode"] = s.virtualization_mode;
  Json vgpus = Json::array();
  for (const auto& vg : s.vgpu_instances) {
    vgpus.push_back({{"instance_id", vg.instance_id}, {"uuid", vg.uuid}, {"type", vg.type_name}});
  }
  dump["vgpu_instances"] = std::move(vgpus);

  // process names give away the customer's model, so only pseudonyms leave the node
  Json procs_json = Json::array();
  if (api.compute_processes != nullptr) {
    unsigned int n = 0;
    const nvmlReturn_t r = api.compute_processes(h, &n, nullptr);
    if ((r == NVML_SUCCESS || r == NVML_ERROR_INSUFFICIENT_SIZE) && n > 0) {
      std::vector<nvmlProcessInfo_t> procs(n);
      if (api.compute_processes(h, &n, procs.data()) == NVML_SUCCESS) {
        procs.resize(n);
        for (const auto& p : procs) {
          std::array<char, 256> pname{};
          std::string name;
          if (Ok(api.process_name, p.pid, pname.data(), static_cast<unsigned int>(pname.size()))) {
            name = std::string(pname.data(), strnlen(pname.data(), pname.size()));
          }
          procs_json.push_back({{"pid", p.pid}, {"name", pseudonymizer.Pseudonymize("process", name)}});
        }
      }
    }
  }
  dump["compute_processes"] = std::move(procs_json);

  std::vector<XidEvent> mine;
  for (const auto& e : xid_history) {
    if (e.gpu_uuid == id.uuid) mine.push_back(e);
  }
  Json xids = Json::array();
  for (const auto& e : mine) xids.push_back({{"xid", e.code}, {"meaning", XidDescription(e.code)}});
  dump["recent_xids"] = std::move(xids);
  if (!mine.empty()) anomalies.push_back(SummarizeXids(mine));
  if (s.health == Health::kLost) anomalies.emplace_back("GPU is lost (fell off the bus or became inaccessible)");

  RawArtifact a;
  a.kind = ArtifactKind::kGpuStateDump;
  a.gpu_uuid = id.uuid;
  a.source = "nvml";
  a.content = Dump(dump, /*pretty=*/true);
  a.summary = absl::StrCat("GPU ", id.index, " ", id.uuid, " (", id.name,
                           "): ", anomalies.empty() ? "no anomalies" : absl::StrJoin(anomalies, "; "));
  return a;
}

}  // namespace aegis::gpu::nvidia

#include "gpu/registry.h"

#include <array>
#include <functional>

#include "absl/status/status.h"
#include "absl/strings/ascii.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "gpu/nvidia/nvidia_provider.h"
#include "gpu/synthetic/synthetic_provider.h"
#include "log/log.h"

namespace aegis::gpu {
namespace {

struct VendorEntry {
  std::string_view name;
  std::function<bool(const AgentConfig&)> probe;
  std::function<std::unique_ptr<GpuProvider>(const AgentConfig&, ProviderContext, std::string type_source)> make;
};

nvidia::NvidiaOptions NvidiaOptionsFrom(const AgentConfig& c, std::string type_source) {
  return {c.nvml_library_path, c.dcgm_library_path, c.dcgm_hostengine_addr, std::move(type_source)};
}

const std::array<VendorEntry, 1>& Vendors() {
  // New vendors (AMD via amdsmi, ...) slot in here.
  static const std::array<VendorEntry, 1> kVendors = {VendorEntry{
      "nvidia",
      [](const AgentConfig& c) { return nvidia::ProbeNvidia(NvidiaOptionsFrom(c, "autodetect")); },
      [](const AgentConfig& c, ProviderContext ctx, std::string type_source) {
        return nvidia::MakeNvidiaProvider(NvidiaOptionsFrom(c, std::move(type_source)), ctx);
      },
  }};
  return kVendors;
}

constexpr std::array<std::string_view, 2> kKnownButUnsupported = {"amd", "intel"};

}  // namespace

absl::Status VerifyTypeHint(const GpuTypeHint& hint, const SystemInfo& system) {
  if (!hint.model.empty() &&
      !absl::StrContains(absl::AsciiStrToLower(system.model), absl::AsciiStrToLower(hint.model))) {
    return absl::FailedPreconditionError(
        absl::StrCat("AEGIS_GPU_MODEL='", hint.model, "' but the driver reports '", system.model, "'"));
  }
  if (!hint.driver_version.empty() && !absl::StartsWith(system.driver_version, hint.driver_version)) {
    return absl::FailedPreconditionError(absl::StrCat("AEGIS_GPU_DRIVER_VERSION='", hint.driver_version,
                                                      "' but the driver reports '", system.driver_version, "'"));
  }
  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<GpuProvider>> SelectProvider(const AgentConfig& config, ProviderContext context,
                                                            const SimulationState& simulation) {
  if (config.data_source == DataSource::kSynthetic) {
    auto p = MakeSyntheticProvider({config.worker_id.str(), config.gpu_type.model, 17}, context, simulation);
    if (auto st = p->Init(); !st.ok()) return st;
    return p;
  }

  const VendorEntry* chosen = nullptr;
  std::string type_source = "autodetect";
  if (!config.gpu_type.vendor.empty()) {
    for (const auto& v : Vendors()) {
      if (v.name == config.gpu_type.vendor) chosen = &v;
    }
    if (chosen == nullptr) {
      for (const auto u : kKnownButUnsupported) {
        if (u == config.gpu_type.vendor) {
          return absl::UnimplementedError(
              absl::StrCat("AEGIS_GPU_VENDOR='", config.gpu_type.vendor, "' is not supported yet (supported: nvidia)"));
        }
      }
      return absl::InvalidArgumentError(absl::StrCat("AEGIS_GPU_VENDOR='", config.gpu_type.vendor, "' is unknown"));
    }
    type_source = "env";
  } else {
    for (const auto& v : Vendors()) {
      if (v.probe(config)) {
        chosen = &v;
        break;
      }
    }
    if (chosen == nullptr) {
      return absl::NotFoundError(
          "no supported GPU detected (tried: nvidia/NVML). Set AEGIS_GPU_VENDOR, check that the driver "
          "libraries are mounted, or use AEGIS_TELEMETRY_DATA_SOURCE=SYNTHETIC on machines without GPUs");
    }
  }
  if (!config.gpu_type.model.empty() || !config.gpu_type.driver_version.empty()) type_source = "env";

  auto provider = chosen->make(config, context, type_source);
  if (auto st = provider->Init(); !st.ok()) return st;
  if (auto st = VerifyTypeHint(config.gpu_type, provider->system()); !st.ok()) return st;
  log::Info("GPU", "PROVIDER_SELECTED", "GPU provider selected",
            {{"vendor", std::string(chosen->name)},
             {"type_source", type_source},
             {"data_source", std::string(DataSourceName(config.data_source))}});
  return provider;
}

}  // namespace aegis::gpu

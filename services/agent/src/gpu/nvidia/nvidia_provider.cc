#include "gpu/nvidia/nvidia_provider.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "gpu/nvidia/internal/dcgm_sdc_probe.h"
#include "gpu/nvidia/internal/nvml_device.h"
#include "gpu/nvidia/internal/provider_impl.h"
#include "gpu/nvidia/internal/state_dump.h"
#include "gpu/nvidia/internal/xid_watcher.h"
#include "log/log.h"

namespace aegis::gpu::nvidia {
namespace {

std::string CudaVersionString(int v) {
  // NVML encodes 12.4 as 12040.
  return absl::StrCat(v / 1000, ".", (v % 1000) / 10);
}

class NvidiaProvider final : public GpuProvider {
 public:
  NvidiaProvider(NvidiaOptions options, ProviderContext context, std::shared_ptr<NvmlApi> nvml,
                 std::shared_ptr<DcgmApi> dcgm)
      : options_(std::move(options)), context_(context), nvml_(std::move(nvml)), dcgm_(std::move(dcgm)) {}

  NvidiaProvider(const NvidiaProvider&) = delete;
  NvidiaProvider& operator=(const NvidiaProvider&) = delete;

  ~NvidiaProvider() override {
    // Order matters: the XID thread and DCGM must be gone before NVML is shut down.
    xids_.reset();
    sdc_.reset();
    if (initialized_) nvml_->shutdown();
  }

  absl::Status Init() override {
    if (nvml_ == nullptr) {
      auto loaded = NvmlApi::Load(options_.nvml_library);
      if (!loaded.ok()) return loaded.status();
      nvml_ = *std::move(loaded);
    }
    if (nvmlReturn_t r = nvml_->init(); r != NVML_SUCCESS) {
      return absl::UnavailableError(absl::StrCat("nvmlInit failed: ", nvml_->Error(r)));
    }
    initialized_ = true;

    unsigned int count = 0;
    if (nvmlReturn_t r = nvml_->device_count(&count); r != NVML_SUCCESS) {
      return absl::UnavailableError(absl::StrCat("nvmlDeviceGetCount failed: ", nvml_->Error(r)));
    }
    if (count == 0) return absl::NotFoundError("NVML reports no GPUs");
    for (unsigned int i = 0; i < count; ++i) {
      nvmlDevice_t h = nullptr;
      if (nvmlReturn_t r = nvml_->handle_by_index(i, &h); r != NVML_SUCCESS) {
        return absl::UnavailableError(absl::StrCat("cannot open GPU ", i, ": ", nvml_->Error(r)));
      }
      devices_.push_back(ReadIdentity(*nvml_, h, i));
    }

    system_.vendor = "nvidia";
    system_.model = devices_.front().name;
    system_.type_source = options_.type_source;
    std::array<char, NVML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE> drv{};
    if (nvml_->driver_version != nullptr &&
        nvml_->driver_version(drv.data(), static_cast<unsigned int>(drv.size())) == NVML_SUCCESS) {
      system_.driver_version = std::string(drv.data(), strnlen(drv.data(), drv.size()));
    }
    int cuda = 0;
    if (nvml_->cuda_driver_version != nullptr && nvml_->cuda_driver_version(&cuda) == NVML_SUCCESS) {
      system_.cuda_driver_version = CudaVersionString(cuda);
    }

    xids_ = std::make_unique<XidWatcher>(nvml_, devices_, *context_.clock);
    if (!xids_->Start()) {
      log::Warn("NVML", "NO_XID_EVENTS", "XID critical-error events are not supported here; no XID signal");
    }

    sdc_ = std::make_unique<NullSdcProbe>();
    if (!options_.dcgm_hostengine.empty()) {
      if (dcgm_ == nullptr) {
        auto loaded = DcgmApi::Load(options_.dcgm_library);
        if (loaded.ok())
          dcgm_ = *std::move(loaded);
        else
          log::Warn("DCGM", "LOAD_FAILED", "DCGM client library unavailable; SDC tests disabled",
                    {{"error", std::string(loaded.status().message())}});
      }
      if (dcgm_ != nullptr) {
        auto probe = std::make_unique<DcgmSdcProbe>(dcgm_, options_.dcgm_hostengine, *context_.clock);
        probe->Connect();  // not fatal: Available() stays false until it works
        sdc_ = std::move(probe);
      }
    }
    log::Info("NVML", "INITIALIZED", "NVIDIA provider ready",
              {{"gpus", absl::StrCat(devices_.size())},
               {"model", system_.model},
               {"driver", system_.driver_version},
               {"library", nvml_->library()}});
    return absl::OkStatus();
  }

  [[nodiscard]] const SystemInfo& system() const override { return system_; }

  absl::StatusOr<Sample> Collect() override {
    Sample s;
    for (const DeviceIdentity& id : devices_) s.devices.push_back(ReadDevice(*nvml_, id));
    if (xids_) {
      // A GPU that just fell off the bus says why (XID 79, 48, ...) a moment after NVML calls start
      // failing; under nvml-mock it's our own reads above that trip it. Give the event thread a
      // short grace so that XID rides on the sample that first says LOST, which is the one the CP
      // builds the gpu_lost incident (and its evidence) from. Once per loss, never per sample.
      const auto deadline = std::chrono::steady_clock::now() + kLostXidGrace;
      for (const DeviceSample& d : s.devices) {
        if (d.health == Health::kLost && !WasLost(d.uuid)) xids_->AwaitXid(d.uuid, deadline);
      }
      auto new_xids = xids_->DrainNew();
      for (DeviceSample& d : s.devices) {
        if (auto it = new_xids.find(d.uuid); it != new_xids.end()) d.xids = std::move(it->second);
      }
    }
    last_ = s.devices;
    return s;
  }

  std::vector<RawArtifact> CaptureArtifacts() override {
    std::vector<RawArtifact> out;
    const auto history = xids_ ? xids_->History() : std::vector<XidEvent>{};
    for (std::size_t i = 0; i < devices_.size() && i < last_.size(); ++i) {
      out.push_back(BuildStateDump(*nvml_, devices_[i], last_[i], system_, history, *context_.pseudonymizer));
    }
    if (!history.empty()) {
      out.push_back(
          RawArtifact{ArtifactKind::kXidLog, "", "nvml-events", RenderXidLog(history), SummarizeXids(history)});
    }
    return out;
  }

  SdcProbe& sdc() override { return *sdc_; }

 private:
  static constexpr std::chrono::seconds kLostXidGrace{1};

  [[nodiscard]] bool WasLost(const std::string& uuid) const {
    return std::ranges::any_of(last_,
                               [&](const DeviceSample& d) { return d.uuid == uuid && d.health == Health::kLost; });
  }

  NvidiaOptions options_;
  ProviderContext context_;
  std::shared_ptr<NvmlApi> nvml_;
  std::shared_ptr<DcgmApi> dcgm_;
  bool initialized_ = false;
  std::vector<DeviceIdentity> devices_;
  std::vector<DeviceSample> last_;
  SystemInfo system_;
  std::unique_ptr<XidWatcher> xids_;
  std::unique_ptr<SdcProbe> sdc_;
};

}  // namespace

bool ProbeNvidia(const NvidiaOptions& options) {
  auto api = NvmlApi::Load(options.nvml_library);
  if (!api.ok()) return false;
  if ((*api)->init() != NVML_SUCCESS) return false;
  unsigned int count = 0;
  const bool ok = (*api)->device_count(&count) == NVML_SUCCESS && count > 0;
  (*api)->shutdown();
  return ok;
}

std::unique_ptr<GpuProvider> MakeNvidiaProvider(NvidiaOptions options, ProviderContext context) {
  return MakeNvidiaProviderWithApis(std::move(options), context, nullptr, nullptr);
}

std::unique_ptr<GpuProvider> MakeNvidiaProviderWithApis(NvidiaOptions options, ProviderContext context,
                                                        std::shared_ptr<NvmlApi> nvml, std::shared_ptr<DcgmApi> dcgm) {
  return std::make_unique<NvidiaProvider>(std::move(options), context, std::move(nvml), std::move(dcgm));
}

}  // namespace aegis::gpu::nvidia

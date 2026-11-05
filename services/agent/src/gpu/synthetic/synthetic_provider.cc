#include "gpu/synthetic/synthetic_provider.h"

#include <random>
#include <thread>

#include "absl/status/status.h"
#include "absl/strings/ascii.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "common/json.h"
#include "common/time.h"
#include "sanitize/pseudonymizer.h"
#include "sim/simulation.h"

namespace aegis::gpu {
namespace {

constexpr uint64_t kGiB = 1024ULL * 1024 * 1024;

struct Profile {
  std::string_view key;
  std::string_view name;
  uint64_t memory_bytes;
};
constexpr Profile kProfiles[] = {
    {"", "Synthetic GPU", 24 * kGiB},
    {"h100", "NVIDIA H100 80GB HBM3", 80 * kGiB},
    {"a100", "NVIDIA A100-SXM4-40GB", 40 * kGiB},
    {"l4", "NVIDIA L4", 24 * kGiB},
};

// A realistic-looking crash with planted secrets, so the sanitize -> summarize -> prompt ->
// appendix path is exercised end to end without a real model server falling over.
constexpr std::string_view kCrashFixture = R"(Traceback (most recent call last):
  File "/home/alice/serving/server.py", line 212, in handle_request
    out = self.model.generate(batch, max_new_tokens=256)
  File "/opt/venv/lib/python3.11/site-packages/torch/nn/modules/module.py", line 1518, in _call_impl
    return forward_call(*args, **kwargs)
  File "/opt/venv/lib/python3.11/site-packages/torch/nn/modules/module.py", line 1518, in _call_impl
    return forward_call(*args, **kwargs)
  File "/opt/venv/lib/python3.11/site-packages/torch/nn/modules/module.py", line 1518, in _call_impl
    return forward_call(*args, **kwargs)
  File "/opt/venv/lib/python3.11/site-packages/vllm/model_executor/layers/attention.py", line 87, in forward
    attn = torch.ops.vllm.paged_attention_v2(query, key_cache, value_cache)
RuntimeError: CUDA error: an illegal memory access was encountered
CUDA kernel errors might be asynchronously reported at some other API call.
request from alice@example.com via 10.0.3.7, HF_TOKEN=hf_abcdefghijklmnopqrstuvwx
)";

std::string SyntheticUuid(std::string_view worker_id) {
  const std::string h = Sha256Hex(worker_id);
  return absl::StrCat("GPU-", h.substr(0, 8), "-", h.substr(8, 4), "-", h.substr(12, 4), "-", h.substr(16, 4), "-",
                      h.substr(20, 12));
}

class SyntheticSdcProbe final : public SdcProbe {
 public:
  explicit SyntheticSdcProbe(const SimulationState& sim, const Clock& clock) : sim_(sim), clock_(clock) {}
  [[nodiscard]] bool Available() const override { return true; }
  [[nodiscard]] std::string_view Source() const override { return "synthetic"; }

  SdcRunResult Run(const DeviceSample& gpu, const SdcConfig& config, const std::stop_token& stop) override {
    SdcRunResult r;
    r.gpu_uuid = gpu.uuid;
    r.gpu_index = gpu.index;
    r.test = config.test;
    r.source = "synthetic";
    r.started_at = clock_.Now();
    // Pretend to work for a moment, but never for the real test duration.
    for (int i = 0; i < 4 && !stop.stop_requested(); ++i) std::this_thread::sleep_for(std::chrono::milliseconds(50));
    r.finished_at = clock_.Now();
    if (sim_.mode() == "sdc") {
      r.verdict = SdcVerdict::kFail;
      r.error_codes = {"DCGM_FR_FAULTY_MEMORY"};
      r.message = absl::StrCat("synthetic: GEMM result mismatch on GPU ", gpu.index,
                               " (expected 0x3f800000, got 0x3f800001 at row 1871, col 402)");
    } else {
      r.verdict = SdcVerdict::kPass;
    }
    return r;
  }

 private:
  const SimulationState& sim_;
  const Clock& clock_;
};

class SyntheticProvider final : public GpuProvider {
 public:
  SyntheticProvider(SyntheticOptions options, ProviderContext context, const SimulationState& simulation)
      : options_(std::move(options)),
        context_(context),
        sim_(simulation),
        rng_(options_.seed),
        sdc_(simulation, *context.clock) {}

  absl::Status Init() override {
    const std::string hint = absl::AsciiStrToLower(options_.model_hint);
    for (const Profile& p : kProfiles) {
      if (!hint.empty() && (p.key.empty() || !absl::StrContains(hint, p.key))) continue;
      profile_ = &p;
      break;
    }
    if (profile_ == nullptr) {
      return absl::InvalidArgumentError(
          absl::StrCat("AEGIS_GPU_MODEL='", options_.model_hint, "' has no synthetic profile (known: h100, a100, l4)"));
    }
    system_ = SystemInfo{"synthetic", std::string(profile_->name), "synthetic", "", "synthetic"};
    uuid_ = SyntheticUuid(options_.worker_id);
    return absl::OkStatus();
  }

  [[nodiscard]] const SystemInfo& system() const override { return system_; }

  absl::StatusOr<Sample> Collect() override {
    const std::string mode = sim_.mode();
    std::uniform_real_distribution<double> unit(0.0, 1.0);
    DeviceSample d;
    d.index = 0;
    d.uuid = uuid_;
    d.pci_bus_id = "00000000:00:00.0";
    d.name = std::string(profile_->name);
    d.serial = absl::StrCat("SYN", uuid_.substr(4, 8));
    d.health = Health::kOk;
    d.virtualization_mode = "NONE";
    d.memory_total_bytes = profile_->memory_bytes;
    d.memory_used_bytes = d.memory_total_bytes / 2;
    d.temperature_celsius = 62 + (unit(rng_) * 4);
    d.utilization = 0.74;
    d.power_watts = 230.0;
    d.compute_processes = 1;  // a model server is "running"

    Sample s;
    s.model_server.healthy = true;
    s.model_server.latency_ms = 95 + (unit(rng_) * 25);
    s.model_server.queue_depth = 2;
    s.synthetic_failure = "normal";

    if (mode == "overheat") {
      d.temperature_celsius = 91 + (unit(rng_) * 3);
      d.throttle_reasons = 0x40;  // HW thermal slowdown
    } else if (mode == "vram_pressure") {
      d.memory_used_bytes = static_cast<uint64_t>(static_cast<double>(d.memory_total_bytes) * 0.96);
      s.model_server.queue_depth = 18;
    } else if (mode == "latency_spike") {
      s.model_server.latency_ms = 3100 + (unit(rng_) * 200);
      s.model_server.queue_depth = 32;
    } else if (mode == "ecc_burst") {
      ecc_uncorrected_ += 12;
    } else if (mode == "model_crash") {
      s.model_server.healthy = false;
      s.synthetic_failure = "model_crash";
    } else if (mode == "restart") {
      s.synthetic_failure = "restart";
    } else if (mode == "sdc") {
      // Look idle so the SDC scheduler's idle gate lets the (synthetic) test run.
      d.utilization = 0.0;
      d.compute_processes = 0;
    }
    d.ecc_uncorrected_volatile = ecc_uncorrected_;
    last_ = d;
    s.devices.push_back(std::move(d));
    return s;
  }

  std::vector<RawArtifact> CaptureArtifacts() override {
    std::vector<RawArtifact> out;
    if (!last_) return out;
    JsonWriter w(/*pretty=*/true);
    w.BeginObject()
        .Field("source", "synthetic")
        .Key("gpus")
        .BeginArray()
        .BeginObject()
        .Field("index", last_->index)
        .Field("uuid", last_->uuid)
        .Field("name", last_->name)
        .Field("serial", context_.pseudonymizer->Pseudonymize("gpu_serial", last_->serial))
        .Field("memory_total_bytes", last_->memory_total_bytes)
        .Field("ecc_uncorrected_volatile", last_->ecc_uncorrected_volatile)
        .Field("throttle_reasons", last_->throttle_reasons)
        .EndObject()
        .EndArray()
        .EndObject();
    RawArtifact dump{ArtifactKind::kGpuStateDump, last_->uuid, "synthetic", std::move(w).Take(), {}};
    dump.summary = last_->ecc_uncorrected_volatile > 0
                       ? absl::StrCat("GPU 0 ", last_->uuid, ": ", last_->ecc_uncorrected_volatile,
                                      " uncorrected ECC errors since driver load")
                       : absl::StrCat("GPU 0 ", last_->uuid, ": no anomalies");
    out.push_back(std::move(dump));
    if (sim_.mode() == "model_crash") {
      out.push_back(RawArtifact{
          ArtifactKind::kStacktrace, last_->uuid, "synthetic/model-server", std::string(kCrashFixture), {}});
    }
    return out;
  }

  SdcProbe& sdc() override { return sdc_; }

 private:
  SyntheticOptions options_;
  ProviderContext context_;
  const SimulationState& sim_;
  std::mt19937_64 rng_;
  SyntheticSdcProbe sdc_;
  const Profile* profile_ = nullptr;
  SystemInfo system_;
  std::string uuid_;
  uint64_t ecc_uncorrected_ = 0;
  std::optional<DeviceSample> last_;
};

}  // namespace

std::unique_ptr<GpuProvider> MakeSyntheticProvider(SyntheticOptions options, ProviderContext context,
                                                   const SimulationState& simulation) {
  return std::make_unique<SyntheticProvider>(std::move(options), context, simulation);
}

}  // namespace aegis::gpu

#include "config/config.h"

#include <charconv>
#include <cmath>
#include <limits>

#include "absl/status/status.h"
#include "absl/strings/ascii.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"
#include "absl/strings/strip.h"
#include "log/log.h"
#include "sim/simulation.h"

namespace aegis {
namespace {

std::string Trimmed(std::optional<std::string> v) {
  if (!v) return {};
  return std::string(absl::StripAsciiWhitespace(*v));
}

absl::StatusOr<double> ParseDouble(const Env& env, std::string_view name, double fallback, double min, double max) {
  const std::string raw = Trimmed(env.Get(name));
  if (raw.empty()) return fallback;
  double value = 0;
  if (!absl::SimpleAtod(raw, &value) || !std::isfinite(value) || value < min || value > max) {
    return absl::InvalidArgumentError(absl::StrCat(name, "='", raw, "' must be a number in [", min, ", ", max, "]"));
  }
  return value;
}

absl::StatusOr<absl::Duration> ParseSeconds(const Env& env, std::string_view name, absl::Duration fallback,
                                            double min_seconds) {
  auto v = ParseDouble(env, name, absl::ToDoubleSeconds(fallback), min_seconds, 365.0 * 24 * 3600);
  if (!v.ok()) return v.status();
  return absl::Seconds(*v);
}

absl::StatusOr<bool> ParseBool(const Env& env, std::string_view name, bool fallback) {
  const std::string raw = absl::AsciiStrToLower(Trimmed(env.Get(name)));
  if (raw.empty()) return fallback;
  if (raw == "true" || raw == "1" || raw == "yes") return true;
  if (raw == "false" || raw == "0" || raw == "no") return false;
  return absl::InvalidArgumentError(absl::StrCat(name, "='", raw, "' must be true or false"));
}

absl::StatusOr<DataSource> ParseDataSource(std::string raw) {
  raw = absl::AsciiStrToUpper(raw);
  if (raw.empty() || raw == "SYNTHETIC") return DataSource::kSynthetic;
  if (raw == "GPU") return DataSource::kGpu;
  if (raw == "GPU-MOCK" || raw == "GPU_MOCK") return DataSource::kGpuMock;
  if (raw == "MOCK") {
    // the old name; still accepted so existing values files keep working
    log::Warn("CONFIG", "DEPRECATED_VALUE", "AEGIS_TELEMETRY_DATA_SOURCE=MOCK is deprecated, use SYNTHETIC");
    return DataSource::kSynthetic;
  }
  return absl::InvalidArgumentError(
      absl::StrCat("AEGIS_TELEMETRY_DATA_SOURCE='", raw, "' must be one of GPU, GPU-MOCK, SYNTHETIC"));
}

}  // namespace

std::string_view DataSourceName(DataSource source) {
  switch (source) {
    case DataSource::kGpu:
      return "GPU";
    case DataSource::kGpuMock:
      return "GPU-MOCK";
    case DataSource::kSynthetic:
      return "SYNTHETIC";
  }
  return "SYNTHETIC";
}

log::Options LogOptionsFromEnv(const Env& env) {
  // the raw worker ID: still worth printing when it fails validation
  return {.json = absl::AsciiStrToLower(Trimmed(env.Get("LOG_FORMAT"))) == "json",
          .debug = absl::AsciiStrToLower(Trimmed(env.Get("AEGIS_DEBUG"))) == "true",
          .instance_id = Trimmed(env.Get("AEGIS_WORKER_ID"))};
}

absl::StatusOr<AgentConfig> AgentConfig::FromEnv(const Env& env) {
  AgentConfig c;

  // no default identity: two agents sharing one would make a confusing incident later
  auto worker = ParseWorkerId(Trimmed(env.Get("AEGIS_WORKER_ID")));
  if (!worker.ok()) return worker.status();
  c.worker_id = *std::move(worker);
  auto node = ParseNodeId(Trimmed(env.Get("AEGIS_NODE_ID")));
  if (!node.ok()) return node.status();
  c.node_id = *std::move(node);

  std::string urls = Trimmed(env.Get("AEGIS_CP_BOOTSTRAP_URLS"));
  if (urls.empty()) urls = "aegis-control-plane:50051";
  for (absl::string_view u : absl::StrSplit(urls, ',', absl::SkipWhitespace())) {
    c.bootstrap_urls.emplace_back(absl::StripAsciiWhitespace(u));
  }
  if (c.bootstrap_urls.empty()) {
    return absl::InvalidArgumentError("AEGIS_CP_BOOTSTRAP_URLS has no usable entries");
  }

  auto source = ParseDataSource(Trimmed(env.Get("AEGIS_TELEMETRY_DATA_SOURCE")));
  if (!source.ok()) return source.status();
  c.data_source = *source;

  c.simulation_mode = absl::AsciiStrToLower(Trimmed(env.Get("AEGIS_SIMULATION_MODE")));
  if (c.simulation_mode.empty()) c.simulation_mode = "normal";
  if (!SimulationState::IsKnownMode(c.simulation_mode)) {
    return absl::InvalidArgumentError(absl::StrCat("AEGIS_SIMULATION_MODE='", c.simulation_mode,
                                                   "' is not one of: ", SimulationState::KnownModesList()));
  }
  if (c.data_source != DataSource::kSynthetic && !SimulationState::IsAgentProcessMode(c.simulation_mode)) {
    return absl::InvalidArgumentError(absl::StrCat(
        "AEGIS_SIMULATION_MODE='", c.simulation_mode, "' needs AEGIS_TELEMETRY_DATA_SOURCE=SYNTHETIC; with ",
        DataSourceName(c.data_source), " inject GPU faults through the GPU tooling (nvml-mock-ctl)"));
  }

  auto hb = ParseSeconds(env, "AEGIS_HEARTBEAT_INTERVAL_SECONDS", absl::Seconds(5), 0.01);
  if (!hb.ok()) return hb.status();
  c.heartbeat_interval = *hb;

  if (const std::string bind = Trimmed(env.Get("AEGIS_AGENT_API_BIND")); !bind.empty()) c.api_bind = bind;
  if (const std::string port = Trimmed(env.Get("AEGIS_AGENT_API_PORT")); !port.empty()) {
    uint32_t p = 0;
    if (!absl::SimpleAtoi(port, &p) || p == 0 || p > std::numeric_limits<uint16_t>::max()) {
      return absl::InvalidArgumentError(absl::StrCat("AEGIS_AGENT_API_PORT='", port, "' is not a valid port"));
    }
    c.api_port = static_cast<uint16_t>(p);
  }

  c.gpu_type.vendor = absl::AsciiStrToLower(Trimmed(env.Get("AEGIS_GPU_VENDOR")));
  c.gpu_type.model = Trimmed(env.Get("AEGIS_GPU_MODEL"));
  c.gpu_type.driver_version = Trimmed(env.Get("AEGIS_GPU_DRIVER_VERSION"));
  c.nvml_library_path = Trimmed(env.Get("AEGIS_NVML_LIBRARY_PATH"));
  c.dcgm_library_path = Trimmed(env.Get("AEGIS_DCGM_LIBRARY_PATH"));
  c.dcgm_hostengine_addr = Trimmed(env.Get("AEGIS_DCGM_HOSTENGINE_ADDR"));
  // nvml-mock's CDI spec sets MOCK_NVML_CONFIG in every container; it keeps mock data from passing as real
  c.mock_nvml_config_present = !Trimmed(env.Get("MOCK_NVML_CONFIG")).empty();
  if (c.data_source == DataSource::kGpu && c.mock_nvml_config_present) {
    return absl::FailedPreconditionError(
        "MOCK_NVML_CONFIG is set, so libnvidia-ml.so is nvml-mock; refusing to report it as real GPU "
        "data. Use AEGIS_TELEMETRY_DATA_SOURCE=GPU-MOCK.");
  }
  if (c.data_source == DataSource::kGpuMock && !c.mock_nvml_config_present) {
    return absl::FailedPreconditionError(
        "AEGIS_TELEMETRY_DATA_SOURCE=GPU-MOCK but MOCK_NVML_CONFIG is not set; is nvml-mock injected?");
  }

  auto sdc_enabled = ParseBool(env, "AEGIS_SDC_ENABLED", true);
  if (!sdc_enabled.ok()) return sdc_enabled.status();
  c.sdc.enabled = *sdc_enabled;
  if (const std::string t = Trimmed(env.Get("AEGIS_SDC_TEST")); !t.empty()) c.sdc.test = t;
  auto interval = ParseSeconds(env, "AEGIS_SDC_INTERVAL_SECONDS", c.sdc.interval, 1);
  if (!interval.ok()) return interval.status();
  c.sdc.interval = *interval;
  auto jitter = ParseDouble(env, "AEGIS_SDC_JITTER", c.sdc.jitter, 0, 0.5);
  if (!jitter.ok()) return jitter.status();
  c.sdc.jitter = *jitter;
  auto duration = ParseSeconds(env, "AEGIS_SDC_TEST_DURATION_SECONDS", c.sdc.test_duration, 1);
  if (!duration.ok()) return duration.status();
  c.sdc.test_duration = *duration;
  auto idle_util = ParseDouble(env, "AEGIS_SDC_IDLE_UTILIZATION", c.sdc.idle_utilization, 0, 1);
  if (!idle_util.ok()) return idle_util.status();
  c.sdc.idle_utilization = *idle_util;
  auto idle_window = ParseSeconds(env, "AEGIS_SDC_IDLE_WINDOW_SECONDS", c.sdc.idle_window, 0);
  if (!idle_window.ok()) return idle_window.status();
  c.sdc.idle_window = *idle_window;

  c.redaction_key = env.Get("AEGIS_REDACTION_KEY").value_or("");
  const log::Options logging = LogOptionsFromEnv(env);
  c.log_json = logging.json;
  c.debug = logging.debug;
  return c;
}

}  // namespace aegis

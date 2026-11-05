#include "app/agent.h"

#include <random>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "admin/admin_server.h"
#include "app/collector.h"
#include "artifacts/artifact_store.h"
#include "common/json.h"
#include "concurrency/bounded_queue.h"
#include "diag/diagnostic_buffer.h"
#include "gpu/registry.h"
#include "health/health.h"
#include "log/log.h"
#include "sanitize/pseudonymizer.h"
#include "sanitize/sanitizer.h"
#include "sdc/sdc_scheduler.h"
#include "sdc/sdc_tracker.h"
#include "sim/simulation.h"
#include "transport/stream_client.h"

namespace aegis {

// Declaration order is construction order; destruction runs the other way, so every object is
// listed after everything it holds a reference to.
struct Agent::State {
  AgentConfig config;
  const Clock& clock = SystemClock::Instance();
  SimulationState simulation;
  Pseudonymizer pseudonymizer;
  std::unique_ptr<Sanitizer> sanitizer;
  ArtifactStore artifacts;
  DiagnosticBuffer buffer;
  HealthRegistry health;
  MonotonicTimestamper timestamper;
  BoundedQueue<aegis::v1::AgentTelemetry> queue;
  SdcTracker sdc_tracker;
  std::unique_ptr<gpu::GpuProvider> provider;
  std::unique_ptr<SdcScheduler> sdc;
  std::unique_ptr<Collector> collector;
  std::unique_ptr<StreamClient> stream;
  std::unique_ptr<AdminServer> admin;

  std::jthread collector_thread;
  std::jthread sdc_thread;
  std::jthread stream_thread;

  State(AgentConfig c, std::unique_ptr<Sanitizer> s)
      : config(std::move(c)),
        simulation(config.simulation_mode),
        pseudonymizer(config.redaction_key),
        sanitizer(std::move(s)),
        artifacts(*sanitizer, ArtifactLimits{}),
        health(clock),
        timestamper(clock),
        // A few heartbeats of slack for a reconnect; older samples are worth less than new ones.
        queue(16) {}
};

Agent::Agent(std::unique_ptr<State> state) : s_(std::move(state)) {}

Agent::~Agent() {
  Shutdown();
}

absl::StatusOr<std::unique_ptr<Agent>> Agent::Create(AgentConfig config) {
  log::Configure({config.log_json, config.debug, config.worker_id.str()});
  auto sanitizer = Sanitizer::Create();
  if (!sanitizer.ok()) return sanitizer.status();
  auto state = std::make_unique<State>(std::move(config), *std::move(sanitizer));
  State& s = *state;

  log::SetTee([buffer = &s.buffer](std::string_view line) { buffer->AddLog(std::string(line)); });
  if (s.pseudonymizer.ephemeral()) {
    log::Warn("AGENT", "EPHEMERAL_REDACTION_KEY",
              "AEGIS_REDACTION_KEY not set; pseudonyms only stay stable for this process");
  }

  auto provider = gpu::SelectProvider(s.config, {&s.clock, &s.pseudonymizer}, s.simulation);
  if (!provider.ok()) return provider.status();
  s.provider = *std::move(provider);

  auto& sdc_beat = s.health.RegisterBeat("sdc_scheduler", absl::Seconds(10));
  s.sdc = std::make_unique<SdcScheduler>(
      s.config.sdc, s.provider->sdc(), s.sdc_tracker, *s.sanitizer, s.clock, sdc_beat,
      [&s](const gpu::SdcRunResult& r) {
        if (r.verdict == gpu::SdcVerdict::kPass) return;
        // Anything but a clean pass is worth a report next to the verdict in the postmortem.
        JsonWriter w(/*pretty=*/true);
        w.BeginObject()
            .Field("gpu_uuid", r.gpu_uuid)
            .Field("test", r.test)
            .Field("run_id", r.run_id)
            .Field("verdict", gpu::SdcVerdictName(r.verdict))
            .Field("started_at", FormatRfc3339(r.started_at))
            .Field("finished_at", FormatRfc3339(r.finished_at))
            .Key("error_codes")
            .BeginArray();
        for (const auto& c : r.error_codes) w.String(c);
        w.EndArray().Field("message", r.message).Field("source", r.source).EndObject();
        s.artifacts.Put({gpu::ArtifactKind::kSdcReport, r.gpu_uuid, r.source, std::move(w).Take(),
                         absl::StrCat(r.test, " on ", r.gpu_uuid, ": ", gpu::SdcVerdictName(r.verdict),
                                      r.error_codes.empty() ? "" : " ", absl::StrJoin(r.error_codes, ","))});
      },
      std::random_device{}());

  auto& collector_beat = s.health.RegisterBeat("collector", s.config.heartbeat_interval);
  s.collector = std::make_unique<Collector>(CollectorDeps{s.config, *s.provider, s.simulation, s.timestamper,
                                                          s.pseudonymizer, s.artifacts, *s.sdc, s.sdc_tracker, s.buffer,
                                                          s.queue, collector_beat, s.clock});

  auto& stream_beat = s.health.RegisterBeat("control_plane_stream", absl::Seconds(10));
  s.stream = std::make_unique<StreamClient>(
      StreamOptions{}, ControlPlaneDiscovery(s.config.bootstrap_urls, FullJitterBackoff()), s.queue, s.artifacts,
      stream_beat, s.clock, [&s] { return s.collector->BuildFinalMessage(); });

  s.admin = std::make_unique<AdminServer>(
      AdminOptions{s.config.api_bind, s.config.api_port, s.config.data_source}, s.health, s.simulation,
      AdminHandlers{[&s] {
        return s.buffer.RenderBundle({s.config.worker_id.str(), s.config.node_id.str(), "manual-api-inspection",
                                      "inspection", "api-req", "partial", s.clock.Now()},
                                     *s.sanitizer);
      }});

  // Readiness = "this agent can do its job". The CP being down is reported but doesn't fail
  // the probe: gating rollouts on an external dependency turns a CP outage into an agent one.
  s.health.RegisterReadiness("gpu_provider", [&s] {
    const auto& sys = s.provider->system();
    return CheckResult::Ok(absl::StrCat(sys.vendor, " ", sys.model, " (", DataSourceName(s.config.data_source), ")"));
  });
  s.health.RegisterReadiness("collector", [&s] { return s.collector->Readiness(); });
  s.health.RegisterReadiness("control_plane_stream", [&s] {
    const StreamStatus st = s.stream->status();
    const absl::Duration since = s.clock.Now() - st.last_accepted;
    if (st.connected && since < 3 * s.config.heartbeat_interval + absl::Seconds(5)) {
      return CheckResult::Ok(st.target);
    }
    return CheckResult::Degraded(st.connected ? absl::StrCat("connected to ", st.target, ", nothing accepted recently")
                                              : "not connected to a control plane");
  });
  s.health.RegisterReadiness("telemetry_queue", [&s] {
    const auto dropped = s.queue.dropped();
    if (s.queue.size() >= s.queue.capacity()) {
      return CheckResult::Degraded(absl::StrCat("queue full, ", dropped, " samples dropped so far"));
    }
    return CheckResult::Ok(absl::StrCat(dropped, " dropped"));
  });
  s.health.RegisterReadiness("sdc", [&s] {
    // Not having SDC tests (no hostengine, GPU-MOCK) is a capability gap, not a fault.
    return CheckResult::Ok(s.provider->sdc().Available() ? std::string(s.provider->sdc().Source()) : "unavailable");
  });
  s.health.RegisterReadiness(
      "admin_api", [&s] { return s.admin->serving() ? CheckResult::Ok() : CheckResult::Failing("not serving"); });

  return std::unique_ptr<Agent>(new Agent(std::move(state)));
}

absl::Status Agent::Start() {
  State& s = *s_;
  if (auto st = s.admin->Start(); !st.ok()) return st;
  s.collector_thread = std::jthread([&s](const std::stop_token& stop) { s.collector->Run(stop); });
  s.sdc_thread = std::jthread([&s](const std::stop_token& stop) { s.sdc->Run(stop); });
  s.stream_thread = std::jthread([&s](const std::stop_token& stop) { s.stream->Run(stop); });
  log::Info("AGENT", "STARTED", "aegis agent running",
            {{"worker_id", s.config.worker_id.str()},
             {"node_id", s.config.node_id.str()},
             {"data_source", std::string(DataSourceName(s.config.data_source))}});
  return absl::OkStatus();
}

void Agent::Shutdown() {
  if (!s_) return;
  State& s = *s_;
  log::Info("AGENT", "SHUTDOWN", "shutting down");
  s.collector_thread = {};  // request_stop + join
  s.stream_thread = {};     // sends SHUTTING_DOWN and waits briefly for the ack
  s.sdc_thread = {};        // aborts a running DCGM diagnostic
  if (s.admin) s.admin->Stop();
  log::SetTee(nullptr);
  s_.reset();
}

}  // namespace aegis

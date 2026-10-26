#include "admin/admin_server.h"

#include "absl/strings/str_cat.h"
#include "common/json.h"
#include "health/health.h"
#include "httplib.h"
#include "log/log.h"
#include "sim/simulation.h"

namespace aegis {
namespace {

constexpr std::size_t kMaxBodyBytes = 4096;
constexpr const char* kJson = "application/json";

std::string Detail(std::string_view message) {
  return Dump({{"detail", message}});
}

}  // namespace

AdminServer::AdminServer(AdminOptions options, const HealthRegistry& health, SimulationState& simulation)
    : options_(std::move(options)), health_(health), simulation_(simulation) {}

AdminServer::~AdminServer() {
  Stop();
}

AdminServer::Response AdminServer::HandleSimulate(const std::string& body) {
  const Json request = Json::parse(body, nullptr, /*allow_exceptions=*/false);
  if (!request.is_object()) return {400, Detail("body must be a JSON object")};
  const auto mode_it = request.find("mode");
  if (mode_it == request.end() || !mode_it->is_string()) return {400, Detail("'mode' is required")};
  const auto mode = mode_it->get<std::string>();
  if (!SimulationState::IsKnownMode(mode)) {
    return {400, Detail(absl::StrCat("Invalid mode. Must be one of {", SimulationState::KnownModesList(), "}"))};
  }
  if (options_.data_source != DataSource::kSynthetic && !SimulationState::IsAgentProcessMode(mode)) {
    // with GPU-MOCK, GPU faults come from nvml-mock-ctl so the agent runs the real-hardware code
    return {400, Detail(absl::StrCat("mode '", mode, "' is a GPU/model-server fault; with ",
                                     DataSourceName(options_.data_source),
                                     " inject it with nvml-mock-ctl (make gpu-mock-ctl)"))};
  }
  std::optional<std::string> correlation_id;
  if (const auto it = request.find("correlation_id"); it != request.end() && it->is_string()) {
    correlation_id = it->get<std::string>();
  }
  simulation_.Set(mode, correlation_id);
  log::Info("API", "SIMULATION_MODE_SET", "simulation mode set via API",
            {{"mode", mode}, {"correlation_id", correlation_id.value_or("")}});
  return {200, Dump({{"status", "success"}, {"mode", mode}})};
}

absl::Status AdminServer::Start() {
  server_ = std::make_unique<httplib::Server>();
  server_->set_payload_max_length(kMaxBodyBytes);
  server_->set_read_timeout(5, 0);
  server_->set_write_timeout(5, 0);
  server_->set_keep_alive_max_count(4);

  server_->Get("/health", [this](const httplib::Request&, httplib::Response& res) {
    const HealthReport r = health_.Liveness();
    res.status = r.ok ? 200 : 503;
    res.set_content(r.ToJson(), kJson);
  });
  server_->Get("/ready", [this](const httplib::Request&, httplib::Response& res) {
    const HealthReport r = health_.Readiness();
    res.status = r.ok ? 200 : 503;
    res.set_content(r.ToJson(), kJson);
  });
  if (options_.data_source != DataSource::kGpu) {
    server_->Post("/simulate", [this](const httplib::Request& req, httplib::Response& res) {
      Response r = HandleSimulate(req.body);
      res.status = r.status;
      res.set_content(r.body, kJson);
    });
  }

  if (options_.port == 0) {
    const int port = server_->bind_to_any_port(options_.bind);
    if (port <= 0) return absl::UnavailableError(absl::StrCat("cannot bind admin API on ", options_.bind));
    bound_port_ = static_cast<uint16_t>(port);
  } else {
    if (!server_->bind_to_port(options_.bind, options_.port)) {
      return absl::UnavailableError(absl::StrCat("cannot bind admin API on ", options_.bind, ":", options_.port));
    }
    bound_port_ = options_.port;
  }
  serving_ = true;
  thread_ = std::thread([this] {
    server_->listen_after_bind();
    serving_ = false;
  });
  log::Info("API", "LISTENING", "admin API listening", {{"bind", options_.bind}, {"port", absl::StrCat(bound_port_)}});
  return absl::OkStatus();
}

void AdminServer::Stop() {
  if (server_) server_->stop();
  if (thread_.joinable()) thread_.join();
}

}  // namespace aegis

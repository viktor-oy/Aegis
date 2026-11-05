#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <thread>

#include "absl/status/status.h"
#include "config/config.h"

namespace httplib {
class Server;
}

namespace aegis {

class HealthRegistry;
class SimulationState;

struct AdminOptions {
  std::string bind = "0.0.0.0";
  uint16_t port = 8080;
  DataSource data_source = DataSource::kSynthetic;
};

struct AdminHandlers {
  std::function<std::string()> diagnostics_bundle;
};

// Local HTTP API, same contract as the Python agent's FastAPI app so the scenario runner and
// kubelet probes don't care which agent they talk to:
//   GET  /health              liveness  (200 / 503)
//   GET  /ready               readiness (200 / 503)
//   GET  /diagnostics/buffer  sanitized diagnostic bundle
//   POST /simulate            {"mode": "...", "correlation_id": "..."}; not registered for GPU
class AdminServer {
 public:
  AdminServer(AdminOptions options, const HealthRegistry& health, SimulationState& simulation, AdminHandlers handlers);
  ~AdminServer();
  AdminServer(const AdminServer&) = delete;
  AdminServer& operator=(const AdminServer&) = delete;

  // Binds synchronously (so a taken port fails startup) and serves on a background thread.
  absl::Status Start();
  void Stop();
  [[nodiscard]] bool serving() const { return serving_.load(); }
  // The port actually bound (differs from options when port 0 asked for an ephemeral one).
  [[nodiscard]] uint16_t port() const { return bound_port_; }

  // Pure request logic, exposed for tests.
  struct Response {
    int status = 200;
    std::string body;
  };
  [[nodiscard]] Response HandleSimulate(const std::string& body);

 private:
  AdminOptions options_;
  const HealthRegistry& health_;
  SimulationState& simulation_;
  AdminHandlers handlers_;
  std::unique_ptr<httplib::Server> server_;
  std::thread thread_;
  std::atomic<bool> serving_{false};
  uint16_t bound_port_ = 0;
};

}  // namespace aegis

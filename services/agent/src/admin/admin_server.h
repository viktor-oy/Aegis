#pragma once

#include <atomic>
#include <cstdint>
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

// GET /health, GET /ready (200/503), POST /simulate (not for GPU). Same contract as the Python agent
class AdminServer {
 public:
  AdminServer(AdminOptions options, const HealthRegistry& health, SimulationState& simulation);
  ~AdminServer();
  AdminServer(const AdminServer&) = delete;
  AdminServer& operator=(const AdminServer&) = delete;

  // binds now (a taken port fails startup), serves on a thread
  absl::Status Start();
  void Stop();
  [[nodiscard]] bool serving() const { return serving_.load(); }
  // the bound port (differs when port 0 asked for an ephemeral one)
  [[nodiscard]] uint16_t port() const { return bound_port_; }

  // exposed for tests
  struct Response {
    int status = 200;
    std::string body;
  };
  [[nodiscard]] Response HandleSimulate(const std::string& body);

 private:
  AdminOptions options_;
  const HealthRegistry& health_;
  SimulationState& simulation_;
  std::unique_ptr<httplib::Server> server_;
  std::thread thread_;
  std::atomic<bool> serving_{false};
  uint16_t bound_port_ = 0;
};

}  // namespace aegis

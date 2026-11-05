// aegis-agent: GPU worker agent for the Aegis control plane.
#include <csignal>
#include <cstdlib>
#include <string_view>

#include "absl/strings/numbers.h"
#include "app/agent.h"
#include "config/config.h"
#include "config/env.h"
#include "httplib.h"
#include "log/log.h"

namespace {

constexpr int kExitConfig = 78;  // EX_CONFIG from sysexits.h

int RunHealthcheck(const aegis::Env& env) {
  // For Docker HEALTHCHECK, where there is no kubelet doing httpGet for us.
  int port = 8080;
  if (auto p = env.Get("AEGIS_AGENT_API_PORT"); p && !absl::SimpleAtoi(*p, &port)) port = 8080;
  httplib::Client client("127.0.0.1", port);
  client.set_connection_timeout(2, 0);
  client.set_read_timeout(2, 0);
  auto res = client.Get("/health");
  return res && res->status == 200 ? EXIT_SUCCESS : EXIT_FAILURE;
}

}  // namespace

int main(int argc, char** argv) {
  const aegis::ProcessEnv env;
  if (argc > 1 && std::string_view(argv[1]) == "--healthcheck") return RunHealthcheck(env);

  // Block SIGTERM/SIGINT before any thread exists so they all inherit the mask, then take the
  // signal synchronously below. No async-signal-safety games in a handler.
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGTERM);
  sigaddset(&signals, SIGINT);
  pthread_sigmask(SIG_BLOCK, &signals, nullptr);

  auto config = aegis::AgentConfig::FromEnv(env);
  if (!config.ok()) {
    aegis::log::Error("CONFIG", "INVALID_CONFIG", config.status().message());
    return kExitConfig;
  }
  auto agent = aegis::Agent::Create(*std::move(config));
  if (!agent.ok()) {
    aegis::log::Error("AGENT", "STARTUP_FAILED", agent.status().message(),
                      {{"code", std::string(absl::StatusCodeToString(agent.status().code()))}});
    return kExitConfig;
  }
  if (auto st = (*agent)->Start(); !st.ok()) {
    aegis::log::Error("AGENT", "STARTUP_FAILED", st.message());
    return EXIT_FAILURE;
  }

  int sig = 0;
  sigwait(&signals, &sig);
  aegis::log::Info("AGENT", "SIGNAL", "received signal", {{"signal", sig == SIGTERM ? "SIGTERM" : "SIGINT"}});
  (*agent)->Shutdown();
  return EXIT_SUCCESS;
}

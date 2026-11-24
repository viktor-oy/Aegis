#include "config/config.h"

#include <gtest/gtest.h>

namespace aegis {
namespace {

MapEnv Base() {
  MapEnv env;
  env.Set("AEGIS_WORKER_ID", "aegis-system--agent-abc12");
  env.Set("AEGIS_NODE_ID", "gpu-node-1");
  return env;
}

TEST(AgentConfig, DefaultsMatchThePythonAgent) {
  auto c = AgentConfig::FromEnv(Base());
  ASSERT_TRUE(c.ok()) << c.status();
  EXPECT_EQ(c->bootstrap_urls, std::vector<std::string>{"aegis-control-plane:50051"});
  EXPECT_EQ(c->data_source, DataSource::kSynthetic);
  EXPECT_EQ(c->simulation_mode, "normal");
  EXPECT_EQ(c->heartbeat_interval, absl::Seconds(5));
  EXPECT_EQ(c->api_port, 8080);
  EXPECT_TRUE(c->sdc.enabled);
  EXPECT_EQ(c->sdc.interval, absl::Hours(24));
  EXPECT_EQ(c->sdc.test_duration, absl::Seconds(60));
}

TEST(AgentConfig, IdentityIsRequired) {
  MapEnv env;
  env.Set("AEGIS_NODE_ID", "n");
  EXPECT_EQ(AgentConfig::FromEnv(env).status().code(), absl::StatusCode::kInvalidArgument);
  MapEnv no_node;
  no_node.Set("AEGIS_WORKER_ID", "ns--pod");
  EXPECT_FALSE(AgentConfig::FromEnv(no_node).ok());
}

TEST(AgentConfig, ParsesBootstrapListAndNumbers) {
  MapEnv env = Base();
  env.Set("AEGIS_CP_BOOTSTRAP_URLS", " cp-0:50051 , ,cp-1:50051 ");
  env.Set("AEGIS_HEARTBEAT_INTERVAL_SECONDS", "0.1");
  env.Set("AEGIS_AGENT_API_PORT", "8086");
  auto c = AgentConfig::FromEnv(env);
  ASSERT_TRUE(c.ok()) << c.status();
  EXPECT_EQ(c->bootstrap_urls, (std::vector<std::string>{"cp-0:50051", "cp-1:50051"}));
  EXPECT_EQ(c->heartbeat_interval, absl::Milliseconds(100));
  EXPECT_EQ(c->api_port, 8086);
}

TEST(AgentConfig, RejectsGarbage) {
  for (const auto& [k, v] :
       std::vector<std::pair<std::string, std::string>>{{"AEGIS_AGENT_API_PORT", "70000"},
                                                        {"AEGIS_HEARTBEAT_INTERVAL_SECONDS", "soon"},
                                                        {"AEGIS_TELEMETRY_DATA_SOURCE", "GPGPU"},
                                                        {"AEGIS_SIMULATION_MODE", "meltdown"},
                                                        {"AEGIS_SDC_JITTER", "0.9"},
                                                        {"AEGIS_SDC_ENABLED", "maybe"}}) {
    MapEnv env = Base();
    env.Set(k, v);
    EXPECT_FALSE(AgentConfig::FromEnv(env).ok()) << k << "=" << v;
  }
}

TEST(AgentConfig, DataSources) {
  MapEnv env = Base();
  env.Set("AEGIS_TELEMETRY_DATA_SOURCE", "MOCK");  // deprecated alias
  EXPECT_EQ(AgentConfig::FromEnv(env)->data_source, DataSource::kSynthetic);
  env.Set("AEGIS_TELEMETRY_DATA_SOURCE", "gpu");
  EXPECT_EQ(AgentConfig::FromEnv(env)->data_source, DataSource::kGpu);
}

// mock data is never reported as real, and GPU-MOCK without the mock is an error
TEST(AgentConfig, MockNvmlGuards) {
  MapEnv env = Base();
  env.Set("AEGIS_TELEMETRY_DATA_SOURCE", "GPU");
  env.Set("MOCK_NVML_CONFIG", "/var/lib/nvml-mock/driver/config/config.yaml");
  EXPECT_EQ(AgentConfig::FromEnv(env).status().code(), absl::StatusCode::kFailedPrecondition);
  env.Set("AEGIS_TELEMETRY_DATA_SOURCE", "GPU-MOCK");
  auto ok = AgentConfig::FromEnv(env);
  ASSERT_TRUE(ok.ok()) << ok.status();
  EXPECT_EQ(ok->data_source, DataSource::kGpuMock);

  MapEnv no_mock = Base();
  no_mock.Set("AEGIS_TELEMETRY_DATA_SOURCE", "GPU-MOCK");
  EXPECT_EQ(AgentConfig::FromEnv(no_mock).status().code(), absl::StatusCode::kFailedPrecondition);
}

TEST(AgentConfig, GpuFaultModesNeedSyntheticSource) {
  MapEnv env = Base();
  env.Set("AEGIS_TELEMETRY_DATA_SOURCE", "GPU-MOCK");
  env.Set("MOCK_NVML_CONFIG", "/x");
  env.Set("AEGIS_SIMULATION_MODE", "overheat");
  EXPECT_FALSE(AgentConfig::FromEnv(env).ok());
  env.Set("AEGIS_SIMULATION_MODE", "missed_heartbeat");
  EXPECT_TRUE(AgentConfig::FromEnv(env).ok());
}

TEST(AgentConfig, GpuTypeHintIsNormalized) {
  MapEnv env = Base();
  env.Set("AEGIS_GPU_VENDOR", " NVIDIA ");
  env.Set("AEGIS_GPU_MODEL", "H100");
  auto c = AgentConfig::FromEnv(env);
  ASSERT_TRUE(c.ok());
  EXPECT_EQ(c->gpu_type.vendor, "nvidia");
  EXPECT_EQ(c->gpu_type.model, "H100");
  EXPECT_FALSE(c->gpu_type.empty());
}

TEST(AgentConfig, LogOptionsSurviveAnInvalidConfig) {
  MapEnv env;
  env.Set("AEGIS_WORKER_ID", " bad:id ");
  env.Set("LOG_FORMAT", "JSON");
  env.Set("AEGIS_DEBUG", "true");
  ASSERT_FALSE(AgentConfig::FromEnv(env).ok());
  const log::Options o = LogOptionsFromEnv(env);
  EXPECT_TRUE(o.json);
  EXPECT_TRUE(o.debug);
  EXPECT_EQ(o.instance_id, "bad:id");
}

}  // namespace
}  // namespace aegis

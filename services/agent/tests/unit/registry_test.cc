#include "gpu/registry.h"

#include <gtest/gtest.h>

#include "sanitize/pseudonymizer.h"
#include "sim/simulation.h"
#include "test_util.h"

namespace aegis::gpu {
namespace {

AgentConfig Config(DataSource source) {
  AgentConfig c;
  c.worker_id = WorkerId("ns--pod");
  c.node_id = NodeId("node");
  c.data_source = source;
  // Point NVML at something that certainly isn't there, regardless of the build machine.
  c.nvml_library_path = "/nonexistent/libnvidia-ml.so.1";
  return c;
}

class RegistryTest : public ::testing::Test {
 protected:
  testing::FakeClock clock_;
  Pseudonymizer pseudo_{"k"};
  SimulationState sim_;
};

TEST_F(RegistryTest, SyntheticNeverTouchesNvml) {
  auto p = SelectProvider(Config(DataSource::kSynthetic), {&clock_, &pseudo_}, sim_);
  ASSERT_TRUE(p.ok()) << p.status();
  EXPECT_EQ((*p)->system().type_source, "synthetic");
}

TEST_F(RegistryTest, AutodetectFailureIsAnErrorNotAFallback) {
  auto p = SelectProvider(Config(DataSource::kGpu), {&clock_, &pseudo_}, sim_);
  EXPECT_EQ(p.status().code(), absl::StatusCode::kNotFound);
}

TEST_F(RegistryTest, DeclaredVendorIsUsedWithoutProbing) {
  AgentConfig c = Config(DataSource::kGpu);
  c.gpu_type.vendor = "nvidia";
  // Declared vendor goes straight to the NVIDIA provider, which then can't load NVML.
  EXPECT_EQ(SelectProvider(c, {&clock_, &pseudo_}, sim_).status().code(), absl::StatusCode::kNotFound);
  c.gpu_type.vendor = "amd";
  EXPECT_EQ(SelectProvider(c, {&clock_, &pseudo_}, sim_).status().code(), absl::StatusCode::kUnimplemented);
  c.gpu_type.vendor = "3dfx";
  EXPECT_EQ(SelectProvider(c, {&clock_, &pseudo_}, sim_).status().code(), absl::StatusCode::kInvalidArgument);
}

}  // namespace
}  // namespace aegis::gpu

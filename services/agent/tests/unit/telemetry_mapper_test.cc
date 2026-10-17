#include "transport/telemetry_mapper.h"

#include <gtest/gtest.h>

#include "sanitize/pseudonymizer.h"

namespace aegis {
namespace {

gpu::DeviceSample Dev(uint32_t idx, std::string uuid, double temp, uint64_t used, uint64_t total, uint64_t ecc) {
  gpu::DeviceSample d;
  d.index = idx;
  d.uuid = std::move(uuid);
  d.serial = "1653123456789";
  d.temperature_celsius = temp;
  d.memory_used_bytes = used;
  d.memory_total_bytes = total;
  d.ecc_uncorrected_volatile = ecc;
  d.health = gpu::Health::kOk;
  return d;
}

TEST(TelemetryMapper, PerGpuFieldsAndWorstCaseLegacyScalars) {
  gpu::Sample s;
  s.devices = {Dev(0, "GPU-a", 70, 10, 100, 1), Dev(1, "GPU-b", 88, 95, 100, 2)};
  s.devices[1].mig_enabled = true;
  s.devices[1].mig_devices = {{0, "MIG-x", 7, 0, "1g.10gb"}};
  s.devices[1].xids = {79};
  Pseudonymizer p("k");
  const auto msg =
      BuildTelemetry({"ns--pod", "node-1", DataSource::kGpuMock}, {"nvidia", "H100", "550.54.15", "12.4", "env"}, s,
                     absl::FromUnixSeconds(1791000000), "corr-1", {}, p);
  EXPECT_EQ(msg.worker_id(), "ns--pod");
  EXPECT_EQ(msg.node_id(), "node-1");
  EXPECT_EQ(msg.system().data_source(), "GPU-MOCK");
  EXPECT_EQ(msg.system().type_source(), "env");
  ASSERT_EQ(msg.gpus_size(), 2);
  EXPECT_EQ(msg.gpus(1).mig_devices(0).uuid(), "MIG-x");
  EXPECT_EQ(msg.gpus(1).xids(0), 79U);
  EXPECT_EQ(msg.gpus(0).serial_pseudonym(), p.Pseudonymize("gpu_serial", "1653123456789"));
  EXPECT_NE(msg.gpus(0).serial_pseudonym(), "1653123456789");
  EXPECT_DOUBLE_EQ(msg.temperature_celsius(), 88);
  EXPECT_EQ(msg.vram_used_bytes(), 95U);  // worst ratio wins, used/total from the same GPU
  EXPECT_EQ(msg.ecc_error_count(), 3U);
}

TEST(TelemetryMapper, ModelServerFieldsOnlyWhenKnown) {
  Pseudonymizer p("k");
  gpu::Sample none;
  auto msg = BuildTelemetry({"ns--pod", "n", DataSource::kGpu}, {}, none, absl::Now(), "c", {}, p);
  EXPECT_FALSE(msg.has_model_server_healthy());
  EXPECT_FALSE(msg.has_inference_latency_ms());
  EXPECT_FALSE(msg.has_local_queue_depth());

  gpu::Sample known;
  known.model_server.healthy = false;
  known.model_server.latency_ms = 12.5;
  msg = BuildTelemetry({"ns--pod", "n", DataSource::kSynthetic}, {}, known, absl::Now(), "c", {}, p);
  ASSERT_TRUE(msg.has_model_server_healthy());
  EXPECT_FALSE(msg.model_server_healthy());
  EXPECT_DOUBLE_EQ(msg.inference_latency_ms(), 12.5);
}

TEST(TelemetryMapper, SdcResultsAndArtifacts) {
  gpu::SdcResultView v;
  v.run.gpu_uuid = "GPU-a";
  v.run.test = "diagnostic";
  v.run.run_id = 3;
  v.run.verdict = gpu::SdcVerdict::kFail;
  v.run.error_codes = {"DCGM_FR_FAULTY_MEMORY"};
  v.consecutive_failures_by_code["DCGM_FR_FAULTY_MEMORY"] = 2;
  Pseudonymizer p("k");
  auto msg = BuildTelemetry({"w", "n", DataSource::kGpu}, {}, gpu::Sample{}, absl::Now(), "c", {v}, p);
  ASSERT_EQ(msg.sdc_results_size(), 1);
  EXPECT_EQ(msg.sdc_results(0).verdict(), aegis::v1::SDC_VERDICT_FAIL);
  EXPECT_EQ(msg.sdc_results(0).consecutive_failures_by_code().at("DCGM_FR_FAULTY_MEMORY"), 2U);

  Artifact a;
  a.kind = gpu::ArtifactKind::kStacktrace;
  a.gpu_uuid = "GPU-a";
  a.content = "trace";
  a.redaction_counts["email"] = 1;
  AttachArtifacts(msg, {a});
  ASSERT_EQ(msg.artifacts_size(), 1);
  EXPECT_EQ(msg.artifacts(0).kind(), aegis::v1::ARTIFACT_KIND_STACKTRACE);
  EXPECT_EQ(msg.artifacts(0).redaction_counts().at("email"), 1U);
}

}  // namespace
}  // namespace aegis

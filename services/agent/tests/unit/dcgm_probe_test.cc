#include <cstring>

#include <gtest/gtest.h>

#include "gpu/nvidia/internal/dcgm_sdc_probe.h"
#include "test_util.h"

namespace aegis::gpu::nvidia {
namespace {

// Scripted nv-hostengine: GPU-bbbb is DCGM gpu id 3 (deliberately not the NVML index).
struct FakeDcgm {
  bool connect_ok = true;
  dcgmReturn_t run_status = DCGM_ST_OK;
  int inits = 0;
  int connects = 0;
  int disconnects = 0;
  int shutdowns = 0;
  dcgmDiagResult_t result = DCGM_DIAG_RESULT_FAIL;
  std::vector<unsigned int> codes;
  int stops = 0;
  std::string last_entity_ids;
  std::string last_params;
} g_dcgm;

dcgmReturn_t DInit() {
  ++g_dcgm.inits;
  return DCGM_ST_OK;
}
dcgmReturn_t DShutdown() {
  ++g_dcgm.shutdowns;
  return DCGM_ST_OK;
}
dcgmReturn_t DConnect(const char*, dcgmConnectV2Params_t*, dcgmHandle_t* h) {
  ++g_dcgm.connects;
  if (!g_dcgm.connect_ok) return DCGM_ST_CONNECTION_NOT_VALID;
  *h = static_cast<dcgmHandle_t>(g_dcgm.connects);
  return DCGM_ST_OK;
}
dcgmReturn_t DDisconnect(dcgmHandle_t) {
  ++g_dcgm.disconnects;
  return DCGM_ST_OK;
}
dcgmReturn_t DDevices(dcgmHandle_t, unsigned int ids[DCGM_MAX_NUM_DEVICES], int* count) {
  ids[0] = 3;
  *count = 1;
  return DCGM_ST_OK;
}
dcgmReturn_t DAttrs(dcgmHandle_t, unsigned int, dcgmDeviceAttributes_t* a) {
  std::snprintf(a->identifiers.uuid, sizeof(a->identifiers.uuid), "GPU-bbbb");
  return DCGM_ST_OK;
}
dcgmReturn_t DRun(dcgmHandle_t, dcgmRunDiag_v10* req, dcgmDiagResponse_v12* resp) {
  if (g_dcgm.run_status != DCGM_ST_OK) return g_dcgm.run_status;
  g_dcgm.last_entity_ids = req->entityIds;
  g_dcgm.last_params = req->testParms[0];
  resp->numTests = 1;
  std::snprintf(resp->tests[0].name, sizeof(resp->tests[0].name), "diagnostic");
  resp->tests[0].result = g_dcgm.result;
  resp->tests[0].numResults = 1;
  resp->tests[0].resultIndices[0] = 0;
  resp->results[0].entity = {DCGM_FE_GPU, 3};
  resp->results[0].result = g_dcgm.result;
  resp->tests[0].numErrors = static_cast<unsigned char>(g_dcgm.codes.size());
  for (std::size_t i = 0; i < g_dcgm.codes.size(); ++i) {
    resp->tests[0].errorIndices[i] = static_cast<unsigned char>(i);
    resp->errors[i].entity = {DCGM_FE_GPU, 3};
    resp->errors[i].code = g_dcgm.codes[i];
    std::snprintf(resp->errors[i].msg, sizeof(resp->errors[i].msg), "Found 1 mismatch on GPU 3");
  }
  return DCGM_ST_OK;
}
dcgmReturn_t DStop(dcgmHandle_t) {
  ++g_dcgm.stops;
  return DCGM_ST_OK;
}

std::shared_ptr<DcgmApi> FakeApi() {
  auto api = std::make_shared<DcgmApi>();
  api->init = DInit;
  api->shutdown = DShutdown;
  api->connect = DConnect;
  api->disconnect = DDisconnect;
  api->supported_devices = DDevices;
  api->device_attributes = DAttrs;
  api->run_diagnostic = DRun;
  api->stop_diagnostic = DStop;
  return api;
}

class DcgmProbeTest : public ::testing::Test {
 protected:
  void SetUp() override { g_dcgm = FakeDcgm{}; }
  testing::FakeClock clock_;
  SdcConfig config_;
  DeviceSample gpu_ = [] {
    DeviceSample d;
    d.index = 1;
    d.uuid = "GPU-bbbb";
    return d;
  }();
};

TEST_F(DcgmProbeTest, PassesDcgmVerdictAndCodesThrough) {
  g_dcgm.codes = {DCGM_FR_FAULTY_MEMORY};
  DcgmSdcProbe probe(FakeApi(), "nvidia-dcgm.gpu-operator:5555", clock_);
  ASSERT_TRUE(probe.Connect());
  EXPECT_TRUE(probe.Available());
  const SdcRunResult r = probe.Run(gpu_, config_, {});
  EXPECT_EQ(r.verdict, SdcVerdict::kFail);
  EXPECT_EQ(r.error_codes, std::vector<std::string>{"DCGM_FR_FAULTY_MEMORY"});
  EXPECT_EQ(r.message, "Found 1 mismatch on GPU 3");
  EXPECT_EQ(g_dcgm.last_entity_ids, "3");  // the DCGM id, mapped by UUID
  EXPECT_EQ(g_dcgm.last_params, "diagnostic.test_duration=60");
}

TEST_F(DcgmProbeTest, PassAndUnknownCodes) {
  g_dcgm.result = DCGM_DIAG_RESULT_PASS;
  DcgmSdcProbe probe(FakeApi(), "host:5555", clock_);
  ASSERT_TRUE(probe.Connect());
  EXPECT_EQ(probe.Run(gpu_, config_, {}).verdict, SdcVerdict::kPass);
  EXPECT_EQ(DcgmErrorCodeName(DCGM_FR_NAN_VALUE), "DCGM_FR_NAN_VALUE");
  EXPECT_EQ(DcgmErrorCodeName(9999), "DCGM_FR_9999");
}

TEST_F(DcgmProbeTest, UnreachableHostengineMeansUnavailableNotFatal) {
  g_dcgm.connect_ok = false;
  DcgmSdcProbe probe(FakeApi(), "host:5555", clock_);
  EXPECT_FALSE(probe.Connect());
  EXPECT_FALSE(probe.Available());
}

TEST_F(DcgmProbeTest, GpuUnknownToHostengineIsAnError) {
  DcgmSdcProbe probe(FakeApi(), "host:5555", clock_);
  ASSERT_TRUE(probe.Connect());
  DeviceSample other = gpu_;
  other.uuid = "GPU-zzzz";
  const SdcRunResult r = probe.Run(other, config_, {});
  EXPECT_EQ(r.verdict, SdcVerdict::kError);
}

TEST_F(DcgmProbeTest, StopRequestAbortsTheDiagnostic) {
  DcgmSdcProbe probe(FakeApi(), "host:5555", clock_);
  ASSERT_TRUE(probe.Connect());
  std::stop_source stop;
  stop.request_stop();  // already stopped: the callback fires straight away
  probe.Run(gpu_, config_, stop.get_token());
  EXPECT_EQ(g_dcgm.stops, 1);
}

TEST_F(DcgmProbeTest, ReconnectsAfterTheHostengineCameBack) {
  g_dcgm.connect_ok = false;
  {
    DcgmSdcProbe probe(FakeApi(), "host:5555", clock_);
    EXPECT_FALSE(probe.Connect());  // agent started before nv-hostengine
    g_dcgm.connect_ok = true;
    ASSERT_TRUE(probe.Connect());
    EXPECT_TRUE(probe.Available());
    EXPECT_EQ(g_dcgm.inits, 1);  // dcgmInit once per process, not per attempt

    // hostengine restarted mid-run: the handle is dead, the probe says so, and a reconnect
    // releases the old handle before taking a new one.
    g_dcgm.run_status = DCGM_ST_CONNECTION_NOT_VALID;
    EXPECT_EQ(probe.Run(gpu_, config_, {}).verdict, SdcVerdict::kError);
    EXPECT_FALSE(probe.Available());
    g_dcgm.run_status = DCGM_ST_OK;
    ASSERT_TRUE(probe.Connect());
    EXPECT_EQ(g_dcgm.disconnects, 1);
    EXPECT_EQ(probe.Run(gpu_, config_, {}).verdict, SdcVerdict::kFail);
  }
  EXPECT_EQ(g_dcgm.disconnects, 2);
  EXPECT_EQ(g_dcgm.shutdowns, 1);
}

}  // namespace
}  // namespace aegis::gpu::nvidia

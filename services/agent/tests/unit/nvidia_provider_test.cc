#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <thread>

#include <gtest/gtest.h>

#include "absl/strings/match.h"
#include "gpu/nvidia/internal/nvml_device.h"
#include "gpu/nvidia/internal/provider_impl.h"
#include "gpu/nvidia/internal/state_dump.h"
#include "gpu/nvidia/internal/xid_watcher.h"
#include "gpu/registry.h"
#include "sanitize/pseudonymizer.h"
#include "test_util.h"

namespace aegis::gpu::nvidia {
namespace {

// A scripted two-GPU node behind plain C function pointers, which is all NvmlApi is.
struct FakeGpu {
  std::string uuid, name, pci, serial;
  unsigned int util = 0, temp = 0, power_mw = 0;
  unsigned long long mem_used = 0, mem_total = 0, ecc_unc = 0, reasons = 0;
  unsigned int remap_pending = 0, remap_failure = 0, procs = 0;
  bool mig = false, lost = false, vgpu_host = false;
};
struct FakeNode {
  std::vector<FakeGpu> gpus;
  // Opaque handles are just addresses inside these arrays: handles[i] is GPU i, migs[i] MIG slot i.
  char handles[8] = {};
  char migs[8] = {};
} g_node;

nvmlDevice_t Handle(unsigned int i) {
  return reinterpret_cast<nvmlDevice_t>(g_node.handles + i);
}
nvmlDevice_t MigHandle(unsigned int i) {
  return reinterpret_cast<nvmlDevice_t>(g_node.migs + i);
}
int IndexOf(nvmlDevice_t h) {
  return static_cast<int>(reinterpret_cast<char*>(h) - g_node.handles);
}
bool IsMig(nvmlDevice_t h) {
  const auto d = reinterpret_cast<char*>(h) - g_node.migs;
  return d >= 0 && d < 7;
}
// Only ever handed handles the fake gave out; anything else is a bug in the test, not the agent.
FakeGpu& Gpu(nvmlDevice_t h) {
  const int i = IndexOf(h);
  if (i < 0 || i >= static_cast<int>(g_node.gpus.size())) {
    std::fprintf(stderr, "fake NVML: unknown device handle %p\n", static_cast<void*>(h));
    std::abort();
  }
  return g_node.gpus[static_cast<std::size_t>(i)];
}
void Copy(char* dst, unsigned int len, const std::string& s) {
  std::snprintf(dst, len, "%s", s.c_str());
}

nvmlReturn_t FInit() {
  return NVML_SUCCESS;
}
nvmlReturn_t FShutdown() {
  return NVML_SUCCESS;
}
const char* FErr(nvmlReturn_t) {
  return "fake error";
}
nvmlReturn_t FCount(unsigned int* n) {
  *n = static_cast<unsigned int>(g_node.gpus.size());
  return NVML_SUCCESS;
}
nvmlReturn_t FHandle(unsigned int i, nvmlDevice_t* h) {
  if (i >= g_node.gpus.size()) return NVML_ERROR_INVALID_ARGUMENT;
  *h = Handle(i);
  return NVML_SUCCESS;
}
nvmlReturn_t FUuid(nvmlDevice_t h, char* b, unsigned int n) {
  if (IsMig(h)) {
    Copy(b, n, "MIG-" + std::to_string(reinterpret_cast<char*>(h) - g_node.migs));
    return NVML_SUCCESS;
  }
  const FakeGpu& g = Gpu(h);
  if (g.lost) return NVML_ERROR_GPU_IS_LOST;
  Copy(b, n, g.uuid);
  return NVML_SUCCESS;
}
nvmlReturn_t FName(nvmlDevice_t h, char* b, unsigned int n) {
  if (IsMig(h)) {
    Copy(b, n, "NVIDIA H100 80GB HBM3 MIG 1g.10gb");
    return NVML_SUCCESS;
  }
  Copy(b, n, Gpu(h).name);
  return NVML_SUCCESS;
}
nvmlReturn_t FPci(nvmlDevice_t h, nvmlPciInfo_t* p) {
  Copy(p->busId, sizeof(p->busId), Gpu(h).pci);
  return NVML_SUCCESS;
}
nvmlReturn_t FSerial(nvmlDevice_t h, char* b, unsigned int n) {
  Copy(b, n, Gpu(h).serial);
  return NVML_SUCCESS;
}
nvmlReturn_t FDriver(char* b, unsigned int n) {
  Copy(b, n, "550.54.15");
  return NVML_SUCCESS;
}
nvmlReturn_t FCuda(int* v) {
  *v = 12040;
  return NVML_SUCCESS;
}
nvmlReturn_t FUtil(nvmlDevice_t h, nvmlUtilization_t* u) {
  if (Gpu(h).lost) return NVML_ERROR_GPU_IS_LOST;
  u->gpu = Gpu(h).util;
  return NVML_SUCCESS;
}
nvmlReturn_t FMem(nvmlDevice_t h, nvmlMemory_t* m) {
  m->used = Gpu(h).mem_used;
  m->total = Gpu(h).mem_total;
  return NVML_SUCCESS;
}
nvmlReturn_t FTempV(nvmlDevice_t, nvmlTemperature_t*) {
  return NVML_ERROR_NOT_SUPPORTED;
}  // fall back to legacy
nvmlReturn_t FTemp(nvmlDevice_t h, nvmlTemperatureSensors_t, unsigned int* t) {
  *t = Gpu(h).temp;
  return NVML_SUCCESS;
}
nvmlReturn_t FPower(nvmlDevice_t h, unsigned int* p) {
  *p = Gpu(h).power_mw;
  return NVML_SUCCESS;
}
nvmlReturn_t FReasons(nvmlDevice_t h, unsigned long long* r) {
  *r = Gpu(h).reasons;
  return NVML_SUCCESS;
}
nvmlReturn_t FEcc(nvmlDevice_t h, nvmlMemoryErrorType_t t, nvmlEccCounterType_t c, unsigned long long* v) {
  *v = (t == NVML_MEMORY_ERROR_TYPE_UNCORRECTED && c == NVML_VOLATILE_ECC) ? Gpu(h).ecc_unc : 0;
  return NVML_SUCCESS;
}
nvmlReturn_t FRemap(nvmlDevice_t h, unsigned int* c, unsigned int* u, unsigned int* p, unsigned int* f) {
  *c = 0;
  *u = Gpu(h).remap_failure;
  *p = Gpu(h).remap_pending;
  *f = Gpu(h).remap_failure;
  return NVML_SUCCESS;
}
nvmlReturn_t FProcs(nvmlDevice_t h, unsigned int* n, nvmlProcessInfo_t* infos) {
  const unsigned int have = Gpu(h).procs;
  if (infos == nullptr || *n < have) {
    *n = have;
    return have == 0 ? NVML_SUCCESS : NVML_ERROR_INSUFFICIENT_SIZE;
  }
  for (unsigned int i = 0; i < have; ++i) infos[i].pid = 1000 + i;
  *n = have;
  return NVML_SUCCESS;
}
nvmlReturn_t FProcName(unsigned int, char* b, unsigned int n) {
  Copy(b, n, "python3 -m vllm.entrypoints --model acme-secret-model");
  return NVML_SUCCESS;
}
nvmlReturn_t FMigMode(nvmlDevice_t h, unsigned int* cur, unsigned int* pend) {
  *cur = Gpu(h).mig ? NVML_DEVICE_MIG_ENABLE : 0;
  *pend = *cur;
  return NVML_SUCCESS;
}
nvmlReturn_t FMaxMig(nvmlDevice_t, unsigned int* n) {
  *n = 7;
  return NVML_SUCCESS;
}
nvmlReturn_t FMigByIndex(nvmlDevice_t, unsigned int i, nvmlDevice_t* m) {
  if (i >= 2) return NVML_ERROR_NOT_FOUND;  // two populated slots
  *m = MigHandle(i);
  return NVML_SUCCESS;
}
nvmlReturn_t FGi(nvmlDevice_t h, unsigned int* id) {
  *id = 7 + static_cast<unsigned int>(reinterpret_cast<char*>(h) - g_node.migs);
  return NVML_SUCCESS;
}
nvmlReturn_t FCi(nvmlDevice_t, unsigned int* id) {
  *id = 0;
  return NVML_SUCCESS;
}
nvmlReturn_t FVirt(nvmlDevice_t h, nvmlGpuVirtualizationMode_t* m) {
  *m = Gpu(h).vgpu_host ? NVML_GPU_VIRTUALIZATION_MODE_HOST_VGPU : NVML_GPU_VIRTUALIZATION_MODE_NONE;
  return NVML_SUCCESS;
}
nvmlReturn_t FActiveVgpus(nvmlDevice_t, unsigned int* n, nvmlVgpuInstance_t* ids) {
  if (ids == nullptr || *n < 1) {
    *n = 1;
    return NVML_ERROR_INSUFFICIENT_SIZE;
  }
  ids[0] = 42;
  *n = 1;
  return NVML_SUCCESS;
}
nvmlReturn_t FVgpuUuid(nvmlVgpuInstance_t, char* b, unsigned int n) {
  Copy(b, n, "VGPU-0042");
  return NVML_SUCCESS;
}
nvmlReturn_t FVgpuType(nvmlVgpuInstance_t, nvmlVgpuTypeId_t* t) {
  *t = 5;
  return NVML_SUCCESS;
}
// NOLINTNEXTLINE(readability-non-const-parameter): must match nvmlVgpuTypeGetName's signature
nvmlReturn_t FVgpuTypeName(nvmlVgpuTypeId_t, char* b, unsigned int* n) {
  Copy(b, *n, "GRID H100-10C");
  return NVML_SUCCESS;
}

std::shared_ptr<NvmlApi> FakeApi() {
  auto api = std::make_shared<NvmlApi>();
  api->init = FInit;
  api->shutdown = FShutdown;
  api->error_string = FErr;
  api->device_count = FCount;
  api->handle_by_index = FHandle;
  api->uuid = FUuid;
  api->name = FName;
  api->pci_info = FPci;
  api->serial = FSerial;
  api->driver_version = FDriver;
  api->cuda_driver_version = FCuda;
  api->utilization = FUtil;
  api->memory_info = FMem;
  api->temperature_v = FTempV;
  api->temperature = FTemp;
  api->power_usage = FPower;
  api->clocks_event_reasons = FReasons;
  api->total_ecc_errors = FEcc;
  api->remapped_rows = FRemap;
  api->compute_processes = FProcs;
  api->process_name = FProcName;
  api->mig_mode = FMigMode;
  api->max_mig_devices = FMaxMig;
  api->mig_device_by_index = FMigByIndex;
  api->gpu_instance_id = FGi;
  api->compute_instance_id = FCi;
  api->virtualization_mode = FVirt;
  api->active_vgpus = FActiveVgpus;
  api->vgpu_uuid = FVgpuUuid;
  api->vgpu_type = FVgpuType;
  api->vgpu_type_name = FVgpuTypeName;
  // No event entry points: like a driver/mock without XID event support.
  return api;
}

class NvidiaProviderTest : public ::testing::Test {
 protected:
  void SetUp() override {
    g_node.gpus = {
        FakeGpu{"GPU-aaaa", "NVIDIA H100 80GB HBM3", "00000000:3B:00.0", "1653123456789", 37, 64, 312000, 10ULL << 30,
                80ULL << 30, 0, 0, 0, 0, 1, false, false, false},
        FakeGpu{"GPU-bbbb", "NVIDIA H100 80GB HBM3", "00000000:5E:00.0", "1653123456790", 0, 41, 90000, 1ULL << 30,
                80ULL << 30, 3, 0x40, 0, 1, 0, true, false, true},
    };
  }
  testing::FakeClock clock_;
  Pseudonymizer pseudo_{"test-key"};
};

TEST_F(NvidiaProviderTest, CollectsPhysicalAndVirtualIdentity) {
  auto p = MakeNvidiaProviderWithApis({}, {&clock_, &pseudo_}, FakeApi(), nullptr);
  ASSERT_TRUE(p->Init().ok());
  EXPECT_EQ(p->system().vendor, "nvidia");
  EXPECT_EQ(p->system().driver_version, "550.54.15");
  EXPECT_EQ(p->system().cuda_driver_version, "12.4");
  EXPECT_FALSE(p->sdc().Available());  // no hostengine configured

  auto s = p->Collect();
  ASSERT_TRUE(s.ok());
  ASSERT_EQ(s->devices.size(), 2U);
  const DeviceSample& a = s->devices[0];
  EXPECT_EQ(a.uuid, "GPU-aaaa");
  EXPECT_EQ(a.pci_bus_id, "00000000:3B:00.0");
  EXPECT_DOUBLE_EQ(a.utilization, 0.37);
  EXPECT_DOUBLE_EQ(a.temperature_celsius, 64);  // via the legacy call, TemperatureV said NOT_SUPPORTED
  EXPECT_DOUBLE_EQ(a.power_watts, 312);
  EXPECT_EQ(a.compute_processes, 1U);
  EXPECT_EQ(a.health, Health::kOk);

  const DeviceSample& b = s->devices[1];
  EXPECT_TRUE(b.mig_enabled);
  ASSERT_EQ(b.mig_devices.size(), 2U);
  EXPECT_EQ(b.mig_devices[0].profile, "1g.10gb");
  EXPECT_EQ(b.mig_devices[1].gpu_instance_id, 8U);
  EXPECT_EQ(b.virtualization_mode, "HOST_VGPU");
  ASSERT_EQ(b.vgpu_instances.size(), 1U);
  EXPECT_EQ(b.vgpu_instances[0].uuid, "VGPU-0042");
  EXPECT_EQ(b.vgpu_instances[0].type_name, "GRID H100-10C");
  EXPECT_EQ(b.health, Health::kDegraded);  // remap failure
  EXPECT_TRUE(b.remap_failure);
}

TEST_F(NvidiaProviderTest, GpuThatFallsOffTheBusIsReportedLostNotDropped) {
  auto p = MakeNvidiaProviderWithApis({}, {&clock_, &pseudo_}, FakeApi(), nullptr);
  ASSERT_TRUE(p->Init().ok());
  g_node.gpus[1].lost = true;
  auto s = p->Collect();
  ASSERT_EQ(s->devices.size(), 2U);
  EXPECT_EQ(s->devices[1].health, Health::kLost);
  EXPECT_EQ(s->devices[1].uuid, "GPU-bbbb");  // cached identity survives
}

TEST_F(NvidiaProviderTest, MissingOptionalSymbolsAreNotFatal) {
  auto api = std::make_shared<NvmlApi>();
  api->init = FInit;
  api->shutdown = FShutdown;
  api->device_count = FCount;
  api->handle_by_index = FHandle;
  api->uuid = FUuid;
  api->name = FName;
  auto p = MakeNvidiaProviderWithApis({}, {&clock_, &pseudo_}, api, nullptr);
  ASSERT_TRUE(p->Init().ok());
  auto s = p->Collect();
  ASSERT_TRUE(s.ok());
  EXPECT_EQ(s->devices[0].uuid, "GPU-aaaa");
  EXPECT_DOUBLE_EQ(s->devices[0].utilization, 0);
  EXPECT_EQ(s->devices[0].health, Health::kOk);
}

TEST_F(NvidiaProviderTest, StateDumpPseudonymizesAndSummarizesAnomalies) {
  auto api = FakeApi();
  auto p = MakeNvidiaProviderWithApis({}, {&clock_, &pseudo_}, api, nullptr);
  ASSERT_TRUE(p->Init().ok());
  ASSERT_TRUE(p->Collect().ok());
  const auto artifacts = p->CaptureArtifacts();
  ASSERT_EQ(artifacts.size(), 2U);  // one dump per GPU, no XID log without events
  const RawArtifact& a = artifacts[0];
  EXPECT_EQ(a.kind, ArtifactKind::kGpuStateDump);
  EXPECT_FALSE(absl::StrContains(a.content, "1653123456789"));
  EXPECT_FALSE(absl::StrContains(a.content, "acme-secret-model"));
  EXPECT_TRUE(absl::StrContains(a.content, pseudo_.Pseudonymize("gpu_serial", "1653123456789")));
  EXPECT_TRUE(absl::StrContains(a.summary, "no anomalies"));
  const RawArtifact& b = artifacts[1];
  EXPECT_TRUE(absl::StrContains(b.summary, "3 uncorrected ECC errors"));
  EXPECT_TRUE(absl::StrContains(b.summary, "row remapping FAILED"));
  EXPECT_TRUE(absl::StrContains(b.summary, "HW_THERMAL_SLOWDOWN"));
}

TEST_F(NvidiaProviderTest, XidEventsLandInSamplesAndHistory) {
  auto api = FakeApi();
  DeviceIdentity id = ReadIdentity(*api, Handle(1), 1);
  XidWatcher w(api, {id}, clock_);
  nvmlEventData_t ev{};
  ev.device = Handle(1);
  ev.eventType = nvmlEventTypeXidCriticalError;
  ev.eventData = 79;
  ev.gpuInstanceId = 0xFFFFFFFFU;
  w.Record(ev);
  const auto fresh = w.DrainNew();
  ASSERT_EQ(fresh.at("GPU-bbbb"), std::vector<uint32_t>{79});
  EXPECT_TRUE(w.DrainNew().empty());
  ASSERT_EQ(w.History().size(), 1U);
  EXPECT_TRUE(absl::StrContains(RenderXidLog(w.History()), "XID 79: GPU has fallen off the bus"));
}

// Scripted event set for the watcher thread: what nvml-mock did on `fail --mode fallen_off_bus
// --xid 79`: the first wait fails with GPU_IS_LOST, the next one hands out the XID, and every wait
// after that fails again because the GPU stays gone.
std::atomic<int> g_event_waits{0};
nvmlReturn_t FEventSetCreate(nvmlEventSet_t* set) {
  *set = reinterpret_cast<nvmlEventSet_t>(&g_event_waits);
  return NVML_SUCCESS;
}
nvmlReturn_t FEventSetFree(nvmlEventSet_t) {
  return NVML_SUCCESS;
}
nvmlReturn_t FRegisterEvents(nvmlDevice_t, unsigned long long, nvmlEventSet_t) {
  return NVML_SUCCESS;
}
nvmlReturn_t FEventSetWait(nvmlEventSet_t, nvmlEventData_t* data, unsigned int) {
  const int n = g_event_waits++;
  if (n == 1) {
    data->device = Handle(1);
    data->eventType = nvmlEventTypeXidCriticalError;
    data->eventData = 79;
    data->gpuInstanceId = 0xFFFFFFFFU;
    return NVML_SUCCESS;
  }
  return NVML_ERROR_GPU_IS_LOST;
}

TEST_F(NvidiaProviderTest, LostGpuInTheEventSetDoesNotDelayItsXid) {
  g_event_waits = 0;
  auto api = FakeApi();
  api->event_set_create = FEventSetCreate;
  api->event_set_free = FEventSetFree;
  api->register_events = FRegisterEvents;
  api->event_set_wait = FEventSetWait;
  DeviceIdentity id = ReadIdentity(*api, Handle(1), 1);
  XidWatcher w(api, {id}, clock_);
  ASSERT_TRUE(w.Start());
  const auto start = std::chrono::steady_clock::now();
  // The provider gives a newly lost GPU one second; the XID has to make it well inside that.
  ASSERT_TRUE(w.AwaitXid("GPU-bbbb", start + std::chrono::seconds(2)));
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::milliseconds(900));
  EXPECT_EQ(w.DrainNew().at("GPU-bbbb"), std::vector<uint32_t>{79});
  EXPECT_FALSE(w.AwaitXid("GPU-bbbb", std::chrono::steady_clock::now() + std::chrono::milliseconds(50)));
  w.Stop();
}

// Same failure through the provider: the event set only "trips" once GPU-bbbb is gone, the way
// nvml-mock queues the XID from the guarded call that hit the failure.
std::atomic<bool> g_xid_trip{false};
std::atomic<int> g_trip_waits{0};
nvmlReturn_t FEventSetWaitOnTrip(nvmlEventSet_t, nvmlEventData_t* data, unsigned int) {
  if (!g_xid_trip) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    return NVML_ERROR_TIMEOUT;
  }
  if (g_trip_waits++ == 1) {
    data->device = Handle(1);
    data->eventType = nvmlEventTypeXidCriticalError;
    data->eventData = 79;
    data->gpuInstanceId = 0xFFFFFFFFU;
    return NVML_SUCCESS;
  }
  return NVML_ERROR_GPU_IS_LOST;
}

TEST_F(NvidiaProviderTest, SampleThatFirstSaysLostCarriesTheXid) {
  g_xid_trip = false;
  g_trip_waits = 0;
  auto api = FakeApi();
  api->event_set_create = FEventSetCreate;
  api->event_set_free = FEventSetFree;
  api->register_events = FRegisterEvents;
  api->event_set_wait = FEventSetWaitOnTrip;
  auto p = MakeNvidiaProviderWithApis({}, {&clock_, &pseudo_}, api, nullptr);
  ASSERT_TRUE(p->Init().ok());
  auto before = p->Collect();
  ASSERT_TRUE(before.ok());
  EXPECT_TRUE(before->devices[1].xids.empty());

  g_node.gpus[1].lost = true;
  g_xid_trip = true;
  auto s = p->Collect();
  ASSERT_TRUE(s.ok());
  EXPECT_EQ(s->devices[1].health, Health::kLost);
  EXPECT_EQ(s->devices[1].xids, std::vector<uint32_t>{79});  // this sample, not the next one
  const auto artifacts = p->CaptureArtifacts();
  EXPECT_TRUE(std::ranges::any_of(artifacts, [](const RawArtifact& a) { return a.kind == ArtifactKind::kXidLog; }));
}

TEST(NvidiaHelpers, MigProfileAndThrottleDecoding) {
  EXPECT_EQ(MigProfileFromName("NVIDIA A100-SXM4-40GB MIG 3g.20gb"), "3g.20gb");
  EXPECT_EQ(MigProfileFromName("NVIDIA L4"), "");
  EXPECT_EQ(DecodeThrottleReasons(0x48), (std::vector<std::string>{"HW_SLOWDOWN", "HW_THERMAL_SLOWDOWN"}));
}

TEST(VerifyTypeHint, ModelAndDriverMustMatchTheHardware) {
  SystemInfo sys{"nvidia", "NVIDIA H100 80GB HBM3", "550.54.15", "12.4", "env"};
  EXPECT_TRUE(gpu::VerifyTypeHint({"nvidia", "h100", "550"}, sys).ok());
  EXPECT_TRUE(gpu::VerifyTypeHint({"nvidia", "", "550.54.15"}, sys).ok());
  EXPECT_EQ(gpu::VerifyTypeHint({"nvidia", "A100", ""}, sys).code(), absl::StatusCode::kFailedPrecondition);
  EXPECT_FALSE(gpu::VerifyTypeHint({"nvidia", "", "535"}, sys).ok());
}

}  // namespace
}  // namespace aegis::gpu::nvidia

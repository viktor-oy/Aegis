#include "gpu/nvidia/internal/dcgm_sdc_probe.h"

#include <array>
#include <cstring>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "log/log.h"

namespace aegis::gpu::nvidia {
namespace {

template <std::size_t N>
void CopyString(char (&dst)[N], std::string_view src) {
  const std::size_t n = src.copy(dst, N - 1);
  dst[n] = '\0';
}

SdcVerdict FromDcgm(dcgmDiagResult_t r) {
  switch (r) {
    case DCGM_DIAG_RESULT_PASS:
      return SdcVerdict::kPass;
    case DCGM_DIAG_RESULT_FAIL:
      return SdcVerdict::kFail;
    case DCGM_DIAG_RESULT_WARN:
      return SdcVerdict::kWarn;
    case DCGM_DIAG_RESULT_SKIP:
    case DCGM_DIAG_RESULT_NOT_RUN:
      return SdcVerdict::kSkip;
  }
  return SdcVerdict::kUnspecified;
}

}  // namespace

DcgmSdcProbe::DcgmSdcProbe(std::shared_ptr<const DcgmApi> api, std::string hostengine, const Clock& clock)
    : api_(std::move(api)), hostengine_(std::move(hostengine)), clock_(clock) {}

DcgmSdcProbe::~DcgmSdcProbe() {
  if (handle_ != 0 && api_->disconnect != nullptr) api_->disconnect(handle_);
  if (initialized_ && api_->shutdown != nullptr) api_->shutdown();
}

bool DcgmSdcProbe::Connect() {
  std::lock_guard lock(mu_);
  if (connected_) return true;
  if (!initialized_) {
    if (dcgmReturn_t r = api_->init(); r != DCGM_ST_OK) {
      log::Warn("DCGM", "INIT_FAILED", "dcgmInit failed", {{"error", api_->Error(r)}});
      return false;
    }
    initialized_ = true;
  }
  // A handle left over from a connection the hostengine dropped is still ours to release.
  if (handle_ != 0 && api_->disconnect != nullptr) api_->disconnect(handle_);
  handle_ = 0;
  gpu_ids_.clear();
  dcgmConnectV2Params_t params{};
  params.version = dcgmConnectV2Params_version;
  params.timeoutMs = 5000;
  params.addressIsUnixSocket = hostengine_.starts_with("/") ? 1 : 0;
  if (dcgmReturn_t r = api_->connect(hostengine_.c_str(), &params, &handle_); r != DCGM_ST_OK) {
    handle_ = 0;
    log::Warn("DCGM", "CONNECT_FAILED", "cannot reach nv-hostengine; SDC tests paused until it is back",
              {{"hostengine", hostengine_}, {"error", api_->Error(r)}});
    return false;
  }
  std::array<unsigned int, DCGM_MAX_NUM_DEVICES> ids{};
  int count = 0;
  if (api_->supported_devices(handle_, ids.data(), &count) == DCGM_ST_OK) {
    for (int i = 0; i < count; ++i) {
      auto attrs = std::make_unique<dcgmDeviceAttributes_t>();
      attrs->version = dcgmDeviceAttributes_version;
      const unsigned int gpu_id = ids[static_cast<std::size_t>(i)];
      if (api_->device_attributes(handle_, gpu_id, attrs.get()) == DCGM_ST_OK) {
        gpu_ids_[std::string(attrs->identifiers.uuid,
                             strnlen(attrs->identifiers.uuid, sizeof(attrs->identifiers.uuid)))] = gpu_id;
      }
    }
  }
  connected_ = true;
  log::Info("DCGM", "CONNECTED", "connected to nv-hostengine",
            {{"hostengine", hostengine_}, {"gpus", absl::StrCat(gpu_ids_.size())}});
  return true;
}

SdcRunResult DcgmSdcProbe::Run(const DeviceSample& gpu, const SdcConfig& config, const std::stop_token& stop) {
  SdcRunResult r;
  r.gpu_uuid = gpu.uuid;
  r.gpu_index = gpu.index;
  r.test = config.test;
  r.source = std::string(Source());
  r.started_at = clock_.Now();
  r.verdict = SdcVerdict::kError;

  unsigned int gpu_id = 0;
  {
    std::lock_guard lock(mu_);
    const auto it = gpu_ids_.find(gpu.uuid);
    if (it == gpu_ids_.end()) {
      r.message = "GPU not visible to nv-hostengine";
      r.finished_at = clock_.Now();
      return r;
    }
    gpu_id = it->second;
  }

  // Both structs are big (the response is ~700 KiB), so they live on the heap.
  auto request = std::make_unique<dcgmRunDiag_v10>();
  request->version = dcgmRunDiag_version10;
  request->groupId = DCGM_GROUP_NULL;
  CopyString(request->entityIds, absl::StrCat(gpu_id));
  CopyString(request->testNames[0], config.test);
  CopyString(request->testParms[0],
             absl::StrCat(config.test, ".test_duration=", absl::ToInt64Seconds(config.test_duration)));
  request->timeoutSeconds = static_cast<unsigned int>(absl::ToInt64Seconds(config.test_duration) + 120);
  auto response = std::make_unique<dcgmDiagResponse_v12>();
  response->version = dcgmDiagResponse_version12;

  // dcgmActionValidate_v2 blocks for the whole test; dcgmStopDiagnostic is the only way out.
  std::stop_callback abort(stop, [this] {
    if (api_->stop_diagnostic != nullptr) api_->stop_diagnostic(handle_);
  });
  const dcgmReturn_t ret = api_->run_diagnostic(handle_, request.get(), response.get());
  r.finished_at = clock_.Now();
  if (ret != DCGM_ST_OK) {
    r.message = absl::StrCat("dcgm diagnostic did not run: ", api_->Error(ret));
    if (ret == DCGM_ST_CONNECTION_NOT_VALID) connected_ = false;
    return r;
  }

  const dcgmDiagResponse_v12& resp = *response;
  for (unsigned int t = 0; t < resp.numTests && t < DCGM_DIAG_RESPONSE_TESTS_MAX; ++t) {
    const dcgmDiagTestRun_v2& run = resp.tests[t];
    if (config.test != std::string_view(run.name, strnlen(run.name, sizeof(run.name)))) continue;
    r.verdict = FromDcgm(run.result);
    for (unsigned int k = 0; k < run.numResults && k < DCGM_DIAG_TEST_RUN_RESULTS_MAX; ++k) {
      const dcgmDiagEntityResult_v1& er = resp.results[run.resultIndices[k]];
      if (er.entity.entityGroupId == DCGM_FE_GPU && er.entity.entityId == gpu_id) r.verdict = FromDcgm(er.result);
    }
    std::vector<std::string> messages;
    for (unsigned int k = 0; k < run.numErrors && k < DCGM_DIAG_TEST_RUN_ERROR_INDICES_MAX; ++k) {
      const dcgmDiagError_v1& e = resp.errors[run.errorIndices[k]];
      const bool global = e.entity.entityGroupId == DCGM_FE_NONE;
      const bool this_gpu = e.entity.entityGroupId == DCGM_FE_GPU && e.entity.entityId == gpu_id;
      if (!global && !this_gpu) continue;
      r.error_codes.push_back(DcgmErrorCodeName(e.code));
      messages.emplace_back(e.msg, strnlen(e.msg, sizeof(e.msg)));
    }
    r.message = absl::StrJoin(messages, " | ");
    return r;
  }
  r.message = absl::StrCat("dcgm returned no result for test '", config.test, "'");
  return r;
}

}  // namespace aegis::gpu::nvidia

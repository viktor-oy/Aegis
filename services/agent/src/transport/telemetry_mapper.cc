#include "transport/telemetry_mapper.h"

#include <algorithm>

#include "common/time.h"
#include "sanitize/pseudonymizer.h"

namespace aegis {
namespace {

aegis::v1::GpuHealth ToProto(gpu::Health h) {
  switch (h) {
    case gpu::Health::kOk:
      return aegis::v1::GPU_HEALTH_OK;
    case gpu::Health::kDegraded:
      return aegis::v1::GPU_HEALTH_DEGRADED;
    case gpu::Health::kLost:
      return aegis::v1::GPU_HEALTH_LOST;
    case gpu::Health::kUnknown:
      break;
  }
  return aegis::v1::GPU_HEALTH_UNSPECIFIED;
}

aegis::v1::SdcVerdict ToProto(gpu::SdcVerdict v) {
  switch (v) {
    case gpu::SdcVerdict::kPass:
      return aegis::v1::SDC_VERDICT_PASS;
    case gpu::SdcVerdict::kFail:
      return aegis::v1::SDC_VERDICT_FAIL;
    case gpu::SdcVerdict::kSkip:
      return aegis::v1::SDC_VERDICT_SKIP;
    case gpu::SdcVerdict::kWarn:
      return aegis::v1::SDC_VERDICT_WARN;
    case gpu::SdcVerdict::kError:
      return aegis::v1::SDC_VERDICT_ERROR;
    case gpu::SdcVerdict::kUnspecified:
      break;
  }
  return aegis::v1::SDC_VERDICT_UNSPECIFIED;
}

aegis::v1::ArtifactKind ToProto(gpu::ArtifactKind k) {
  switch (k) {
    case gpu::ArtifactKind::kGpuStateDump:
      return aegis::v1::ARTIFACT_KIND_GPU_STATE_DUMP;
    case gpu::ArtifactKind::kXidLog:
      return aegis::v1::ARTIFACT_KIND_XID_LOG;
    case gpu::ArtifactKind::kSdcReport:
      return aegis::v1::ARTIFACT_KIND_SDC_REPORT;
    case gpu::ArtifactKind::kStacktrace:
      return aegis::v1::ARTIFACT_KIND_STACKTRACE;
  }
  return aegis::v1::ARTIFACT_KIND_UNSPECIFIED;
}

}  // namespace

aegis::v1::AgentTelemetry BuildTelemetry(const TelemetryIdentity& identity, const gpu::SystemInfo& system,
                                         const gpu::Sample& sample, absl::Time timestamp,
                                         const std::string& correlation_id, const std::vector<gpu::SdcResultView>& sdc,
                                         const Pseudonymizer& pseudonymizer) {
  aegis::v1::AgentTelemetry msg;
  msg.set_worker_id(identity.worker_id);
  msg.set_node_id(identity.node_id);
  msg.set_timestamp(FormatRfc3339(timestamp));
  msg.set_correlation_id(correlation_id);
  msg.set_synthetic_failure(sample.synthetic_failure);

  auto* sys = msg.mutable_system();
  sys->set_vendor(system.vendor);
  sys->set_model(system.model);
  sys->set_driver_version(system.driver_version);
  sys->set_cuda_driver_version(system.cuda_driver_version);
  sys->set_data_source(std::string(DataSourceName(identity.data_source)));
  sys->set_type_source(system.type_source);

  if (sample.model_server.healthy) msg.set_model_server_healthy(*sample.model_server.healthy);
  if (sample.model_server.latency_ms) msg.set_inference_latency_ms(*sample.model_server.latency_ms);
  if (sample.model_server.queue_depth) msg.set_local_queue_depth(*sample.model_server.queue_depth);

  double worst_ratio = -1;
  uint64_t ecc_total = 0;
  for (const gpu::DeviceSample& d : sample.devices) {
    auto* g = msg.add_gpus();
    g->set_index(d.index);
    g->set_uuid(d.uuid);
    g->set_pci_bus_id(d.pci_bus_id);
    g->set_name(d.name);
    g->set_serial_pseudonym(pseudonymizer.Pseudonymize("gpu_serial", d.serial));
    g->set_health(ToProto(d.health));
    g->set_mig_enabled(d.mig_enabled);
    for (const auto& m : d.mig_devices) {
      auto* pm = g->add_mig_devices();
      pm->set_index(m.index);
      pm->set_uuid(m.uuid);
      pm->set_gpu_instance_id(m.gpu_instance_id);
      pm->set_compute_instance_id(m.compute_instance_id);
      pm->set_profile(m.profile);
    }
    g->set_virtualization_mode(d.virtualization_mode);
    for (const auto& v : d.vgpu_instances) {
      auto* pv = g->add_vgpu_instances();
      pv->set_instance_id(v.instance_id);
      pv->set_uuid(v.uuid);
      pv->set_type_name(v.type_name);
    }
    g->set_utilization(d.utilization);
    g->set_memory_used_bytes(d.memory_used_bytes);
    g->set_memory_total_bytes(d.memory_total_bytes);
    g->set_temperature_celsius(d.temperature_celsius);
    g->set_power_watts(d.power_watts);
    g->set_throttle_reasons(d.throttle_reasons);
    g->set_ecc_corrected_volatile(d.ecc_corrected_volatile);
    g->set_ecc_uncorrected_volatile(d.ecc_uncorrected_volatile);
    g->set_remap_pending(d.remap_pending);
    g->set_remap_failure(d.remap_failure);
    for (const uint32_t x : d.xids) g->add_xids(x);

    // Legacy scalars: worst case across GPUs.
    msg.set_gpu_utilization(std::max(msg.gpu_utilization(), d.utilization));
    msg.set_temperature_celsius(std::max(msg.temperature_celsius(), d.temperature_celsius));
    msg.set_power_watts(std::max(msg.power_watts(), d.power_watts));
    const double ratio = d.memory_total_bytes == 0
                             ? 0.0
                             : static_cast<double>(d.memory_used_bytes) / static_cast<double>(d.memory_total_bytes);
    if (ratio > worst_ratio) {
      worst_ratio = ratio;
      msg.set_vram_used_bytes(d.memory_used_bytes);
      msg.set_vram_total_bytes(d.memory_total_bytes);
    }
    ecc_total += d.ecc_uncorrected_volatile;
  }
  msg.set_ecc_error_count(ecc_total);

  for (const gpu::SdcResultView& v : sdc) {
    auto* r = msg.add_sdc_results();
    r->set_gpu_uuid(v.run.gpu_uuid);
    r->set_test(v.run.test);
    r->set_run_id(v.run.run_id);
    r->set_started_at(FormatRfc3339(v.run.started_at));
    r->set_finished_at(FormatRfc3339(v.run.finished_at));
    r->set_verdict(ToProto(v.run.verdict));
    for (const auto& code : v.run.error_codes) r->add_error_codes(code);
    for (const auto& [code, n] : v.consecutive_failures_by_code) (*r->mutable_consecutive_failures_by_code())[code] = n;
    r->set_message(v.run.message);  // already sanitized by the scheduler sink
    r->set_source(v.run.source);
  }
  return msg;
}

void AttachArtifacts(aegis::v1::AgentTelemetry& msg, const std::vector<Artifact>& artifacts) {
  for (const Artifact& a : artifacts) {
    auto* pa = msg.add_artifacts();
    pa->set_kind(ToProto(a.kind));
    pa->set_gpu_uuid(a.gpu_uuid);
    pa->set_source(a.source);
    pa->set_summary(a.summary);
    pa->set_content(a.content);
    pa->set_content_sha256(a.content_sha256);
    pa->set_original_size_bytes(a.original_size_bytes);
    pa->set_truncated(a.truncated);
    for (const auto& [name, n] : a.redaction_counts) (*pa->mutable_redaction_counts())[name] = n;
  }
}

}  // namespace aegis

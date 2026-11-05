#pragma once

#include <string>
#include <vector>

#include "absl/time/time.h"
#include "aegis/v1/aegis.pb.h"
#include "artifacts/artifact_store.h"
#include "config/config.h"
#include "gpu/types.h"
#include "sdc/sdc_tracker.h"

namespace aegis {

class Pseudonymizer;

struct TelemetryIdentity {
  std::string worker_id;
  std::string node_id;
  DataSource data_source = DataSource::kSynthetic;
};

// Domain sample -> wire message. Keeps the legacy worker-level scalars (fields 3-8) filled with
// the worst case across GPUs for consumers that predate per-GPU telemetry.
aegis::v1::AgentTelemetry BuildTelemetry(const TelemetryIdentity& identity, const gpu::SystemInfo& system,
                                         const gpu::Sample& sample, absl::Time timestamp,
                                         const std::string& correlation_id, const std::vector<SdcResultView>& sdc,
                                         const Pseudonymizer& pseudonymizer);

void AttachArtifacts(aegis::v1::AgentTelemetry& msg, const std::vector<Artifact>& artifacts);

}  // namespace aegis

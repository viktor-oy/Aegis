#pragma once

#include <string>
#include <vector>

#include "absl/time/time.h"
#include "aegis/v1/aegis.pb.h"
#include "artifacts/artifact_store.h"
#include "config/config.h"
#include "gpu/types.h"

namespace aegis {

class Pseudonymizer;

struct TelemetryIdentity {
  std::string worker_id;
  std::string node_id;
  DataSource data_source = DataSource::kSynthetic;
};

// domain sample -> wire message; legacy scalars (fields 3-8) get the worst GPU's value
aegis::v1::AgentTelemetry BuildTelemetry(const TelemetryIdentity& identity, const gpu::SystemInfo& system,
                                         const gpu::Sample& sample, absl::Time timestamp,
                                         const std::string& correlation_id, const std::vector<gpu::SdcResultView>& sdc,
                                         const Pseudonymizer& pseudonymizer);

void AttachArtifacts(aegis::v1::AgentTelemetry& msg, const std::vector<Artifact>& artifacts);

}  // namespace aegis

#include "gpu/types.h"

namespace aegis::gpu {

std::string_view SdcVerdictName(SdcVerdict verdict) {
  switch (verdict) {
    case SdcVerdict::kPass:
      return "PASS";
    case SdcVerdict::kFail:
      return "FAIL";
    case SdcVerdict::kSkip:
      return "SKIP";
    case SdcVerdict::kWarn:
      return "WARN";
    case SdcVerdict::kError:
      return "ERROR";
    case SdcVerdict::kUnspecified:
      break;
  }
  return "UNSPECIFIED";
}

std::string_view ArtifactKindName(ArtifactKind kind) {
  switch (kind) {
    case ArtifactKind::kGpuStateDump:
      return "GPU_STATE_DUMP";
    case ArtifactKind::kXidLog:
      return "XID_LOG";
    case ArtifactKind::kSdcReport:
      return "SDC_REPORT";
    case ArtifactKind::kStacktrace:
      return "STACKTRACE";
  }
  return "UNSPECIFIED";
}

std::string_view HealthName(Health health) {
  switch (health) {
    case Health::kOk:
      return "OK";
    case Health::kDegraded:
      return "DEGRADED";
    case Health::kLost:
      return "LOST";
    case Health::kUnknown:
      break;
  }
  return "UNKNOWN";
}

}  // namespace aegis::gpu

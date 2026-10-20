#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "absl/time/time.h"

namespace aegis {

struct XidEvent {
  absl::Time at;
  uint32_t gpu_index = 0;
  std::string gpu_uuid;
  uint64_t code = 0;
  uint32_t gpu_instance_id = 0xFFFFFFFFU;  // MIG attribution, 0xFFFFFFFF when not attributable
  uint32_t compute_instance_id = 0xFFFFFFFFU;
};

// meaning of the XIDs that matter most for AI fleets, from NVIDIA's XID catalog
std::string_view XidDescription(uint64_t code);

// memory-integrity XIDs, supporting evidence for SDC on the CP
bool IsMemoryIntegrityXid(uint64_t code);

std::string RenderXidLog(const std::vector<XidEvent>& events);
std::string SummarizeXids(const std::vector<XidEvent>& events);

}  // namespace aegis

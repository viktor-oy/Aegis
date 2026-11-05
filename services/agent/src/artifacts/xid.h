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

// Human meaning of the XIDs that matter most in AI fleets. From NVIDIA's XID catalog; everything
// else is "see the XID catalog".
std::string_view XidDescription(uint64_t code);

// XIDs that point at memory integrity, i.e. corroborating evidence for SDC on the CP side.
bool IsMemoryIntegrityXid(uint64_t code);

std::string RenderXidLog(const std::vector<XidEvent>& events);
std::string SummarizeXids(const std::vector<XidEvent>& events);

}  // namespace aegis

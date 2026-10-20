#include "artifacts/xid.h"

#include <map>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "common/time.h"

namespace aegis {

std::string_view XidDescription(uint64_t code) {
  switch (code) {
    case 13:
      return "Graphics engine exception (often an application bug, e.g. out-of-range access)";
    case 31:
      return "GPU memory page fault (application or driver)";
    case 43:
      return "GPU stopped processing (the user application hit a fault)";
    case 45:
      return "Preemptive cleanup after a previous error";
    case 48:
      return "Double-bit ECC error (uncorrectable)";
    case 61:
      return "Internal micro-controller breakpoint/warning";
    case 62:
      return "Internal micro-controller halt";
    case 63:
      return "ECC page retirement or row remapping recorded";
    case 64:
      return "ECC page retirement or row remapping failure";
    case 68:
      return "NVDEC/video processor exception";
    case 74:
      return "NVLink error";
    case 79:
      return "GPU has fallen off the bus";
    case 92:
      return "High single-bit ECC error rate";
    case 94:
      return "Contained ECC error (the affected application was terminated)";
    case 95:
      return "Uncontained ECC error (all applications on the GPU are affected)";
    case 119:
      return "GSP RPC timeout";
    case 120:
      return "GSP error";
    case 999:
      return "Unknown XID (NVML could not decode it)";
    default:
      return "See the NVIDIA XID catalog";
  }
}

bool IsMemoryIntegrityXid(uint64_t code) {
  return code == 48 || code == 63 || code == 64 || code == 94 || code == 95;
}

std::string RenderXidLog(const std::vector<XidEvent>& events) {
  std::string out;
  for (const XidEvent& e : events) {
    absl::StrAppend(&out, FormatRfc3339(e.at), " GPU ", e.gpu_index, " ", e.gpu_uuid, " XID ", e.code, ": ",
                    XidDescription(e.code));
    if (e.gpu_instance_id != 0xFFFFFFFFU) {
      absl::StrAppend(&out, " (MIG gi=", e.gpu_instance_id, " ci=", e.compute_instance_id, ")");
    }
    out.push_back('\n');
  }
  return out;
}

std::string SummarizeXids(const std::vector<XidEvent>& events) {
  // "XID 79 x2 on GPU 0 (GPU has fallen off the bus)": counts per (gpu, code), most recent last.
  std::map<std::pair<uint32_t, uint64_t>, int> counts;
  for (const XidEvent& e : events) ++counts[{e.gpu_index, e.code}];
  std::vector<std::string> parts;
  parts.reserve(counts.size());
  for (const auto& [key, n] : counts) {
    parts.push_back(
        absl::StrCat("XID ", key.second, " x", n, " on GPU ", key.first, " (", XidDescription(key.second), ")"));
  }
  return absl::StrJoin(parts, "; ");
}

}  // namespace aegis

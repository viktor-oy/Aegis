#include "sdc/sdc_tracker.h"

#include <algorithm>

namespace aegis {

void SdcTracker::Record(gpu::SdcRunResult run) {
  std::lock_guard lock(mu_);
  SdcResultView& view = latest_[{run.gpu_uuid, run.test}];
  switch (run.verdict) {
    case gpu::SdcVerdict::kFail: {
      absl::btree_map<std::string, uint32_t> next;
      for (const std::string& code : run.error_codes) {
        if (next.contains(code)) continue;
        const auto it = view.consecutive_failures_by_code.find(code);
        next[code] = (it == view.consecutive_failures_by_code.end() ? 0U : it->second) + 1U;
      }
      view.consecutive_failures_by_code = std::move(next);
      break;
    }
    case gpu::SdcVerdict::kPass:
    case gpu::SdcVerdict::kWarn:
      view.consecutive_failures_by_code.clear();
      break;
    case gpu::SdcVerdict::kSkip:
    case gpu::SdcVerdict::kError:
    case gpu::SdcVerdict::kUnspecified:
      // The test didn't actually run (GPU busy, hostengine hiccup): no evidence either way, so
      // an ongoing streak is neither extended nor broken.
      break;
  }
  view.run = std::move(run);
}

std::vector<SdcResultView> SdcTracker::Latest() const {
  std::lock_guard lock(mu_);
  std::vector<SdcResultView> out;
  out.reserve(latest_.size());
  for (const auto& [key, view] : latest_) out.push_back(view);
  return out;
}

}  // namespace aegis

#pragma once

#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/btree_map.h"
#include "gpu/types.h"

namespace aegis {

struct SdcResultView {
  gpu::SdcRunResult run;
  // How many runs in a row each error code has failed. The CP's silent_data_corruption rule keys
  // off this ("reproduced N times") so it needs no state of its own and survives failover.
  absl::btree_map<std::string, uint32_t> consecutive_failures_by_code;
};

// Latest SDC result per (GPU, test) plus streak counters. Counting is measurement, not judgement:
// the agent never decides that an SDC happened.
class SdcTracker {
 public:
  void Record(gpu::SdcRunResult run);
  [[nodiscard]] std::vector<SdcResultView> Latest() const;

 private:
  mutable std::mutex mu_;
  std::map<std::pair<std::string, std::string>, SdcResultView> latest_;
};

}  // namespace aegis

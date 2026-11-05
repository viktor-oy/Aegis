#pragma once

#include <compare>
#include <string>
#include <string_view>

#include "absl/status/statusor.h"

namespace aegis {

// Strong ID types: a NodeId can't be passed where a WorkerId is expected by accident.
template <typename Tag>
class Id {
 public:
  Id() = default;
  explicit Id(std::string value) : value_(std::move(value)) {}
  [[nodiscard]] const std::string& str() const { return value_; }
  [[nodiscard]] bool empty() const { return value_.empty(); }
  auto operator<=>(const Id&) const = default;

 private:
  std::string value_;
};

using WorkerId = Id<struct WorkerIdTag>;
using NodeId = Id<struct NodeIdTag>;

// worker_id is the pod instance, "<namespace>--<pod>". Kubernetes names are DNS-1123, so this is
// lowercase alphanumerics, '-' and '.'. ':' and '/' are rejected outright: the CP builds etcd
// keys like aegis:cp:state:worker:<worker>:<failure> and splits them on ':'.
absl::StatusOr<WorkerId> ParseWorkerId(std::string_view value);
absl::StatusOr<NodeId> ParseNodeId(std::string_view value);

}  // namespace aegis

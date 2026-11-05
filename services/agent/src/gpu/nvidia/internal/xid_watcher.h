#pragma once

#include <chrono>
#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <stop_token>
#include <thread>
#include <vector>

#include "artifacts/xid.h"
#include "common/time.h"
#include "gpu/nvidia/internal/nvml_api.h"
#include "gpu/nvidia/internal/nvml_device.h"

namespace aegis::gpu::nvidia {

// Waits on an NVML event set for XID critical errors on every GPU, on its own thread.
// nvmlEventSetWait blocks, so it can't share the collector's loop.
//
// Under nvml-mock, XIDs are only delivered after "guarded" device calls; the collector's regular
// NVML queries take care of that, nothing special needed here.
class XidWatcher {
 public:
  XidWatcher(std::shared_ptr<const NvmlApi> api, std::vector<DeviceIdentity> devices, const Clock& clock);
  ~XidWatcher();
  XidWatcher(const XidWatcher&) = delete;
  XidWatcher& operator=(const XidWatcher&) = delete;

  // False when the driver (or mock) doesn't support XID events; the agent then simply has no
  // XID signal, which is reported in the state dump.
  [[nodiscard]] bool Start();
  void Stop();

  // XIDs per GPU uuid since the previous call. Feeds DeviceSample::xids.
  std::map<std::string, std::vector<uint32_t>> DrainNew();
  // Blocks until an XID for `gpu_uuid` is waiting to be drained, or `deadline`. True if one is.
  bool AwaitXid(const std::string& gpu_uuid, std::chrono::steady_clock::time_point deadline);
  // The last kHistory events, for the XID_LOG artifact.
  [[nodiscard]] std::vector<XidEvent> History() const;

  // Exposed for tests: what the thread does with one event.
  void Record(const nvmlEventData_t& data);

  static constexpr std::size_t kHistory = 64;

 private:
  void Loop(const std::stop_token& stop);

  std::shared_ptr<const NvmlApi> api_;
  std::vector<DeviceIdentity> devices_;
  const Clock& clock_;
  nvmlEventSet_t set_ = nullptr;
  mutable std::mutex mu_;
  std::condition_variable recorded_;
  std::deque<XidEvent> history_;
  std::map<std::string, std::vector<uint32_t>> pending_;
  std::jthread thread_;
};

}  // namespace aegis::gpu::nvidia

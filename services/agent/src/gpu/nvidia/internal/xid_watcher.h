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

// XID critical errors from an NVML event set, on its own thread (nvmlEventSetWait blocks).
// nvml-mock delivers XIDs after guarded device calls, which the collector's queries make.
class XidWatcher {
 public:
  XidWatcher(std::shared_ptr<const NvmlApi> api, std::vector<DeviceIdentity> devices, const Clock& clock);
  ~XidWatcher();
  XidWatcher(const XidWatcher&) = delete;
  XidWatcher& operator=(const XidWatcher&) = delete;

  // false without XID event support; the state dump says so
  [[nodiscard]] bool Start();
  void Stop();

  // XIDs per GPU uuid since the previous call. Feeds DeviceSample::xids.
  std::map<std::string, std::vector<uint32_t>> DrainNew();
  // true once an XID for `gpu_uuid` is waiting, false at `deadline`
  bool AwaitXid(const std::string& gpu_uuid, std::chrono::steady_clock::time_point deadline);
  // The last kHistory events, for the XID_LOG artifact.
  [[nodiscard]] std::vector<XidEvent> History() const;

  // exposed for tests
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

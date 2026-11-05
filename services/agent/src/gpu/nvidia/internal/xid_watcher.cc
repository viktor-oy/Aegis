#include "gpu/nvidia/internal/xid_watcher.h"

#include "concurrency/interruptible.h"
#include "log/log.h"

namespace aegis::gpu::nvidia {

XidWatcher::XidWatcher(std::shared_ptr<const NvmlApi> api, std::vector<DeviceIdentity> devices, const Clock& clock)
    : api_(std::move(api)), devices_(std::move(devices)), clock_(clock) {}

XidWatcher::~XidWatcher() {
  Stop();
}

bool XidWatcher::Start() {
  const NvmlApi& api = *api_;
  if (api.event_set_create == nullptr || api.register_events == nullptr || api.event_set_wait == nullptr) {
    return false;
  }
  if (api.event_set_create(&set_) != NVML_SUCCESS) return false;
  int registered = 0;
  for (const DeviceIdentity& d : devices_) {
    unsigned long long supported = 0;
    if (api.supported_event_types != nullptr && (api.supported_event_types(d.handle, &supported) != NVML_SUCCESS ||
                                                 (supported & nvmlEventTypeXidCriticalError) == 0)) {
      continue;
    }
    if (api.register_events(d.handle, nvmlEventTypeXidCriticalError, set_) == NVML_SUCCESS) ++registered;
  }
  if (registered == 0) {
    if (api.event_set_free != nullptr) api.event_set_free(set_);
    set_ = nullptr;
    return false;
  }
  thread_ = std::jthread([this](const std::stop_token& stop) { Loop(stop); });
  return true;
}

void XidWatcher::Stop() {
  if (thread_.joinable()) {
    thread_.request_stop();
    thread_.join();  // the wait below times out every second, so this is bounded
  }
  if (set_ != nullptr && api_->event_set_free != nullptr) api_->event_set_free(set_);
  set_ = nullptr;
}

void XidWatcher::Record(const nvmlEventData_t& data) {
  XidEvent e;
  e.at = clock_.Now();
  e.code = data.eventData;
  e.gpu_instance_id = data.gpuInstanceId;
  e.compute_instance_id = data.computeInstanceId;
  for (const DeviceIdentity& d : devices_) {
    if (d.handle == data.device) {
      e.gpu_index = d.index;
      e.gpu_uuid = d.uuid;
      break;
    }
  }
  log::Warn(
      "NVML", "XID", "XID critical error",
      {{"gpu_uuid", e.gpu_uuid}, {"xid", std::to_string(e.code)}, {"meaning", std::string(XidDescription(e.code))}});
  {
    std::lock_guard lock(mu_);
    pending_[e.gpu_uuid].push_back(static_cast<uint32_t>(e.code));
    history_.push_back(std::move(e));
    if (history_.size() > kHistory) history_.pop_front();
  }
  recorded_.notify_all();
}

bool XidWatcher::AwaitXid(const std::string& gpu_uuid, std::chrono::steady_clock::time_point deadline) {
  std::unique_lock lock(mu_);
  return recorded_.wait_until(lock, deadline, [&] { return pending_.contains(gpu_uuid); });
}

void XidWatcher::Loop(const std::stop_token& stop) {
  bool lost_reported = false;
  while (!stop.stop_requested()) {
    nvmlEventData_t data{};
    const nvmlReturn_t r = api_->event_set_wait(set_, &data, 1000);
    if (r == NVML_SUCCESS) {
      if ((data.eventType & nvmlEventTypeXidCriticalError) != 0) Record(data);
    } else if (r == NVML_ERROR_TIMEOUT) {
      lost_reported = false;
    } else if (r == NVML_ERROR_GPU_IS_LOST) {
      // One GPU in the set is gone. Every wait now fails like this (driver and nvml-mock alike), but
      // the set still hands out the XID that explains the loss, typically right after this error.
      // Backing off for seconds here made XID 79 miss the sample the CP raises gpu_lost from.
      if (!lost_reported) {
        log::Warn("NVML", "XID_WAIT_GPU_LOST", "a GPU in the XID event set is lost; still listening", {});
        lost_reported = true;
      }
      InterruptibleSleep(stop, std::chrono::milliseconds(200));
    } else {
      // Don't spin on a broken event set; the collector will notice a lost GPU on its own.
      log::Warn("NVML", "XID_WAIT_ERROR", "nvmlEventSetWait failed", {{"error", api_->Error(r)}});
      InterruptibleSleep(stop, std::chrono::seconds(5));
    }
  }
}

std::map<std::string, std::vector<uint32_t>> XidWatcher::DrainNew() {
  std::lock_guard lock(mu_);
  return std::exchange(pending_, {});
}

std::vector<XidEvent> XidWatcher::History() const {
  std::lock_guard lock(mu_);
  return {history_.begin(), history_.end()};
}

}  // namespace aegis::gpu::nvidia

#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <stop_token>

namespace aegis {

// Multi-producer/multi-consumer queue with a hard capacity. When full, Push drops the *oldest*
// element: for telemetry a fresh sample is worth more than a stale one, and the CP would drop
// out-of-order samples anyway. Drops are counted so /ready can surface back-pressure.
template <typename T>
class BoundedQueue {
 public:
  explicit BoundedQueue(std::size_t capacity) : capacity_(capacity == 0 ? 1 : capacity) {}

  // Returns false if something had to be dropped to make room.
  bool Push(T value) {
    bool dropped = false;
    {
      std::lock_guard lock(mu_);
      if (items_.size() >= capacity_) {
        items_.pop_front();
        ++dropped_;
        dropped = true;
      }
      items_.push_back(std::move(value));
    }
    cv_.notify_one();
    return !dropped;
  }

  // Waits up to `timeout` for an element; nullopt on timeout or when `stop` is requested.
  std::optional<T> PopFor(std::chrono::milliseconds timeout, const std::stop_token& stop) {
    std::unique_lock lock(mu_);
    if (!cv_.wait_for(lock, stop, timeout, [&] { return !items_.empty(); })) return std::nullopt;
    T value = std::move(items_.front());
    items_.pop_front();
    return value;
  }

  std::optional<T> TryPop() {
    std::lock_guard lock(mu_);
    if (items_.empty()) return std::nullopt;
    T value = std::move(items_.front());
    items_.pop_front();
    return value;
  }

  [[nodiscard]] std::size_t size() const {
    std::lock_guard lock(mu_);
    return items_.size();
  }
  [[nodiscard]] uint64_t dropped() const {
    std::lock_guard lock(mu_);
    return dropped_;
  }
  [[nodiscard]] std::size_t capacity() const { return capacity_; }

 private:
  const std::size_t capacity_;
  mutable std::mutex mu_;
  std::condition_variable_any cv_;
  std::deque<T> items_;
  uint64_t dropped_ = 0;
};

}  // namespace aegis

#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <stop_token>

namespace aegis {

// Sleep that wakes up as soon as stop is requested. Returns false if it was interrupted.
template <typename Rep, typename Period>
bool InterruptibleSleep(const std::stop_token& stop, std::chrono::duration<Rep, Period> d) {
  std::mutex mu;
  std::condition_variable_any cv;
  std::unique_lock lock(mu);
  return !cv.wait_for(lock, stop, d, [] { return false; }) && !stop.stop_requested();
}

}  // namespace aegis

#include "concurrency/bounded_queue.h"

#include <atomic>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

namespace aegis {
namespace {

TEST(BoundedQueue, DropsOldestWhenFull) {
  BoundedQueue<int> q(2);
  EXPECT_TRUE(q.Push(1));
  EXPECT_TRUE(q.Push(2));
  EXPECT_FALSE(q.Push(3));
  EXPECT_EQ(q.dropped(), 1U);
  EXPECT_EQ(q.TryPop(), 2);
  EXPECT_EQ(q.TryPop(), 3);
  EXPECT_EQ(q.TryPop(), std::nullopt);
}

TEST(BoundedQueue, PopForTimesOutAndHonoursStop) {
  BoundedQueue<int> q(4);
  std::stop_source src;
  EXPECT_EQ(q.PopFor(std::chrono::milliseconds(10), src.get_token()), std::nullopt);
  std::jthread stopper([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    src.request_stop();
  });
  const auto start = std::chrono::steady_clock::now();
  EXPECT_EQ(q.PopFor(std::chrono::seconds(10), src.get_token()), std::nullopt);
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(5));
}

// Run under the tsan preset: producers and consumers hammering the queue at once.
TEST(BoundedQueue, ConcurrentProducersAndConsumers) {
  BoundedQueue<int> q(64);
  std::atomic<int> consumed{0};
  std::stop_source stop;
  std::vector<std::jthread> consumers;
  consumers.reserve(3);
  for (int c = 0; c < 3; ++c) {
    consumers.emplace_back([&] {
      while (!stop.stop_requested() || q.size() > 0) {
        if (q.PopFor(std::chrono::milliseconds(1), stop.get_token())) ++consumed;
      }
    });
  }
  {
    std::vector<std::jthread> producers;
    producers.reserve(4);
    for (int p = 0; p < 4; ++p) {
      producers.emplace_back([&q] {
        for (int i = 0; i < 2000; ++i) q.Push(i);
      });
    }
  }
  while (q.size() > 0) std::this_thread::yield();
  stop.request_stop();
  consumers.clear();
  EXPECT_EQ(static_cast<uint64_t>(consumed.load()) + q.dropped(), 8000U);
}

}  // namespace
}  // namespace aegis

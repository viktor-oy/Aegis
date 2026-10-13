#include <benchmark/benchmark.h>

#include "concurrency/bounded_queue.h"

namespace {

void BM_QueuePushPop(benchmark::State& state) {
  aegis::BoundedQueue<int> q(1024);
  for (auto _ : state) {
    q.Push(1);
    benchmark::DoNotOptimize(q.TryPop());
  }
}
BENCHMARK(BM_QueuePushPop);

void BM_QueueContended(benchmark::State& state) {
  static aegis::BoundedQueue<int> q(1024);
  for (auto _ : state) {
    if (state.thread_index() % 2 == 0) {
      q.Push(1);
    } else {
      benchmark::DoNotOptimize(q.TryPop());
    }
  }
}
BENCHMARK(BM_QueueContended)->Threads(2)->Threads(8);

}  // namespace

#include "transport/stream_client.h"

#include <atomic>
#include <deque>
#include <mutex>
#include <thread>

#include <gtest/gtest.h>

#include "aegis/v1/aegis.grpc.pb.h"
#include "grpcpp/grpcpp.h"
#include "sanitize/sanitizer.h"

namespace aegis {
namespace {

// In-process control plane. Records what it got, answers "accepted" unless told otherwise.
class FakeControlPlane final : public aegis::v1::ControlPlaneTelemetry::Service {
 public:
  grpc::Status StreamTelemetry(
      grpc::ServerContext* ctx,
      grpc::ServerReaderWriter<aegis::v1::ControlPlaneDirective, aegis::v1::AgentTelemetry>* stream) override {
    ++connections;
    aegis::v1::AgentTelemetry msg;
    while (stream->Read(&msg)) {
      {
        std::lock_guard lock(mu);
        received.push_back(msg);
      }
      aegis::v1::ControlPlaneDirective d;
      std::string redirect;
      {
        std::lock_guard lock(mu);
        if (!redirects.empty()) {
          redirect = redirects.front();
          redirects.pop_front();
        }
      }
      if (!redirect.empty()) {
        d.set_directive_type("redirect");
        d.set_owner_hint(redirect);
      } else {
        d.set_directive_type("accepted");
      }
      d.set_correlation_id(msg.correlation_id());
      if (!stream->Write(d) || ctx->IsCancelled()) break;
    }
    return grpc::Status::OK;
  }
  std::vector<aegis::v1::AgentTelemetry> Received() {
    std::lock_guard lock(mu);
    return received;
  }
  std::atomic<int> connections{0};
  std::mutex mu;
  std::vector<aegis::v1::AgentTelemetry> received;
  std::deque<std::string> redirects;
};

struct Server {
  explicit Server(FakeControlPlane* svc) {
    grpc::ServerBuilder b;
    b.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    b.RegisterService(svc);
    server = b.BuildAndStart();
  }
  ~Server() { server->Shutdown(std::chrono::system_clock::now() + std::chrono::milliseconds(200)); }
  [[nodiscard]] std::string target() const { return "127.0.0.1:" + std::to_string(port); }
  int port = 0;
  std::unique_ptr<grpc::Server> server;
};

template <typename Pred>
bool Eventually(Pred p, std::chrono::milliseconds limit = std::chrono::milliseconds(5000)) {
  const auto end = std::chrono::steady_clock::now() + limit;
  while (std::chrono::steady_clock::now() < end) {
    if (p()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return p();
}

aegis::v1::AgentTelemetry Sample(int n) {
  aegis::v1::AgentTelemetry m;
  m.set_worker_id("ns--pod");
  m.set_correlation_id("c-" + std::to_string(n));
  return m;
}

class StreamClientTest : public ::testing::Test {
 protected:
  StreamClientTest()
      : sanitizer_(*Sanitizer::Create()),
        artifacts_(*sanitizer_, ArtifactLimits{}),
        health_(SystemClock::Instance()),
        beat_(health_.RegisterBeat("stream", absl::Seconds(10))),
        queue_(16) {}

  std::unique_ptr<StreamClient> Make(std::vector<std::string> targets) {
    return std::make_unique<StreamClient>(
        StreamOptions{absl::Seconds(2), absl::Seconds(2)},
        ControlPlaneDiscovery(std::move(targets), FullJitterBackoff(absl::Milliseconds(10), absl::Milliseconds(50), 1)),
        queue_, artifacts_, beat_, SystemClock::Instance(), [] {
          aegis::v1::AgentTelemetry m = Sample(999);
          m.set_lifecycle(aegis::v1::LIFECYCLE_SHUTTING_DOWN);
          return m;
        });
  }

  std::unique_ptr<Sanitizer> sanitizer_;
  ArtifactStore artifacts_;
  HealthRegistry health_;
  HealthRegistry::Beat& beat_;
  BoundedQueue<aegis::v1::AgentTelemetry> queue_;
};

TEST_F(StreamClientTest, StreamsQueuedSamplesAndAttachesArtifactsOnce) {
  FakeControlPlane cp;
  Server server(&cp);
  artifacts_.Put({gpu::ArtifactKind::kGpuStateDump, "GPU-1", "nvml", "{\"ecc\":0}", "GPU 0: no anomalies"});
  auto client = Make({server.target()});
  std::jthread t([&](const std::stop_token& s) { client->Run(s); });
  for (int i = 0; i < 3; ++i) queue_.Push(Sample(i));
  ASSERT_TRUE(Eventually([&] { return cp.Received().size() >= 3; }));
  const auto got = cp.Received();
  EXPECT_EQ(got[0].artifacts_size(), 1);  // first message on the stream carries the artifact
  EXPECT_EQ(got[1].artifacts_size(), 0);  // and it isn't resent while unchanged
  EXPECT_TRUE(Eventually([&] { return client->status().connected; }));
  EXPECT_GT(client->status().last_accepted, absl::InfinitePast());

  // Graceful stop: the CP hears SHUTTING_DOWN and acks it.
  t.request_stop();
  t.join();
  const auto all = cp.Received();
  EXPECT_EQ(all.back().lifecycle(), aegis::v1::LIFECYCLE_SHUTTING_DOWN);
  EXPECT_TRUE(client->status().shutdown_acked);
}

TEST_F(StreamClientTest, FollowsRedirectAndResendsArtifactsToTheNewOwner) {
  FakeControlPlane owner;
  Server owner_server(&owner);
  FakeControlPlane bootstrap;
  bootstrap.redirects.push_back(owner_server.target());
  Server bootstrap_server(&bootstrap);
  artifacts_.Put({gpu::ArtifactKind::kGpuStateDump, "GPU-1", "nvml", "{\"ecc\":0}", "x"});

  auto client = Make({bootstrap_server.target()});
  std::jthread t([&](const std::stop_token& s) { client->Run(s); });
  queue_.Push(Sample(1));
  ASSERT_TRUE(Eventually([&] { return bootstrap.Received().size() == 1; }));
  // Pushed while the client may still be tearing down the redirected stream: it must reach the
  // owner anyway (carried over, not dropped).
  queue_.Push(Sample(2));
  ASSERT_TRUE(Eventually([&] { return !owner.Received().empty(); }));
  EXPECT_EQ(owner.Received().front().correlation_id(), "c-2");
  EXPECT_EQ(owner.Received().front().artifacts_size(), 1);  // new owner gets the artifact too
  EXPECT_EQ(client->status().redirects, 1U);
  EXPECT_EQ(client->status().target, owner_server.target());
}

TEST_F(StreamClientTest, BacksOffWhenNoControlPlaneIsReachableAndStopsPromptly) {
  auto client = Make({"127.0.0.1:1"});  // nothing listens on port 1
  std::jthread t([&](const std::stop_token& s) { client->Run(s); });
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  EXPECT_FALSE(client->status().connected);
  const auto start = std::chrono::steady_clock::now();
  t.request_stop();
  t.join();
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(4));
}

}  // namespace
}  // namespace aegis

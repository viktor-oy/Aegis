#include "transport/stream_client.h"

#include <condition_variable>
#include <thread>
#include <utility>

#include "absl/strings/str_cat.h"
#include "aegis/v1/aegis.grpc.pb.h"
#include "concurrency/interruptible.h"
#include "grpcpp/grpcpp.h"
#include "log/log.h"
#include "transport/telemetry_mapper.h"

namespace aegis {

StreamClient::StreamClient(StreamOptions options, ControlPlaneDiscovery discovery,
                           BoundedQueue<aegis::v1::AgentTelemetry>& queue, const ArtifactStore& artifacts,
                           HealthRegistry::Beat& beat, const Clock& clock, FinalMessage final_message)
    : options_(options),
      discovery_(std::move(discovery)),
      queue_(queue),
      artifacts_(artifacts),
      beat_(beat),
      clock_(clock),
      final_message_(std::move(final_message)) {}

StreamStatus StreamClient::status() const {
  std::lock_guard lock(status_mu_);
  return status_;
}

void StreamClient::SetConnected(bool connected, const std::string& target) {
  std::lock_guard lock(status_mu_);
  status_.connected = connected;
  status_.target = target;
  if (connected) ++status_.streams_opened;
}

void StreamClient::Run(const std::stop_token& stop) {
  while (!stop.stop_requested()) {
    beat_.Tick();
    const std::string target = discovery_.NextTarget();
    switch (RunStream(target, stop)) {
      case End::kStopping:
        return;
      case End::kRedirect:
      case End::kClosed:
        continue;
      case End::kFailed: {
        const absl::Duration sleep = discovery_.OwnerFailed();
        log::Warn("GRPC_CLIENT", "BACKOFF", "control plane unavailable, backing off",
                  {{"target", target}, {"sleep", absl::FormatDuration(sleep)}});
        beat_.Tick();
        InterruptibleSleep(stop, absl::ToChronoMilliseconds(sleep));
        break;
      }
    }
  }
}

StreamClient::End StreamClient::RunStream(const std::string& target, const std::stop_token& stop) {
  auto channel = grpc::CreateChannel(target, grpc::InsecureChannelCredentials());
  const auto deadline = std::chrono::system_clock::now() + absl::ToChronoMilliseconds(options_.connect_timeout);
  if (!channel->WaitForConnected(deadline)) {
    log::Warn("GRPC_CLIENT", "CONNECT_TIMEOUT", "could not connect to control plane", {{"target", target}});
    return End::kFailed;
  }
  beat_.Tick();

  auto stub = aegis::v1::ControlPlaneTelemetry::NewStub(channel);
  grpc::ClientContext ctx;
  auto stream = stub->StreamTelemetry(&ctx);
  SetConnected(true, target);
  log::Info("GRPC_CLIENT", "STREAM_OPEN", "telemetry stream opened", {{"target", target}});

  std::atomic<bool> reader_done{false};
  std::atomic<bool> redirected{false};
  std::mutex ack_mu;
  std::condition_variable ack_cv;
  bool final_sent = false;
  bool final_acked = false;

  // Reader: runs until the stream ends (server close, cancel, error).
  std::jthread reader([&] {
    aegis::v1::ControlPlaneDirective d;
    while (stream->Read(&d)) {
      if (d.directive_type() == "redirect" && !d.owner_hint().empty()) {
        log::Info("GRPC_CLIENT", "REDIRECT", "control plane says another replica owns this worker",
                  {{"from", target}, {"to", d.owner_hint()}});
        discovery_.Redirect(d.owner_hint());
        redirected = true;
        {
          std::lock_guard lock(status_mu_);
          ++status_.redirects;
        }
        ctx.TryCancel();
        break;
      }
      if (d.directive_type() == "accepted") {
        discovery_.Accept(target);
        std::lock_guard lock(ack_mu);
        {
          std::lock_guard slock(status_mu_);
          status_.last_accepted = clock_.Now();
        }
        if (final_sent) {
          final_acked = true;
          ack_cv.notify_all();
        }
      }
    }
    reader_done = true;
    ack_cv.notify_all();
  });

  ArtifactSendTracker sent;  // fresh per stream: a new owner gets every artifact once
  bool stopping = false;
  while (!reader_done) {
    beat_.Tick();
    if (stop.stop_requested()) {
      stopping = true;
      aegis::v1::AgentTelemetry last = final_message_();
      AttachArtifacts(last, sent.Pick(artifacts_.Snapshot(), artifacts_.limits().per_message_bytes));
      {
        std::lock_guard lock(ack_mu);
        final_sent = true;
      }
      if (stream->Write(last)) {
        std::unique_lock lock(ack_mu);
        ack_cv.wait_for(lock, absl::ToChronoMilliseconds(options_.shutdown_ack_timeout),
                        [&] { return final_acked || reader_done.load(); });
      }
      break;
    }
    std::optional<aegis::v1::AgentTelemetry> msg = std::exchange(carry_, std::nullopt);
    if (!msg) msg = queue_.PopFor(std::chrono::milliseconds(100), stop);
    if (!msg) continue;
    msg->clear_artifacts();  // re-picked per stream; a carried sample may hold the old stream's set
    AttachArtifacts(*msg, sent.Pick(artifacts_.Snapshot(), artifacts_.limits().per_message_bytes));
    if (!stream->Write(*msg)) {
      carry_ = std::move(msg);  // the stream is gone; Finish() below tells us why
      break;
    }
    std::lock_guard lock(status_mu_);
    ++status_.messages_sent;
  }

  stream->WritesDone();
  // Unblocks Read() if the server is still holding the stream open.
  ctx.TryCancel();
  reader.join();
  const grpc::Status st = stream->Finish();
  SetConnected(false, target);
  {
    std::lock_guard lock(status_mu_);
    status_.shutdown_acked = final_acked;
  }

  if (stopping) {
    log::Info("GRPC_CLIENT", "STREAM_CLOSED", "sent SHUTTING_DOWN to control plane",
              {{"target", target}, {"acked", final_acked ? "true" : "false"}});
    return End::kStopping;
  }
  if (redirected) return End::kRedirect;
  // Our own TryCancel shows up as CANCELLED; the server ending the call cleanly is OK.
  if (st.ok() || st.error_code() == grpc::StatusCode::CANCELLED) {
    log::Info("GRPC_CLIENT", "STREAM_CLOSED", "control plane closed the stream", {{"target", target}});
    return End::kClosed;
  }
  log::Warn(
      "GRPC_CLIENT", "STREAM_ERROR", "telemetry stream failed",
      {{"target", target}, {"code", absl::StrCat(static_cast<int>(st.error_code()))}, {"error", st.error_message()}});
  return End::kFailed;
}

}  // namespace aegis

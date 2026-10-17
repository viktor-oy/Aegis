#include "artifacts/artifact_store.h"

#include <gtest/gtest.h>

#include "absl/strings/match.h"

namespace aegis {
namespace {

class ArtifactStoreTest : public ::testing::Test {
 protected:
  void SetUp() override { sanitizer_ = *Sanitizer::Create(); }
  std::unique_ptr<Sanitizer> sanitizer_;
};

gpu::RawArtifact Dump(std::string content, std::string gpu = "GPU-1") {
  return {gpu::ArtifactKind::kGpuStateDump, std::move(gpu), "nvml", std::move(content), "GPU 0: no anomalies"};
}

TEST_F(ArtifactStoreTest, OnlyChangesWhenSanitizedContentChanges) {
  ArtifactStore store(*sanitizer_, {});
  EXPECT_TRUE(store.Put(Dump("{\"ecc\":0}")));
  EXPECT_FALSE(store.Put(Dump("{\"ecc\":0}")));
  EXPECT_TRUE(store.Put(Dump("{\"ecc\":1}")));
  EXPECT_EQ(store.Snapshot().size(), 1U);
  EXPECT_TRUE(store.Put(Dump("{\"ecc\":1}", "GPU-2")));
  EXPECT_EQ(store.Snapshot().size(), 2U);
}

TEST_F(ArtifactStoreTest, SanitizesSummarizesAndCaps) {
  ArtifactLimits limits;
  limits.content_bytes = 64;
  ArtifactStore store(*sanitizer_, limits);
  store.Put({gpu::ArtifactKind::kStacktrace, "GPU-1", "app",
             "RuntimeError: boom for alice@example.com\n" + std::string(200, 'x'), ""});
  const Artifact a = store.Snapshot().front();
  EXPECT_TRUE(a.truncated);
  EXPECT_LE(a.content.size(), 64U + 12U);
  EXPECT_FALSE(absl::StrContains(a.content, "alice@example.com"));
  EXPECT_TRUE(absl::StrContains(a.summary, "RuntimeError: boom for [REDACTED:email]"));
  EXPECT_EQ(a.redaction_counts.at("email"), 1U);
  EXPECT_EQ(a.content_sha256.size(), 64U);
}

TEST_F(ArtifactStoreTest, ProducerSummaryIsSanitizedToo) {
  ArtifactStore store(*sanitizer_, {});
  store.Put({gpu::ArtifactKind::kSdcReport, "GPU-1", "dcgm", "{}", "failed on host 10.1.2.3"});
  EXPECT_EQ(store.Snapshot().front().summary, "failed on host [REDACTED:ipv4]");
}

TEST_F(ArtifactStoreTest, SendTrackerSendsEachVersionOncePerStream) {
  ArtifactStore store(*sanitizer_, {});
  store.Put(Dump("v1"));
  ArtifactSendTracker sent;
  EXPECT_EQ(sent.Pick(store.Snapshot(), 1 << 20).size(), 1U);
  EXPECT_TRUE(sent.Pick(store.Snapshot(), 1 << 20).empty());
  store.Put(Dump("v2"));
  EXPECT_EQ(sent.Pick(store.Snapshot(), 1 << 20).size(), 1U);
  // A new stream (reconnect / redirect to another CP) gets everything again.
  sent.Reset();
  EXPECT_EQ(sent.Pick(store.Snapshot(), 1 << 20).size(), 1U);
}

TEST_F(ArtifactStoreTest, SendTrackerRespectsBudgetButNeverStarves) {
  ArtifactStore store(*sanitizer_, {});
  store.Put(Dump(std::string(1000, 'a'), "GPU-1"));
  store.Put(Dump(std::string(1000, 'b'), "GPU-2"));
  ArtifactSendTracker sent;
  // Budget smaller than one artifact: still sends one, defers the other to the next message.
  EXPECT_EQ(sent.Pick(store.Snapshot(), 10).size(), 1U);
  EXPECT_EQ(sent.Pick(store.Snapshot(), 10).size(), 1U);
  EXPECT_TRUE(sent.Pick(store.Snapshot(), 10).empty());
}

}  // namespace
}  // namespace aegis

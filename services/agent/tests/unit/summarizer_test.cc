#include "artifacts/summarizer.h"

#include <gtest/gtest.h>

#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"

namespace aegis {
namespace {

TEST(SummarizeStacktrace, KeepsErrorsAndCollapsesRecursion) {
  std::string trace = "Traceback (most recent call last):\n";
  for (int i = 0; i < 50; ++i) absl::StrAppend(&trace, "  File \"model.py\", line 10, in forward\n");
  absl::StrAppend(&trace, "RuntimeError: CUDA error: an illegal memory access was encountered\n");
  const std::string s = SummarizeStacktrace(trace, 2048);
  EXPECT_TRUE(absl::StrContains(s, "Traceback"));
  EXPECT_TRUE(absl::StrContains(s, "RuntimeError: CUDA error"));
  EXPECT_TRUE(absl::StrContains(s, "repeated 49 more times"));
  EXPECT_LT(s.size(), 400U);
}

TEST(SummarizeStacktrace, CapsFramesAndBudget) {
  std::string trace = "Segmentation fault (core dumped)\n";
  for (int i = 0; i < 40; ++i) absl::StrAppend(&trace, "#", i, " 0x7f00 in fn", i, " () at x.cc:", i, "\n");
  const std::string s = SummarizeStacktrace(trace, 2048);
  EXPECT_TRUE(absl::StrContains(s, "#7 "));
  EXPECT_FALSE(absl::StrContains(s, "#8 "));
  EXPECT_TRUE(absl::StrContains(s, "32 more frames"));
  EXPECT_LE(SummarizeStacktrace(trace, 64).size(), 64U);
}

TEST(SummarizeText, PlainTextFallsBackToHead) {
  EXPECT_EQ(SummarizeText("short", 100), "short");
  const std::string s = SummarizeText(std::string(500, 'x'), 100);
  EXPECT_EQ(s.size(), 100U);
  EXPECT_TRUE(s.ends_with("\n..."));
}

TEST(TruncateUtf8, NeverSplitsACodePoint) {
  EXPECT_EQ(TruncateUtf8("ab\xE2\x82\xAC", 4), "ab");  // the euro sign is 3 bytes
  EXPECT_EQ(TruncateUtf8("abc", 10), "abc");
}

}  // namespace
}  // namespace aegis

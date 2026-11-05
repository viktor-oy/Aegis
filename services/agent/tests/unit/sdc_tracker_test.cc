#include "sdc/sdc_tracker.h"

#include <gtest/gtest.h>

namespace aegis {
namespace {

gpu::SdcRunResult Result(gpu::SdcVerdict v, std::vector<std::string> codes = {}) {
  gpu::SdcRunResult r;
  r.gpu_uuid = "GPU-1";
  r.test = "diagnostic";
  r.verdict = v;
  r.error_codes = std::move(codes);
  return r;
}

TEST(SdcTracker, CountsConsecutiveFailuresPerCode) {
  SdcTracker t;
  t.Record(Result(gpu::SdcVerdict::kFail, {"DCGM_FR_FAULTY_MEMORY"}));
  t.Record(Result(gpu::SdcVerdict::kFail, {"DCGM_FR_FAULTY_MEMORY", "DCGM_FR_XID_ERROR"}));
  auto v = t.Latest().front();
  EXPECT_EQ(v.consecutive_failures_by_code.at("DCGM_FR_FAULTY_MEMORY"), 2U);
  EXPECT_EQ(v.consecutive_failures_by_code.at("DCGM_FR_XID_ERROR"), 1U);
  // A failure without the code breaks that code's streak.
  t.Record(Result(gpu::SdcVerdict::kFail, {"DCGM_FR_XID_ERROR"}));
  v = t.Latest().front();
  EXPECT_FALSE(v.consecutive_failures_by_code.contains("DCGM_FR_FAULTY_MEMORY"));
  EXPECT_EQ(v.consecutive_failures_by_code.at("DCGM_FR_XID_ERROR"), 2U);
}

TEST(SdcTracker, PassClearsButSkipOrErrorIsNoEvidence) {
  SdcTracker t;
  t.Record(Result(gpu::SdcVerdict::kFail, {"DCGM_FR_NAN_VALUE"}));
  t.Record(Result(gpu::SdcVerdict::kSkip));
  t.Record(Result(gpu::SdcVerdict::kError));
  EXPECT_EQ(t.Latest().front().consecutive_failures_by_code.at("DCGM_FR_NAN_VALUE"), 1U);
  EXPECT_EQ(t.Latest().front().run.verdict, gpu::SdcVerdict::kError);
  t.Record(Result(gpu::SdcVerdict::kPass));
  EXPECT_TRUE(t.Latest().front().consecutive_failures_by_code.empty());
}

TEST(SdcTracker, DuplicateCodesInOneRunCountOnce) {
  SdcTracker t;
  t.Record(Result(gpu::SdcVerdict::kFail, {"DCGM_FR_FAULTY_MEMORY", "DCGM_FR_FAULTY_MEMORY"}));
  EXPECT_EQ(t.Latest().front().consecutive_failures_by_code.at("DCGM_FR_FAULTY_MEMORY"), 1U);
}

}  // namespace
}  // namespace aegis

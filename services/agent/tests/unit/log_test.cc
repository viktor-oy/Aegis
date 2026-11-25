#include "log/log.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <string>

#include "common/json.h"

namespace aegis::log {
namespace {

class LogTest : public ::testing::Test {
 protected:
  void TearDown() override { Configure({}); }
};

std::string LogListening() {
  testing::internal::CaptureStdout();
  Info("API", "LISTENING", "admin API listening", {{"bind", "0.0.0.0"}, {"port", 8080}, {"acked", true}});
  return testing::internal::GetCapturedStdout();
}

TEST_F(LogTest, JsonKeepsFieldTypes) {
  Configure({.json = true, .instance_id = "ns--pod"});
  const Json j = Json::parse(LogListening());
  EXPECT_EQ(j.at("component"), "API");
  EXPECT_EQ(j.at("event"), "LISTENING");
  EXPECT_EQ(j.at("instance_id"), "ns--pod");
  EXPECT_EQ(j.at("bind"), "0.0.0.0");
  EXPECT_TRUE(j.at("port").is_number_integer());
  EXPECT_EQ(j.at("port"), 8080);
  EXPECT_TRUE(j.at("acked").is_boolean());
}

TEST_F(LogTest, TextQuotesEveryValueLikePylogger) {
  Configure({.instance_id = "ns--pod"});
  EXPECT_THAT(LogListening(), testing::HasSubstr(" [INFO ] [ns--pod] [API            ] [LISTENING      ] | "
                                                 "msg=\"admin API listening\" bind=\"0.0.0.0\" port=\"8080\" "
                                                 "acked=\"true\"\n"));
}

}  // namespace
}  // namespace aegis::log

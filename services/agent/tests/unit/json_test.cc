#include "common/json.h"

#include <cmath>
#include <limits>

#include <gtest/gtest.h>

namespace aegis {
namespace {

TEST(Json, BadUtf8IsReplacedNotThrown) {
  EXPECT_EQ(Dump(Json{{"s", std::string("a\xff")}}), "{\"s\":\"a\xef\xbf\xbd\"}");
}

TEST(Json, NonFiniteNumbersBecomeNull) {
  EXPECT_EQ(Dump(Json::array({std::numeric_limits<double>::infinity(), std::nan("")})), "[null,null]");
}

TEST(Json, KeepsInsertionOrderWhenPretty) {
  const Json j = {{"b", 1}, {"a", Json::array({"x"})}};
  EXPECT_EQ(Dump(j, /*pretty=*/true), "{\n  \"b\": 1,\n  \"a\": [\n    \"x\"\n  ]\n}");
}

}  // namespace
}  // namespace aegis

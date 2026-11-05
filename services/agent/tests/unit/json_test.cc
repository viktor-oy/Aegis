#include "common/json.h"

#include <cmath>
#include <limits>

#include <gtest/gtest.h>

namespace aegis {
namespace {

TEST(JsonWriter, EscapesControlCharactersAndQuotes) {
  EXPECT_EQ(JsonEscaped("a\"b\\c\n\t\x01"), R"("a\"b\\c\n\t\u0001")");
  EXPECT_EQ(JsonEscaped("ünïcode"), "\"ünïcode\"");
}

TEST(JsonWriter, NestedContainersAndTypes) {
  JsonWriter w;
  w.BeginObject()
      .Field("s", "x")
      .Field("i", -3)
      .Field("u", uint64_t{18446744073709551615ULL})
      .Field("b", true)
      .Field("d", 0.5)
      .Key("arr")
      .BeginArray()
      .Int(1)
      .BeginObject()
      .EndObject()
      .EndArray()
      .Key("n")
      .Null()
      .EndObject();
  EXPECT_EQ(w.str(), R"({"s":"x","i":-3,"u":18446744073709551615,"b":true,"d":0.5,"arr":[1,{}],"n":null})");
}

TEST(JsonWriter, NonFiniteNumbersBecomeNull) {
  JsonWriter w;
  w.BeginArray().Number(std::numeric_limits<double>::infinity()).Number(std::nan("")).EndArray();
  EXPECT_EQ(w.str(), "[null,null]");
}

TEST(JsonWriter, PrettyPrintIsStableAndIndented) {
  JsonWriter w(/*pretty=*/true);
  w.BeginObject().Field("a", 1).Key("b").BeginArray().String("x").EndArray().EndObject();
  EXPECT_EQ(w.str(), "{\n  \"a\": 1,\n  \"b\": [\n    \"x\"\n  ]\n}");
}

}  // namespace
}  // namespace aegis

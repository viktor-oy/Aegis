#include "sanitize/sanitizer.h"

#include <fstream>
#include <sstream>

#include <gtest/gtest.h>

#include "google/protobuf/struct.pb.h"
#include "google/protobuf/util/json_util.h"

namespace aegis {
namespace {

class SanitizerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto s = Sanitizer::Create();
    ASSERT_TRUE(s.ok()) << s.status();
    sanitizer_ = *std::move(s);
  }
  std::unique_ptr<Sanitizer> sanitizer_;
};

// contracts/redaction/vectors.json is shared with the composer's Python tests. If one engine
// diverges from the other (RE2 vs Python re), this is where it shows up.
TEST_F(SanitizerTest, SharedGoldenVectors) {
  std::ifstream in(AEGIS_REDACTION_VECTORS);
  ASSERT_TRUE(in) << "missing " << AEGIS_REDACTION_VECTORS;
  std::stringstream ss;
  ss << in.rdbuf();
  google::protobuf::Struct doc;
  ASSERT_TRUE(google::protobuf::util::JsonStringToMessage(ss.str(), &doc).ok());
  const auto& vectors = doc.fields().at("vectors").list_value().values();
  ASSERT_GT(vectors.size(), 10);
  for (const auto& v : vectors) {
    const auto& f = v.struct_value().fields();
    const std::string name = f.at("name").string_value();
    const SanitizeResult r = sanitizer_->ApplyRules(f.at("input").string_value());
    EXPECT_EQ(r.text, f.at("expected").string_value()) << name;
    std::map<std::string, uint32_t> want;
    for (const auto& [rule, n] : f.at("counts").struct_value().fields()) {
      want[rule] = static_cast<uint32_t>(n.number_value());
    }
    std::map<std::string, uint32_t> got(r.counts.begin(), r.counts.end());
    EXPECT_EQ(got, want) << name;
  }
}

TEST_F(SanitizerTest, RepairsInvalidUtf8BecauseProto3RejectsIt) {
  const std::string bad = std::string(
      "ok \xC3\x28 \xF0\x9F\x98\x80 \xFF"
      " end");
  const std::string out = sanitizer_->Sanitize(bad).text;
  EXPECT_EQ(out,
            "ok \xEF\xBF\xBD( \xF0\x9F\x98\x80 \xEF\xBF\xBD"
            " end");
  EXPECT_EQ(RepairUtf8("\xED\xA0\x80"), "\xEF\xBF\xBD\xEF\xBF\xBD\xEF\xBF\xBD");  // surrogate
}

TEST_F(SanitizerTest, StripsAnsiAndControlCharacters) {
  EXPECT_EQ(StripTerminalControl("\x1b[31mred\x1b[0m\r\x07 ok\tx\n"), "red ok\tx\n");
  EXPECT_EQ(StripTerminalControl("\x1b]0;title\x07"
                                 "after"),
            "after");
}

TEST_F(SanitizerTest, ShortEscapesNeverSplitUtf8OrEatNewlines) {
  EXPECT_EQ(StripTerminalControl("\x1b"
                                 "7saved\x1b"
                                 "8"),
            "saved");
  EXPECT_EQ(StripTerminalControl("\x1b(Bascii"), "ascii");  // charset select: ESC, intermediate, final
  // A lone ESC in front of a multi-byte character used to take the lead byte with it.
  const SanitizeResult r = sanitizer_->Sanitize("caf\x1b\xC3\xA9");
  EXPECT_EQ(r.text, "caf\xC3\xA9");
  EXPECT_EQ(RepairUtf8(r.text), r.text);
  EXPECT_EQ(StripTerminalControl("line1\x1b\nline2"), "line1\nline2");
}

TEST_F(SanitizerTest, CapsLongLinesAtCodePointBoundary) {
  std::string line(600, 'a');
  line.replace(510, 2, "\xC3\xA9");  // a 2-byte char straddling the cap
  bool truncated = false;
  const std::string out = CapLineLength(line + "\nshort", 511, &truncated);
  EXPECT_TRUE(truncated);
  EXPECT_EQ(out.substr(0, 510), std::string(510, 'a'));
  EXPECT_NE(out.find(" [line truncated]\nshort"), std::string::npos);
}

TEST_F(SanitizerTest, FullPipelineRedactsAfterNormalizing) {
  // ANSI codes in the middle of a secret must not let it slip past the rules.
  const SanitizeResult r = sanitizer_->Sanitize("password=\x1b[1mhunter2\x1b[0m from bob@example.org");
  EXPECT_EQ(r.text, "password=[REDACTED:secret] from [REDACTED:email]");
  EXPECT_EQ(r.counts.at("secret_assignment"), 1U);
  EXPECT_EQ(r.counts.at("email"), 1U);
}

}  // namespace
}  // namespace aegis

#include "sanitize/pseudonymizer.h"

#include <gtest/gtest.h>

namespace aegis {
namespace {

TEST(Pseudonymizer, StableForTheSameKeyAndKind) {
  Pseudonymizer a("cluster-key");
  Pseudonymizer b("cluster-key");
  EXPECT_EQ(a.Pseudonymize("gpu_serial", "1653123456789"), b.Pseudonymize("gpu_serial", "1653123456789"));
  EXPECT_FALSE(a.ephemeral());
  EXPECT_TRUE(a.Pseudonymize("gpu_serial", "1653123456789").starts_with("ps_"));
  EXPECT_EQ(a.Pseudonymize("gpu_serial", "1653123456789").size(), 3U + 16U);
}

TEST(Pseudonymizer, DifferentKindOrKeyGivesDifferentPseudonym) {
  Pseudonymizer a("k1");
  Pseudonymizer b("k2");
  EXPECT_NE(a.Pseudonymize("gpu_serial", "x"), a.Pseudonymize("process", "x"));
  EXPECT_NE(a.Pseudonymize("gpu_serial", "x"), b.Pseudonymize("gpu_serial", "x"));
  EXPECT_EQ(a.Pseudonymize("gpu_serial", ""), "");
}

TEST(Pseudonymizer, EmptyKeyIsRandomPerProcess) {
  Pseudonymizer a("");
  Pseudonymizer b("");
  EXPECT_TRUE(a.ephemeral());
  EXPECT_NE(a.Pseudonymize("p", "python3"), b.Pseudonymize("p", "python3"));
}

TEST(Sha256Hex, KnownVector) {
  EXPECT_EQ(Sha256Hex("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

}  // namespace
}  // namespace aegis

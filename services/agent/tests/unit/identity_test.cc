#include "identity/identity.h"

#include <gtest/gtest.h>

namespace aegis {
namespace {

TEST(Identity, AcceptsPodInstanceIds) {
  auto id = ParseWorkerId("aegis-system--aegis-agent-x7k2p");
  ASSERT_TRUE(id.ok()) << id.status();
  EXPECT_EQ(id->str(), "aegis-system--aegis-agent-x7k2p");
  EXPECT_TRUE(ParseNodeId("ip-10-0-3-7.ec2.internal").ok());
}

TEST(Identity, RejectsSeparatorsTheControlPlaneSplitsOn) {
  // etcd keys are aegis:cp:state:worker:<worker>:<failure>; a ':' would split the key.
  EXPECT_FALSE(ParseWorkerId("ns:pod").ok());
  EXPECT_FALSE(ParseWorkerId("ns/pod").ok());
}

TEST(Identity, RejectsNonDnsShapes) {
  EXPECT_FALSE(ParseWorkerId("").ok());
  EXPECT_FALSE(ParseWorkerId("Upper--pod").ok());
  EXPECT_FALSE(ParseWorkerId("-leading").ok());
  EXPECT_FALSE(ParseWorkerId("trailing.").ok());
  EXPECT_FALSE(ParseWorkerId("has space").ok());
  EXPECT_FALSE(ParseNodeId(std::string(254, 'a')).ok());
}

TEST(Identity, StrongTypesCompareByValue) {
  EXPECT_EQ(WorkerId("a"), WorkerId("a"));
  EXPECT_LT(WorkerId("a"), WorkerId("b"));
}

}  // namespace
}  // namespace aegis

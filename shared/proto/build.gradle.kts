plugins {
    id("voidchat.protobuf")
    // src/testFixtures/proto: contracts only tests use, such as the gRPC chassis' probe service. They are outside
    // buf's lint and breaking-change checks, which cover src/main/proto.
    `java-test-fixtures`
}

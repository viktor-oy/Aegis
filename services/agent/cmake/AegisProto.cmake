# C++ stubs for proto/aegis/v1/aegis.proto, generated at build time with vcpkg's protoc and
# grpc_cpp_plugin (they must match the libprotobuf/libgrpc we link). Go/Python stubs are still
# produced by `make proto` with the protoc pinned in mise.toml.
set(AEGIS_PROTO_DIR "${AEGIS_REPO_ROOT}/proto")
set(AEGIS_PROTO_FILE "${AEGIS_PROTO_DIR}/aegis/v1/aegis.proto")
set(AEGIS_PROTO_OUT "${CMAKE_CURRENT_BINARY_DIR}/generated/proto")
file(MAKE_DIRECTORY "${AEGIS_PROTO_OUT}")

set(_gen
  "${AEGIS_PROTO_OUT}/aegis/v1/aegis.pb.cc"
  "${AEGIS_PROTO_OUT}/aegis/v1/aegis.pb.h"
  "${AEGIS_PROTO_OUT}/aegis/v1/aegis.grpc.pb.cc"
  "${AEGIS_PROTO_OUT}/aegis/v1/aegis.grpc.pb.h")

add_custom_command(
  OUTPUT ${_gen}
  COMMAND protobuf::protoc
    --proto_path=${AEGIS_PROTO_DIR}
    --cpp_out=${AEGIS_PROTO_OUT}
    --grpc_out=${AEGIS_PROTO_OUT}
    --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
    ${AEGIS_PROTO_FILE}
  DEPENDS ${AEGIS_PROTO_FILE} protobuf::protoc gRPC::grpc_cpp_plugin
  COMMENT "protoc: aegis/v1/aegis.proto (C++)"
  VERBATIM)

add_library(aegis_proto STATIC ${_gen})
# SYSTEM: generated code is not ours to lint.
target_include_directories(aegis_proto SYSTEM PUBLIC "${AEGIS_PROTO_OUT}")
target_link_libraries(aegis_proto PUBLIC protobuf::libprotobuf gRPC::grpc++)
# Generated code: not linted (the tidy preset sets CMAKE_CXX_CLANG_TIDY globally).
set_target_properties(aegis_proto PROPERTIES CXX_CLANG_TIDY "")

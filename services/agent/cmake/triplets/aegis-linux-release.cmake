# One triplet for x86_64 and aarch64 Linux, used as both host and target triplet.
# Release-only, static libs: protoc/grpc_cpp_plugin and the libraries come out of the same build,
# which roughly halves the (long) gRPC build compared to the default debug+release x2 triplets.
cmake_host_system_information(RESULT _aegis_platform QUERY OS_PLATFORM)
if(_aegis_platform MATCHES "^(aarch64|arm64)$")
  set(VCPKG_TARGET_ARCHITECTURE arm64)
else()
  set(VCPKG_TARGET_ARCHITECTURE x64)
endif()
set(VCPKG_CRT_LINKAGE dynamic)
set(VCPKG_LIBRARY_LINKAGE static)
set(VCPKG_CMAKE_SYSTEM_NAME Linux)
set(VCPKG_BUILD_TYPE release)

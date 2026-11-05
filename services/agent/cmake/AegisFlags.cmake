# Warning, hardening and sanitizer flags, applied per target so generated and vendored code is not
# held to our warning set.

set(AEGIS_WARNINGS
  -Wall -Wextra -Wpedantic
  -Wconversion -Wsign-conversion -Wshadow -Wold-style-cast
  -Wnon-virtual-dtor -Woverloaded-virtual -Wnull-dereference
  -Wdouble-promotion -Wformat=2 -Wimplicit-fallthrough)

set(AEGIS_HARDENING_COMPILE
  -fstack-protector-strong
  -fstack-clash-protection
  # _FORTIFY_SOURCE needs optimisation, so it is only defined for optimised configs.
  $<$<NOT:$<CONFIG:Debug>>:-U_FORTIFY_SOURCE>
  $<$<NOT:$<CONFIG:Debug>>:-D_FORTIFY_SOURCE=3>
  -D_GLIBCXX_ASSERTIONS)
if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64)$")
  list(APPEND AEGIS_HARDENING_COMPILE -fcf-protection=full)
elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "^(aarch64|arm64)$")
  list(APPEND AEGIS_HARDENING_COMPILE -mbranch-protection=standard)
endif()
set(AEGIS_HARDENING_LINK -Wl,-z,relro -Wl,-z,now -Wl,-z,noexecstack -pie)

if(AEGIS_SANITIZE)
  set(AEGIS_SANITIZER_FLAGS -fsanitize=${AEGIS_SANITIZE} -fno-omit-frame-pointer)
  if(AEGIS_SANITIZE MATCHES "undefined")
    list(APPEND AEGIS_SANITIZER_FLAGS -fno-sanitize-recover=all)
  endif()
  # Sanitizer runtimes and _FORTIFY_SOURCE step on each other's toes.
  set(AEGIS_HARDENING_COMPILE -fstack-protector-strong -D_GLIBCXX_ASSERTIONS)
endif()

if(AEGIS_FUZZ)
  if(NOT CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
    message(FATAL_ERROR "AEGIS_FUZZ needs clang (libFuzzer); use the fuzz preset")
  endif()
  # Instrument the library code for coverage; the fuzz targets themselves add -fsanitize=fuzzer.
  list(APPEND AEGIS_SANITIZER_FLAGS -fsanitize=fuzzer-no-link,address,undefined -fno-omit-frame-pointer)
endif()

function(aegis_target_flags target)
  target_compile_options(${target} PRIVATE ${AEGIS_WARNINGS} ${AEGIS_HARDENING_COMPILE} ${AEGIS_SANITIZER_FLAGS})
  if(AEGIS_WERROR)
    target_compile_options(${target} PRIVATE -Werror)
  endif()
  get_target_property(_type ${target} TYPE)
  if(_type STREQUAL "EXECUTABLE")
    target_link_options(${target} PRIVATE ${AEGIS_HARDENING_LINK} ${AEGIS_SANITIZER_FLAGS})
  endif()
endfunction()

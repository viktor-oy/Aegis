# contracts/redaction/patterns.json is the single source of truth for redaction rules; the composer
# loads the same file. Here it becomes a constexpr table so the agent has no runtime file dependency.
set(AEGIS_REDACTION_SPEC "${AEGIS_REPO_ROOT}/contracts/redaction/patterns.json")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${AEGIS_REDACTION_SPEC}")
file(READ "${AEGIS_REDACTION_SPEC}" _spec)

string(JSON _version GET "${_spec}" version)
string(JSON _max_line GET "${_spec}" max_line_length)
string(JSON _count LENGTH "${_spec}" rules)
set(_rows "")
math(EXPR _last "${_count} - 1")
foreach(i RANGE ${_last})
  string(JSON _name GET "${_spec}" rules ${i} name)
  string(JSON _pattern GET "${_spec}" rules ${i} pattern)
  string(JSON _replacement GET "${_spec}" rules ${i} replacement)
  string(JSON _repeat ERROR_VARIABLE _no_repeat GET "${_spec}" rules ${i} repeat_until_stable)
  if(_no_repeat OR NOT _repeat)
    set(_repeat false)
  else()
    set(_repeat true)
  endif()
  foreach(_field IN ITEMS _pattern _replacement)
    if("${${_field}}" MATCHES "\\)aegis\"")
      message(FATAL_ERROR "redaction rule ${_name} contains the raw-string delimiter")
    endif()
  endforeach()
  string(APPEND _rows "    {\"${_name}\", R\"aegis(${_pattern})aegis\", R\"aegis(${_replacement})aegis\", ${_repeat}},\n")
endforeach()

set(_out "${CMAKE_CURRENT_BINARY_DIR}/generated/redaction/aegis/redaction_spec.inc")
# file(WRITE) rather than configure_file: the patterns contain '@' and must not be substituted.
file(WRITE "${_out}.tmp"
"// Generated from contracts/redaction/patterns.json. Do not edit.
inline constexpr int kRedactionSpecVersion = ${_version};
inline constexpr std::size_t kMaxLineLength = ${_max_line};
inline constexpr RedactionRuleSpec kRedactionRules[] = {
${_rows}};
")
file(COPY_FILE "${_out}.tmp" "${_out}" ONLY_IF_DIFFERENT)

add_library(aegis_redaction_spec INTERFACE)
target_include_directories(aegis_redaction_spec INTERFACE "${CMAKE_CURRENT_BINARY_DIR}/generated/redaction")

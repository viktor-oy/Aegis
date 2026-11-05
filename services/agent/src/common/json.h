#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace aegis {

// Small streaming JSON writer. We need deterministic key order (artifact content is hashed to
// decide whether to resend it) and optional pretty printing for dumps humans will read in a
// postmortem, which is more than protobuf's JSON printer gives us without a schema per document.
class JsonWriter {
 public:
  explicit JsonWriter(bool pretty = false) : pretty_(pretty) {}

  JsonWriter& BeginObject();
  JsonWriter& EndObject();
  JsonWriter& BeginArray();
  JsonWriter& EndArray();
  JsonWriter& Key(std::string_view key);
  JsonWriter& String(std::string_view value);
  JsonWriter& Number(double value);
  JsonWriter& Int(int64_t value);
  JsonWriter& Uint(uint64_t value);
  JsonWriter& Bool(bool value);
  JsonWriter& Null();
  // Splices an already serialized JSON value (trusted, produced by another JsonWriter).
  JsonWriter& Raw(std::string_view json);

  template <typename T>
  JsonWriter& Field(std::string_view key, const T& value);

  [[nodiscard]] const std::string& str() const { return out_; }
  [[nodiscard]] std::string Take() && { return std::move(out_); }

 private:
  void BeforeValue();
  void Newline();

  bool pretty_;
  std::string out_;
  // One entry per open container: true until its first element has been written.
  std::vector<bool> first_;
  bool after_key_ = false;
};

void AppendJsonEscaped(std::string& out, std::string_view value);
std::string JsonEscaped(std::string_view value);

template <typename T>
JsonWriter& JsonWriter::Field(std::string_view key, const T& value) {
  Key(key);
  if constexpr (std::is_same_v<T, bool>) {
    return Bool(value);
  } else if constexpr (std::is_floating_point_v<T>) {
    return Number(static_cast<double>(value));
  } else if constexpr (std::is_integral_v<T> && std::is_signed_v<T>) {
    return Int(static_cast<int64_t>(value));
  } else if constexpr (std::is_integral_v<T>) {
    return Uint(static_cast<uint64_t>(value));
  } else {
    return String(value);
  }
}

}  // namespace aegis

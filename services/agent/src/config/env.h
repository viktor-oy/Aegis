#pragma once

#include <map>
#include <optional>
#include <string>
#include <string_view>

namespace aegis {

// Environment lookup behind an interface so config parsing is testable without setenv().
class Env {
 public:
  virtual ~Env() = default;
  [[nodiscard]] virtual std::optional<std::string> Get(std::string_view name) const = 0;
};

class ProcessEnv final : public Env {
 public:
  [[nodiscard]] std::optional<std::string> Get(std::string_view name) const override;
};

class MapEnv final : public Env {
 public:
  MapEnv() = default;
  explicit MapEnv(std::map<std::string, std::string, std::less<>> values) : values_(std::move(values)) {}
  void Set(std::string name, std::string value) { values_[std::move(name)] = std::move(value); }
  [[nodiscard]] std::optional<std::string> Get(std::string_view name) const override;

 private:
  std::map<std::string, std::string, std::less<>> values_;
};

}  // namespace aegis

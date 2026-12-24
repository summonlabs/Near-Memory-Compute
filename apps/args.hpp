// ============================================================================
// Near-Memory Compute - strict options of the programs
// Copyright 2026 Summon Software Labs. Apache License 2.0.
// ============================================================================
#pragma once
#include <charconv>
#include <cstdint>
#include <initializer_list>
#include <string>

namespace args {

struct Number { const char* name; std::uint64_t* value; std::uint64_t min; std::uint64_t max; };
struct Text { const char* name; std::string* value; };
struct Flag { const char* name; bool* value; };

// Whether the command line consists of these options only, each with a valid value.
inline bool parse(int argc, char** argv, std::initializer_list<Number> numbers, std::initializer_list<Text> texts,
                  std::initializer_list<Flag> flags = {}) {
  for (int i = 1; i < argc; ++i) {
    const std::string name = argv[i];
    bool known = false;
    for (const auto& f : flags) if (name == f.name) { *f.value = true; known = true; }
    if (known) continue;
    if (++i == argc) return false;
    const std::string value = argv[i];
    for (const auto& n : numbers) {
      if (name != n.name) continue;
      const auto [end, ec] = std::from_chars(value.data(), value.data() + value.size(), *n.value);
      if (ec != std::errc{} || end != value.data() + value.size() || *n.value < n.min || *n.value > n.max) return false;
      known = true;
    }
    for (const auto& t : texts) if (name == t.name) { *t.value = value; known = true; }
    if (!known) return false;
  }
  return true;
}

}  // namespace args

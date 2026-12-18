#pragma once

// An event_sink that records every call as a string, so a test can check that two ways of
// populating an event (populate_event() and populate_event_planned()) push exactly the same
// values, names and order, and which engine slots the by-slot calls carried.

#include "matching_engine.hpp"

#include <cmath>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sidecar_test {

class recording_event_sink : public sidecar::event_sink {
public:
    std::vector<std::string> calls;

    void with_boolean(std::string_view name, bool value) override {
        add("bool", name, value ? "true" : "false");
    }
    void with_integer(std::string_view name, int64_t value) override {
        add("int", name, std::to_string(value));
    }
    void with_float(std::string_view name, double value) override {
        std::ostringstream os;
        os.precision(17);
        os << value;
        add("float", name, os.str());
    }
    void with_string(std::string_view name, std::string_view value) override {
        add("string", name, std::string(value));
    }
    void with_string_list(std::string_view name, const std::vector<std::string>& values) override {
        std::string joined;
        for (const auto& v : values) joined += v + ",";
        add("string_list", name, joined);
    }
    void with_integer_list(std::string_view name, const std::vector<int64_t>& values) override {
        std::string joined;
        for (auto v : values) joined += std::to_string(v) + ",";
        add("integer_list", name, joined);
    }
    void with_decimal(std::string_view name, const pstree::Int256& value) override {
        std::string limbs;
        for (auto l : value.limb) limbs += std::to_string(l) + ":";
        add("decimal", name, limbs);
    }
    void with_undefined(std::string_view name) override { add("undefined", name, ""); }

    // By-slot calls log exactly what the by-name call would (so the two paths compare equal)
    // and also record which slot each name came with, in `slots`.
    std::vector<std::pair<std::string, std::size_t>> slots;
    void with_boolean_at(std::size_t slot, std::string_view name, bool value) override {
        slots.emplace_back(name, slot);
        with_boolean(name, value);
    }
    void with_integer_at(std::size_t slot, std::string_view name, int64_t value) override {
        slots.emplace_back(name, slot);
        with_integer(name, value);
    }
    void with_float_at(std::size_t slot, std::string_view name, double value) override {
        slots.emplace_back(name, slot);
        with_float(name, value);
    }
    void with_string_at(std::size_t slot, std::string_view name, std::string_view value) override {
        slots.emplace_back(name, slot);
        with_string(name, value);
    }
    void with_decimal_at(std::size_t slot, std::string_view name, const pstree::Int256& value) override {
        slots.emplace_back(name, slot);
        with_decimal(name, value);
    }

private:
    void add(std::string_view kind, std::string_view name, const std::string& value) {
        calls.push_back(std::string(kind) + " " + std::string(name) + "=" + value);
    }
};

} // namespace sidecar_test

#include "prometheus_metrics.hpp"
#include "nats_link_status.hpp"
#include "worker_pool.hpp"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <map>
#include <set>
#include <sstream>

using namespace std::chrono_literals;

namespace {

struct parsed_metrics {
    std::map<std::string, std::string> samples;  // "name{labels}" -> value
    std::map<std::string, std::string> types;    // name -> counter | gauge
    std::set<std::string> helped;                // names with a # HELP line
};

// A minimal reader for the exposition format: enough to check what render_prometheus_metrics
// produces, line by line.
parsed_metrics parse(const std::string& text) {
    parsed_metrics out;
    std::istringstream lines(text);
    std::string line;
    while (std::getline(lines, line)) {
        EXPECT_FALSE(line.empty()) << "blank line in:\n" << text;
        if (line.starts_with("# HELP ")) {
            auto rest = line.substr(7);
            out.helped.insert(rest.substr(0, rest.find(' ')));
        } else if (line.starts_with("# TYPE ")) {
            auto rest = line.substr(7);
            auto space = rest.find(' ');
            out.types[rest.substr(0, space)] = rest.substr(space + 1);
        } else {
            auto space = line.rfind(' ');
            out.samples[line.substr(0, space)] = line.substr(space + 1);
        }
    }
    EXPECT_TRUE(text.empty() || text.back() == '\n') << "no trailing newline";
    return out;
}

} // namespace

TEST(prometheus_metrics, renders_the_stats_and_the_nats_state) {
    sidecar::worker_pool::stats ws;
    ws.processed = 100;
    ws.matched = 42;
    ws.published = 40;
    ws.match_failures = 1;
    ws.publish_failures = 2;
    ws.input_dropped = 3;
    ws.publish_tasks_dropped = 4;
    ws.queue_depth = 5;
    ws.queue_bytes = 6000;
    ws.publish_inflight = 7;

    sidecar::nats_link_status link;
    const sidecar::nats_link_status::clock::time_point t0{};
    link.connected("10.0.0.1:4222", t0);
    link.disconnected(t0 + 1s);
    link.connected("10.0.0.2:4222", t0 + 2s);
    link.error("boom", t0 + 3s);
    const auto snapshot = link.get(t0 + 5s);

    auto stats = nlohmann::json::parse(
        sidecar::build_stats_json(123, ws, 8, 1.25, 0.5, &snapshot));
    auto m = parse(sidecar::render_prometheus_metrics(stats));

    const std::map<std::string, std::string> expected = {
        {"nats_sidecar_messages_received_total", "123"},
        {"nats_sidecar_messages_processed_total", "100"},
        {"nats_sidecar_matches_total", "42"},
        {"nats_sidecar_messages_published_total", "40"},
        {"nats_sidecar_match_failures_total", "1"},
        {"nats_sidecar_publish_failures_total", "2"},
        {"nats_sidecar_input_dropped_total", "3"},
        {"nats_sidecar_publish_tasks_dropped_total", "4"},
        {"nats_sidecar_subscriptions", "8"},
        {"nats_sidecar_input_queue_messages", "5"},
        {"nats_sidecar_input_queue_bytes", "6000"},
        {"nats_sidecar_publish_inflight", "7"},
        {"nats_sidecar_avg_fanout_microseconds", "1.25"},
        {"nats_sidecar_avg_match_microseconds", "0.5"},
        {"nats_sidecar_nats_connected", "1"},
        {"nats_sidecar_nats_connects_total", "2"},
        {"nats_sidecar_nats_reconnects_total", "1"},
        {"nats_sidecar_nats_disconnects_total", "1"},
        {"nats_sidecar_nats_errors_total", "1"},
        {"nats_sidecar_nats_last_error_age_seconds", "2"},
        {"nats_sidecar_nats_state_age_seconds", "3"},
        {"nats_sidecar_nats_server_info{server=\"10.0.0.2:4222\"}", "1"},
    };
    EXPECT_EQ(m.samples, expected);

    for (const auto& [sample, value] : m.samples) {
        const auto name = sample.substr(0, sample.find('{'));
        EXPECT_TRUE(m.helped.contains(name)) << name;
        ASSERT_TRUE(m.types.contains(name)) << name;
        // The convention: counters, and only counters, end in _total.
        EXPECT_EQ(m.types[name] == "counter", name.ends_with("_total")) << name;
    }
}

TEST(prometheus_metrics, leaves_out_what_is_not_known_yet) {
    sidecar::worker_pool::stats ws;
    sidecar::nats_link_status link;  // never connected, no error
    const auto snapshot = link.get();
    auto m = parse(sidecar::render_prometheus_metrics(
        nlohmann::json::parse(sidecar::build_stats_json(0, ws, 0, 0.0, 0.0, &snapshot))));
    EXPECT_EQ(m.samples.at("nats_sidecar_nats_connected"), "0");
    EXPECT_FALSE(m.samples.contains("nats_sidecar_nats_last_error_age_seconds"));
    EXPECT_FALSE(m.samples.contains("nats_sidecar_nats_state_age_seconds"));
    for (const auto& [sample, value] : m.samples) {
        EXPECT_FALSE(sample.starts_with("nats_sidecar_nats_server_info")) << sample;
    }

    // Without the NATS state at all, only the message metrics.
    auto bare = parse(sidecar::render_prometheus_metrics(
        nlohmann::json::parse(sidecar::build_stats_json(0, ws, 0, 0.0, 0.0))));
    EXPECT_EQ(bare.samples.size(), 14u);
}

TEST(prometheus_metrics, escapes_the_server_label) {
    nlohmann::json stats = {{"nats", {{"server", "a\"b\\c\nd"}}}};
    auto text = sidecar::render_prometheus_metrics(stats);
    EXPECT_NE(text.find(R"(nats_sidecar_nats_server_info{server="a\"b\\c\nd"} 1)"),
              std::string::npos) << text;
}

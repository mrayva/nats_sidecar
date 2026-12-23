#include "worker_pool.hpp"
#include "fake_connection.hpp"
#include "asio_test_helpers.hpp"
#include <asio/io_context.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <spdlog/sinks/base_sink.h>
#include <spdlog/sinks/null_sink.h>
#include <zerialize/zerialize.hpp>
#include <zerialize/dynamic.hpp>
#include <zerialize/protocols/msgpack.hpp>
#include <atomic>
#include <chrono>
#include <latch>
#include <mutex>
#include <string_view>
#include <thread>

namespace {

using sidecar_test::drive_until;

auto worker_log() {
    return std::make_shared<spdlog::logger>(
        "worker-test", std::make_shared<spdlog::sinks::null_sink_mt>());
}

sidecar::config worker_config() {
    sidecar::config cfg;
    cfg.input_subjects = {"input"};
    cfg.format = sidecar::binary_format::msgpack;
    cfg.output_prefix = "output";
    cfg.worker_threads = 2;
    cfg.input_queue_max_messages = 1024;
    cfg.input_queue_max_bytes = 1024;
    cfg.publish_max_inflight = 4;
    cfg.attributes = {{"value", sidecar::attribute_type::integer}};
    return cfg;
}

std::vector<char> matching_payload(int value) {
    auto buf = zerialize::serialize<zerialize::MsgPack>(zerialize::dyn::map({{"value", value}}));
    return std::vector<char>(reinterpret_cast<const char*>(buf.data()),
                             reinterpret_cast<const char*>(buf.data()) + buf.size());
}

// A pg_zerialize-style columnar batch: {"value": [v, v, ...]}.
std::vector<char> columnar_payload(std::vector<int> values) {
    zerialize::dyn::Value::Array arr;
    arr.reserve(values.size());
    for (int v : values) arr.push_back(zerialize::dyn::Value(v));
    auto buf = zerialize::serialize<zerialize::MsgPack>(
        zerialize::dyn::Value::map({{"value", zerialize::dyn::Value::array(std::move(arr))}}));
    return std::vector<char>(reinterpret_cast<const char*>(buf.data()),
                             reinterpret_cast<const char*>(buf.data()) + buf.size());
}

nats_asio::js_message js_message_with(uint64_t stream_seq, std::vector<char> payload) {
    nats_asio::js_message msg;
    msg.msg.payload = std::move(payload);
    msg.stream_sequence = stream_seq;
    return msg;
}

} // namespace

TEST(worker_pool, build_pub_frames_exact_wire_for_single_subscriber) {
    std::string payload = "hello";
    auto frames = sidecar::build_pub_frames(
        {1}, {{1, "output.1"}}, std::span<const char>(payload.data(), payload.size()));

    EXPECT_EQ(frames.count, 1u);
    EXPECT_EQ(frames.wire, "PUB output.1 5\r\nhello\r\n");
}

TEST(worker_pool, build_pub_frames_exact_wire_for_multiple_subscribers) {
    std::string payload = "hi";
    auto frames = sidecar::build_pub_frames(
        {1, 2}, {{1, "output.1"}, {2, "output.2"}},
        std::span<const char>(payload.data(), payload.size()));

    EXPECT_EQ(frames.count, 2u);
    EXPECT_EQ(frames.wire, "PUB output.1 2\r\nhi\r\nPUB output.2 2\r\nhi\r\n");
}

TEST(worker_pool, build_pub_frames_skips_ids_missing_from_output_subjects) {
    std::string payload = "x";
    // id 2 matched but has no known output subject (e.g. removed between
    // search and publish) - it must be silently skipped, not crash or emit
    // a malformed frame.
    auto frames = sidecar::build_pub_frames(
        {1, 2}, {{1, "output.1"}}, std::span<const char>(payload.data(), payload.size()));

    EXPECT_EQ(frames.count, 1u);
    EXPECT_EQ(frames.wire, "PUB output.1 1\r\nx\r\n");
}

TEST(worker_pool, build_pub_frames_empty_when_no_ids_match) {
    std::string payload = "x";
    auto frames = sidecar::build_pub_frames(
        {}, {}, std::span<const char>(payload.data(), payload.size()));

    EXPECT_EQ(frames.count, 0u);
    EXPECT_TRUE(frames.wire.empty());
}

TEST(worker_pool, build_stats_json_field_names_and_values_match_the_text_log_line) {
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

    auto text = sidecar::build_stats_json(/*received=*/123, ws, /*subscriptions=*/8,
                                           /*avg_fanout_us=*/1.25, /*avg_match_us=*/0.5);
    auto j = nlohmann::json::parse(text);

    EXPECT_EQ(j.at("received").get<uint64_t>(), 123u);
    EXPECT_EQ(j.at("processed").get<uint64_t>(), 100u);
    EXPECT_EQ(j.at("matched").get<uint64_t>(), 42u);
    EXPECT_EQ(j.at("published").get<uint64_t>(), 40u);
    EXPECT_EQ(j.at("match_failures").get<uint64_t>(), 1u);
    EXPECT_EQ(j.at("publish_failures").get<uint64_t>(), 2u);
    EXPECT_EQ(j.at("input_dropped").get<uint64_t>(), 3u);
    EXPECT_EQ(j.at("publish_tasks_dropped").get<uint64_t>(), 4u);
    EXPECT_EQ(j.at("subscriptions").get<std::size_t>(), 8u);
    EXPECT_EQ(j.at("queue_depth").get<std::size_t>(), 5u);
    EXPECT_EQ(j.at("queue_bytes").get<std::size_t>(), 6000u);
    EXPECT_EQ(j.at("publish_inflight").get<std::size_t>(), 7u);
    EXPECT_DOUBLE_EQ(j.at("avg_fanout_us").get<double>(), 1.25);
    EXPECT_DOUBLE_EQ(j.at("avg_match_us").get<double>(), 0.5);
}

TEST(worker_pool, rejects_payload_larger_than_byte_limit) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.input_queue_max_bytes = 8;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, nullptr, worker_log());

    pool.start();
    EXPECT_FALSE(pool.enqueue(std::vector<char>(9, 'x')));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.input_dropped, 1u);
    EXPECT_EQ(stats.processed, 0u);
}

TEST(worker_pool, stop_drains_every_accepted_input) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, nullptr, worker_log());

    pool.start();
    std::size_t accepted = 0;
    for (std::size_t i = 0; i < 100; ++i) {
        // 0xc1 is reserved/invalid in MessagePack, so it exercises processing
        // without creating publication work that would need a connection.
        if (pool.enqueue(std::vector<char>{static_cast<char>(0xc1)})) ++accepted;
    }
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.processed, accepted);
    EXPECT_EQ(stats.queue_depth, 0u);
    EXPECT_EQ(stats.queue_bytes, 0u);
}

TEST(worker_pool, does_not_track_fanout_time_when_message_does_not_match) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");
    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, nullptr, worker_log());

    pool.start();
    // value=5 does not satisfy "value > 10" - search runs but nothing matches, so the row
    // never reaches fan-out resolution at all (no publish path, no connection needed).
    EXPECT_TRUE(pool.enqueue(matching_payload(5)));
    EXPECT_TRUE(sidecar_test::drive_until(
        ioc, [&] { return pool.get_stats().processed > 0; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.matched, 0u);
    EXPECT_EQ(stats.fanout_time_count, 0u);
    EXPECT_EQ(stats.fanout_time_ns_total, 0u);
}

TEST(worker_pool, tracks_fanout_time_when_message_is_published) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->on_write_raw = [](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(42)));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published > 0; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.matched, 1u);
    EXPECT_EQ(stats.fanout_time_count, 1u);
    EXPECT_GT(stats.fanout_time_ns_total, 0u);
}

TEST(worker_pool, columnar_fanout_time_count_reflects_matching_row_count_not_total_row_count) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->on_write_raw = [](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    // 3 rows searched, only 2 (42, 100) match and reach fan-out resolution.
    ASSERT_TRUE(pool.enqueue(columnar_payload({5, 42, 100}), /*columnar=*/true));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published >= 2; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.processed, 1u) << "one input message, regardless of row count";
    EXPECT_EQ(stats.fanout_time_count, 2u)
        << "avg_fanout_us must reflect the 2 rows that actually matched and reached fan-out "
           "resolution, not the 3 searched rows or the 1 input message";
}

TEST(worker_pool, publishes_matched_message_via_connection) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    std::string last_wire;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        write_raw_calls.fetch_add(1);
        last_wire.assign(data.data(), data.size());
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(42)));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published > 0 || pool.get_stats().publish_failures > 0; },
        std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.matched, 1u);
    EXPECT_EQ(stats.published, 1u);
    EXPECT_EQ(stats.publish_failures, 0u);
    EXPECT_EQ(stats.publish_inflight, 0u);
    EXPECT_EQ(write_raw_calls.load(), 1);
    EXPECT_NE(last_wire.find("PUB output.1 "), std::string::npos);
}

// The publish path builds each frame's subject in place ("<prefix>.<id>", see worker_pool.cpp's
// append_pub_frame) instead of looking up a pre-formatted string - pin the exact bytes, not just
// the subject's presence, including a multi-digit id and two matching subscriptions.
TEST(worker_pool, published_frames_are_byte_exact) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    ASSERT_TRUE(subscriptions.restore(1234567, "value > 10", "client-1"));
    ASSERT_TRUE(subscriptions.restore(8, "value > 20", "client-1"));

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::string all_wire;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        all_wire.append(data.data(), data.size());
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    auto payload = matching_payload(42);
    std::string body(payload.begin(), payload.end());
    ASSERT_TRUE(pool.enqueue(std::move(payload)));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published >= 2 || pool.get_stats().publish_failures > 0; },
        std::chrono::seconds(2)));
    pool.stop();

    auto frame = [&](uint64_t id) {
        return "PUB output." + std::to_string(id) + " " + std::to_string(body.size()) + "\r\n" +
               body + "\r\n";
    };
    // Engines return matched ids in no guaranteed order.
    EXPECT_TRUE(all_wire == frame(1234567) + frame(8) || all_wire == frame(8) + frame(1234567))
        << all_wire;
}

// --- Source-routed output (config::output_stream_enabled) ---
// A row sourced from a js-mode input connection (js_msg present) routes to the durable/updates
// prefix instead of the always-on core/flush prefix, but ONLY when output_stream_enabled is
// true - the hard backward-compatibility guarantee for every deployment that hasn't opted in.

TEST(worker_pool, js_sourced_match_routes_to_updates_prefix_when_output_stream_enabled) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.output_stream_enabled = true;
    cfg.output_updates_prefix = "updates";
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log(),
                                                sidecar::engine_type::atree,
                                                cfg.output_updates_prefix);
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::string last_wire;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        last_wire.assign(data.data(), data.size());
        co_return nats_asio::status{};
    };
    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(42), js_message_with(7, matching_payload(42)), js_sub));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published > 0; }, std::chrono::seconds(2)));
    pool.stop();

    EXPECT_NE(last_wire.find("PUB updates.1 "), std::string::npos);
    EXPECT_EQ(last_wire.find("PUB output.1 "), std::string::npos);
}

TEST(worker_pool, js_sourced_match_routes_to_core_prefix_when_output_stream_disabled) {
    asio::io_context ioc(1);
    auto cfg = worker_config();  // output_stream_enabled defaults to false
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::string last_wire;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        last_wire.assign(data.data(), data.size());
        co_return nats_asio::status{};
    };
    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(42), js_message_with(7, matching_payload(42)), js_sub));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published > 0; }, std::chrono::seconds(2)));
    pool.stop();

    // A deployment using js-mode input purely for ingestion durability (unrelated to this
    // feature) sees a js-sourced row published exactly as a core-sourced one would be.
    EXPECT_NE(last_wire.find("PUB output.1 "), std::string::npos);
}

TEST(worker_pool, core_sourced_match_always_routes_to_core_prefix_even_when_output_stream_enabled) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.output_stream_enabled = true;
    cfg.output_updates_prefix = "updates";
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log(),
                                                sidecar::engine_type::atree,
                                                cfg.output_updates_prefix);
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::string last_wire;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        last_wire.assign(data.data(), data.size());
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(42)));  // plain core-mode enqueue, no js_msg

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published > 0; }, std::chrono::seconds(2)));
    pool.stop();

    EXPECT_NE(last_wire.find("PUB output.1 "), std::string::npos);
    EXPECT_EQ(last_wire.find("PUB updates.1 "), std::string::npos);
}

TEST(worker_pool, does_not_publish_when_message_does_not_match) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    conn->on_write_raw = [&](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        write_raw_calls.fetch_add(1);
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(5)));  // fails "value > 10"

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().processed > 0; }, std::chrono::seconds(2)));
    // No publish work should ever be posted for a non-matching message; give
    // the (absent) publish coroutine a moment it can't use, then confirm.
    ioc.restart();
    ioc.run_for(std::chrono::milliseconds(50));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.matched, 0u);
    EXPECT_EQ(stats.published, 0u);
    EXPECT_EQ(write_raw_calls.load(), 0);
}

TEST(worker_pool, publish_failure_is_counted_and_inflight_released) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->on_write_raw = [](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        co_return nats_asio::status(nats_asio::error_code::connection_closed);
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(42)));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().publish_failures > 0; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.matched, 1u);
    EXPECT_EQ(stats.published, 0u);
    EXPECT_EQ(stats.publish_failures, 1u);
    EXPECT_EQ(stats.publish_inflight, 0u);
}

TEST(worker_pool, publish_flushes_in_bounded_chunks_when_fan_out_is_large) {
    // Guards against a real bug found 2026-08-29: build_pub_frames() gives
    // every matched subscription its own full copy of the row's payload, and
    // the publish coroutine used to concatenate ALL of them into one
    // unbounded buffer before a single write_raw() - a high-fan-out message
    // (many subscriptions matching the same row, exactly what a wide-range
    // predicate a large share of subscriptions share produces) built a
    // buffer sized to (match count x payload size) with no cap, observed at
    // 3GB+ RSS per instance under a real benchmark. publish_chunk_bytes set
    // deliberately tiny here so a modest subscription count reliably forces
    // multiple flushes, without needing thousands of subscriptions to prove
    // the mechanism.
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.publish_chunk_bytes = 100;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    constexpr int kNumSubs = 20;
    for (int i = 0; i < kNumSubs; ++i) {
        subscriptions.subscribe("value > " + std::to_string(i), "client-" + std::to_string(i));
    }

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    std::string all_wire;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        write_raw_calls.fetch_add(1);
        all_wire.append(data.data(), data.size());
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    // value=1000000 matches every one of the kNumSubs "value > i" subscriptions.
    ASSERT_TRUE(pool.enqueue(matching_payload(1000000)));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published >= static_cast<uint64_t>(kNumSubs); },
        std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.matched, 1u) << "one row matched (matched counts rows, not fan-out)";
    EXPECT_EQ(stats.published, static_cast<uint64_t>(kNumSubs));
    EXPECT_EQ(stats.publish_failures, 0u);
    EXPECT_EQ(stats.publish_inflight, 0u);
    EXPECT_GT(write_raw_calls.load(), 1)
        << "a tiny publish_chunk_bytes must force multiple flushes instead of one unbounded write";
    for (int i = 1; i <= kNumSubs; ++i) {
        EXPECT_NE(all_wire.find("PUB output." + std::to_string(i) + " "), std::string::npos)
            << "subscription " << i << "'s frame must appear somewhere across the chunked writes";
    }
}

// publish_max_inflight_bytes caps the aggregate estimated size of in-flight publish work: chunking
// one message's writes (publish_chunk_bytes) doesn't bound the sum over many messages. But a
// message whose own estimate exceeds the cap must still go out when nothing else is in flight -
// otherwise it is dropped every time (redelivered forever in JetStream mode), however idle the pool.
TEST(worker_pool, publish_byte_cap_admits_an_oversized_message_alone_and_drops_others_meanwhile) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.publish_max_inflight_bytes = 10; // smaller than any message's estimate
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    conn->on_write_raw = [&](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        write_raw_calls.fetch_add(1);
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    // The io_context isn't running yet, so an admitted message stays in flight.
    auto wait_processed = [&](uint64_t n) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        // publish_inflight / tasks_dropped are settled after `processed`, so wait for those.
        auto settled = [&] {
            auto s = pool.get_stats();
            return s.processed == n && s.publish_inflight + s.publish_tasks_dropped == n;
        };
        while (!settled() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return settled();
    };
    ASSERT_TRUE(pool.enqueue(matching_payload(42)));
    ASSERT_TRUE(wait_processed(1));
    EXPECT_EQ(pool.get_stats().publish_inflight, 1u) << "alone in flight: admitted despite the cap";
    EXPECT_EQ(pool.get_stats().publish_tasks_dropped, 0u);

    ASSERT_TRUE(pool.enqueue(matching_payload(43)));
    ASSERT_TRUE(wait_processed(2));
    EXPECT_EQ(pool.get_stats().publish_tasks_dropped, 1u) << "not alone: the byte cap applies";

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().publish_inflight == 0; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.matched, 2u);
    EXPECT_EQ(stats.published, 1u);
    EXPECT_EQ(stats.publish_tasks_dropped, 1u);
    EXPECT_EQ(stats.publish_inflight_bytes, 0u);
    EXPECT_EQ(write_raw_calls.load(), 1);
}

// --- Columnar batches (enqueue(..., columnar=true)) ---

TEST(worker_pool, columnar_batch_matches_each_row_independently_and_writes_once) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    std::string last_wire;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        write_raw_calls.fetch_add(1);
        last_wire.assign(data.data(), data.size());
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    // Row 0 (5) doesn't match; rows 1 and 2 (42, 100) do.
    ASSERT_TRUE(pool.enqueue(columnar_payload({5, 42, 100}), /*columnar=*/true));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published >= 2; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.processed, 1u) << "one input message, regardless of row count";
    EXPECT_EQ(stats.matched, 2u) << "two rows matched something";
    EXPECT_EQ(stats.published, 2u);
    EXPECT_EQ(write_raw_calls.load(), 1)
        << "every matching row's frames must land in one combined write_raw call";
    EXPECT_NE(last_wire.find("PUB output.1 "), std::string::npos);
    // Both rows matched the same subscription (id 1) but with different
    // payload bytes - the combined wire must contain two distinct "PUB
    // output.1 ..." frames, not one deduplicated/overwritten frame.
    auto first = last_wire.find("PUB output.1 ");
    auto second = last_wire.find("PUB output.1 ", first + 1);
    EXPECT_NE(second, std::string::npos);
}

TEST(worker_pool, columnar_batch_with_no_matching_rows_publishes_nothing) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    conn->on_write_raw = [&](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        write_raw_calls.fetch_add(1);
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(columnar_payload({1, 2, 3}), /*columnar=*/true));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().processed > 0; }, std::chrono::seconds(2)));
    ioc.restart();
    ioc.run_for(std::chrono::milliseconds(50));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.matched, 0u);
    EXPECT_EQ(stats.published, 0u);
    EXPECT_EQ(write_raw_calls.load(), 0);
}

TEST(worker_pool, columnar_batch_malformed_shape_is_termed_like_a_poison_message) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());

    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();
    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, nullptr, worker_log());
    pool.start();
    // A normal (non-columnar) scalar payload sent to a columnar connection -
    // "value" is a bare int, not an array, so expand_columnar rejects it.
    auto bad_payload = matching_payload(42);
    ASSERT_TRUE(pool.enqueue(bad_payload, js_message_with(21, bad_payload), js_sub, /*columnar=*/true));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().match_failures > 0; }, std::chrono::seconds(2)));
    ASSERT_TRUE(drive_until(
        ioc, [&] { return !js_sub->termed_stream_seqs.empty(); }, std::chrono::seconds(2)));
    pool.stop();

    EXPECT_EQ(js_sub->termed_stream_seqs, (std::vector<uint64_t>{21}));
    EXPECT_TRUE(js_sub->acked_stream_seqs.empty());
}

TEST(worker_pool, js_mode_columnar_batch_acks_original_message_once_regardless_of_row_count) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->on_write_raw = [](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        co_return nats_asio::status{};
    };
    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    auto payload = columnar_payload({42, 100, 200});  // 3 rows, all matching
    ASSERT_TRUE(pool.enqueue(payload, js_message_with(30, payload), js_sub, /*columnar=*/true));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published >= 3; }, std::chrono::seconds(2)));
    ASSERT_TRUE(drive_until(
        ioc, [&] { return !js_sub->acked_stream_seqs.empty(); }, std::chrono::seconds(2)));
    pool.stop();

    // One JetStream message, one ack - never one per row.
    EXPECT_EQ(js_sub->acked_stream_seqs, (std::vector<uint64_t>{30}));
    EXPECT_TRUE(js_sub->nakked_stream_seqs.empty());
    EXPECT_TRUE(js_sub->termed_stream_seqs.empty());
}

TEST(worker_pool, backpressure_timeout_fails_publish_without_writing) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    conn->on_is_backpressure_active = [] { return true; };
    conn->on_wait_for_drain = [](std::chrono::milliseconds) -> asio::awaitable<nats_asio::status> {
        co_return nats_asio::status(nats_asio::error_code::timeout);
    };
    conn->on_write_raw = [&](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        write_raw_calls.fetch_add(1);
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(42)));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().publish_failures > 0; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.publish_failures, 1u);
    EXPECT_EQ(stats.published, 0u);
    EXPECT_EQ(stats.publish_inflight, 0u);
    EXPECT_EQ(write_raw_calls.load(), 0)
        << "write_raw must not be called once the backpressure wait times out";
}

// --- JetStream-consumer-mode ack/nak/term resolution ---
// These four tests cover the four cases the plan's ack-timing rules define:
// ack-after-successful-publish, ack-on-no-match, term-on-poison-message, and
// leave-unacked-on-transient-failure (covering both the publish-write-
// failure and the publish-inflight-backpressure-drop sub-cases).

TEST(worker_pool, js_mode_acks_after_successful_publish) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->on_write_raw = [](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        co_return nats_asio::status{};
    };
    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(42), js_message_with(7, matching_payload(42)), js_sub));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published > 0; }, std::chrono::seconds(2)));
    ASSERT_TRUE(drive_until(
        ioc, [&] { return !js_sub->acked_stream_seqs.empty(); }, std::chrono::seconds(2)));
    pool.stop();

    EXPECT_EQ(js_sub->acked_stream_seqs, (std::vector<uint64_t>{7}));
    EXPECT_TRUE(js_sub->nakked_stream_seqs.empty());
    EXPECT_TRUE(js_sub->termed_stream_seqs.empty());
}

TEST(worker_pool, js_mode_acks_when_message_does_not_match) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();
    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, nullptr, worker_log());
    pool.start();
    // value=5 does not satisfy "value > 10" - legitimately processed, no
    // match, must still be acked (not left to redeliver forever).
    ASSERT_TRUE(pool.enqueue(matching_payload(5), js_message_with(3, matching_payload(5)), js_sub));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().processed > 0; }, std::chrono::seconds(2)));
    ASSERT_TRUE(drive_until(
        ioc, [&] { return !js_sub->acked_stream_seqs.empty(); }, std::chrono::seconds(2)));
    pool.stop();

    EXPECT_EQ(js_sub->acked_stream_seqs, (std::vector<uint64_t>{3}));
    EXPECT_TRUE(js_sub->termed_stream_seqs.empty());
}

TEST(worker_pool, js_mode_terms_malformed_payload) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());

    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();
    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, nullptr, worker_log());
    pool.start();
    // 0xc1 is reserved/invalid in MessagePack - a poison message that will
    // never succeed no matter how many times it's redelivered, so it must be
    // termed (not acked, not left pending for redelivery).
    std::vector<char> bad_payload{static_cast<char>(0xc1)};
    ASSERT_TRUE(pool.enqueue(bad_payload, js_message_with(9, bad_payload), js_sub));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().match_failures > 0; }, std::chrono::seconds(2)));
    ASSERT_TRUE(drive_until(
        ioc, [&] { return !js_sub->termed_stream_seqs.empty(); }, std::chrono::seconds(2)));
    pool.stop();

    EXPECT_EQ(js_sub->termed_stream_seqs, (std::vector<uint64_t>{9}));
    EXPECT_TRUE(js_sub->acked_stream_seqs.empty());
    EXPECT_TRUE(js_sub->nakked_stream_seqs.empty());
}

TEST(worker_pool, js_mode_leaves_unacked_on_publish_write_failure) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->on_write_raw = [](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        co_return nats_asio::status(nats_asio::error_code::connection_closed);
    };
    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(42), js_message_with(11, matching_payload(42)), js_sub));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().publish_failures > 0; }, std::chrono::seconds(2)));
    // Give the (absent) ack coroutine a moment it can't use, then confirm
    // nothing was ever acked/nakked/termed - ack_wait is what's relied on to
    // redeliver a transiently-failed publish, not any action here.
    ioc.restart();
    ioc.run_for(std::chrono::milliseconds(50));
    pool.stop();

    EXPECT_TRUE(js_sub->acked_stream_seqs.empty());
    EXPECT_TRUE(js_sub->termed_stream_seqs.empty());
    EXPECT_TRUE(js_sub->nakked_stream_seqs.empty());
}

TEST(worker_pool, js_mode_acks_resolve_against_each_messages_own_connection) {
    // Two independent js-mode connections feeding the same worker_pool (the
    // multi-connection design: one pool-wide queue, per-message js_sub) -
    // each message must ack against its own connection's subscription, not
    // whichever one happens to be "the" pool-wide handle (there is no such
    // thing anymore).
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    // No active subscriptions - both messages hit the "no active
    // subscriptions" resolution path, which acks immediately (see
    // js_mode_acks_when_message_does_not_match above).

    auto js_sub_a = std::make_shared<sidecar_test::fake_js_subscription>();
    auto js_sub_b = std::make_shared<sidecar_test::fake_js_subscription>();

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, nullptr, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(1), js_message_with(100, matching_payload(1)), js_sub_a));
    ASSERT_TRUE(pool.enqueue(matching_payload(2), js_message_with(200, matching_payload(2)), js_sub_b));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().processed >= 2; }, std::chrono::seconds(2)));
    ASSERT_TRUE(drive_until(
        ioc,
        [&] { return !js_sub_a->acked_stream_seqs.empty() && !js_sub_b->acked_stream_seqs.empty(); },
        std::chrono::seconds(2)));
    pool.stop();

    EXPECT_EQ(js_sub_a->acked_stream_seqs, (std::vector<uint64_t>{100}));
    EXPECT_EQ(js_sub_b->acked_stream_seqs, (std::vector<uint64_t>{200}));
}

TEST(worker_pool, js_mode_leaves_unacked_on_inflight_backpressure_drop) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.publish_max_inflight = 0;  // forces every match to hit the drop path immediately
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();
    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, nullptr, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(42), js_message_with(13, matching_payload(42)), js_sub));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().publish_tasks_dropped > 0; }, std::chrono::seconds(2)));
    ioc.restart();
    ioc.run_for(std::chrono::milliseconds(50));
    pool.stop();

    EXPECT_TRUE(js_sub->acked_stream_seqs.empty());
    EXPECT_TRUE(js_sub->termed_stream_seqs.empty());
    EXPECT_TRUE(js_sub->nakked_stream_seqs.empty());
}

// --- Backpressure-adaptive dispatch (pstree + columnar only - see worker_pool.hpp's m_engine
// comment). The peek is a non-mutating heuristic; the real, authoritative decision is still the
// identical try_reserve_publish_capacity() check both the direct and adaptive paths share - see
// worker_loop()'s own comment for why, under the exact threshold comparisons used here
// (peek: `current >= cap`; real: `current + this_message's_estimate > cap`), "the peek predicts
// pressure" mathematically implies "the real check also rejects" for any message with a positive
// estimate - meaning the "predicted pressure but kept anyway" fallback branch is a genuine,
// race-dependent edge case in real concurrent operation, not something constructible on demand
// through this test's single-threaded, controlled setup. What IS directly, deterministically
// testable here: (1) pstree+columnar still publishes correctly end to end when
// adaptive-eligible but NOT under pressure (the common case - confirms the new m_engine/
// adaptive_eligible plumbing doesn't disturb it), and (2) the gate-drop branch's own observable
// contract (no publish, no write, but processed/matched stats still reflect the count pass that
// genuinely ran) - both real, load-bearing regression guards for this change even without a
// racy misprediction scenario.

TEST(worker_pool, pstree_columnar_publishes_normally_when_adaptive_eligible_but_not_under_pressure) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.engine = sidecar::engine_type::pstree;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(
        cfg.attributes, cfg.output_prefix, worker_log(), sidecar::engine_type::pstree);
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    std::string last_wire;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        write_raw_calls.fetch_add(1);
        last_wire.assign(data.data(), data.size());
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    // Row 0 (5) doesn't match; rows 1 and 2 (42, 100) do - same shape as
    // columnar_batch_matches_each_row_independently_and_writes_once above, just on pstree with
    // ample publish capacity (worker_config()'s defaults), so the peek never trips and this
    // exercises adaptive_eligible=true with likely_under_pressure=false throughout.
    ASSERT_TRUE(pool.enqueue(columnar_payload({5, 42, 100}), /*columnar=*/true));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published >= 2; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.processed, 1u);
    EXPECT_EQ(stats.matched, 2u);
    EXPECT_EQ(stats.published, 2u);
    EXPECT_EQ(write_raw_calls.load(), 1);
    EXPECT_NE(last_wire.find("PUB output.1 "), std::string::npos);
}

TEST(worker_pool, adaptive_gate_drop_prevents_publish_and_write) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.engine = sidecar::engine_type::pstree;
    cfg.publish_max_inflight = 0;  // forces the peek (and the real check, identically) to reject
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(
        cfg.attributes, cfg.output_prefix, worker_log(), sidecar::engine_type::pstree);
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    conn->on_write_raw = [&](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        write_raw_calls.fetch_add(1);
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(columnar_payload({5, 42, 100}), /*columnar=*/true));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().publish_tasks_dropped > 0; }, std::chrono::seconds(2)));
    // Give the (absent) publish coroutine a moment it can't use - same pattern as
    // publish_bytes_backpressure_drops_when_estimated_size_exceeds_cap above.
    ioc.restart();
    ioc.run_for(std::chrono::milliseconds(50));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.published, 0u);
    EXPECT_EQ(stats.publish_inflight, 0u);
    EXPECT_EQ(stats.publish_inflight_bytes, 0u);
    EXPECT_EQ(write_raw_calls.load(), 0)
        << "the adaptive gate must reject before deserialize_and_match_columnar()'s real match "
           "ever runs, so no publish work should ever reach the connection";
}

// A batch where NOTHING matches needs no publish capacity at all, so it must not be counted as a
// backpressure drop even when the pool looks saturated (publish_max_inflight = 0 forces the
// adaptive peek, and any reservation, to reject). It used to be: the count pass reserved
// 0 bytes but still needed a task slot, failed, and recorded a drop (leaving a JetStream
// message unacked for redelivery) where the normal no-match path acks it.
TEST(worker_pool, adaptive_no_match_under_pressure_is_not_counted_as_dropped) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.engine = sidecar::engine_type::pstree;
    cfg.publish_max_inflight = 0;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(
        cfg.attributes, cfg.output_prefix, worker_log(), sidecar::engine_type::pstree);
    subscriptions.subscribe("value > 1000", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(columnar_payload({5, 42, 100}), /*columnar=*/true));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().processed > 0; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.publish_tasks_dropped, 0u)
        << "a message with no matches must not be recorded as a backpressure drop";
    EXPECT_EQ(stats.published, 0u);
    EXPECT_EQ(stats.publish_inflight, 0u);
}

TEST(worker_pool, adaptive_gate_drop_matched_and_processed_stats_reflect_count_pass) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.engine = sidecar::engine_type::pstree;
    cfg.publish_max_inflight = 0;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(
        cfg.attributes, cfg.output_prefix, worker_log(), sidecar::engine_type::pstree);
    subscriptions.subscribe("value > 10", "client-1");

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, nullptr, worker_log());
    pool.start();
    // Row 0 (5) doesn't match, rows 1/2 (42, 100) do - the count pass must report matched=2 here,
    // the exact value deserialize_and_match_columnar() itself would have reported had it run -
    // proving the gate-drop branch's stats aren't just left at zero or some placeholder.
    ASSERT_TRUE(pool.enqueue(columnar_payload({5, 42, 100}), /*columnar=*/true));

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().publish_tasks_dropped > 0; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.processed, 1u)
        << "processed must still increment on a gate-drop, same as the direct path's own drop "
           "branch - this message genuinely was dequeued and attempted";
    EXPECT_EQ(stats.matched, 2u)
        << "matched must reflect the count pass's own exact row count, matching what the real "
           "path would have reported for the same input";
    EXPECT_EQ(stats.publish_tasks_dropped, 1u);
}

// --- Batched publish hand-off (worker_pool::submit_publish_job / drain_publish_jobs) ---

TEST(worker_pool, messages_matched_before_the_io_thread_runs_share_one_write) {
    // Workers match every message while the io_context is not being run, so all of them sit in
    // the hand-off queue when the single scheduled drain starts: their frames must go out in one
    // write_raw(), with every per-message counter still right.
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.publish_max_inflight = 64;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    std::string all_wire;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        write_raw_calls.fetch_add(1);
        all_wire.append(data.data(), data.size());
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    constexpr int kMessages = 20;
    for (int i = 0; i < kMessages; ++i) ASSERT_TRUE(pool.enqueue(matching_payload(100 + i)));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (pool.get_stats().processed < kMessages && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(pool.get_stats().processed, static_cast<uint64_t>(kMessages));
    EXPECT_EQ(pool.get_stats().publish_inflight, static_cast<std::size_t>(kMessages))
        << "nothing is released before the I/O thread writes it";

    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().published >= kMessages; }, std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.published, static_cast<uint64_t>(kMessages));
    EXPECT_EQ(stats.publish_failures, 0u);
    EXPECT_EQ(stats.publish_inflight, 0u);
    EXPECT_EQ(stats.publish_inflight_bytes, 0u);
    EXPECT_EQ(write_raw_calls.load(), 1);
    for (int i = 0; i < kMessages; ++i) {
        auto frame = std::string("PUB output.1 ");
        auto body = matching_payload(100 + i);
        frame += std::to_string(body.size()) + "\r\n" + std::string(body.begin(), body.end()) + "\r\n";
        EXPECT_NE(all_wire.find(frame), std::string::npos) << "message " << i;
    }
}

TEST(worker_pool, a_failed_write_fails_only_the_messages_whose_frames_it_carried) {
    // publish_chunk_bytes = 1 makes every frame its own write; the second write fails. Only the
    // second message may count as failed and stay unacked - the first was already written and
    // the third gets its own, successful write - exactly as when each message had its own
    // publish coroutine.
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.worker_threads = 1; // one producer keeps hand-off order = enqueue order
    cfg.publish_chunk_bytes = 1;
    cfg.publish_max_inflight = 16;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    conn->on_write_raw = [&](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        if (write_raw_calls.fetch_add(1) == 1) {
            co_return nats_asio::status(nats_asio::error_code::connection_closed);
        }
        co_return nats_asio::status{};
    };
    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    for (uint64_t seq = 1; seq <= 3; ++seq) {
        const int v = 40 + static_cast<int>(seq);
        ASSERT_TRUE(pool.enqueue(matching_payload(v), js_message_with(seq, matching_payload(v)), js_sub));
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (pool.get_stats().processed < 3 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().publish_inflight == 0 && js_sub->acked_stream_seqs.size() >= 2; },
        std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(write_raw_calls.load(), 3);
    EXPECT_EQ(stats.published, 2u);
    EXPECT_EQ(stats.publish_failures, 1u);
    EXPECT_EQ(stats.publish_inflight_bytes, 0u);
    EXPECT_EQ(js_sub->acked_stream_seqs, (std::vector<uint64_t>{1, 3}));
}

TEST(worker_pool, a_failure_in_a_later_chunk_fails_the_whole_message_and_the_next_one_shares_nothing) {
    // A 20-way fan-out message spans several chunks; its last chunk's write fails, and that
    // chunk also carries the start of nothing else. The fan-out message must count as one
    // failure with none of its frames counted as published and no ack; the next message, written
    // afterwards, publishes and acks normally.
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.worker_threads = 1;
    cfg.publish_chunk_bytes = 100;
    cfg.publish_max_inflight = 16;
    cfg.input_queue_max_bytes = 1 << 20;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    constexpr int kNumSubs = 20;
    for (int i = 0; i < kNumSubs; ++i) {
        subscriptions.subscribe("value > " + std::to_string(i * 1000), "client-" + std::to_string(i));
    }

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::vector<std::string> writes;
    bool failed_once = false;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        std::string w(data.data(), data.size());
        writes.push_back(w);
        // The fan-out message's frames are the only ones for output.20.
        if (!failed_once && w.find("PUB output.20 ") != std::string::npos) {
            failed_once = true;
            co_return nats_asio::status(nats_asio::error_code::connection_closed);
        }
        co_return nats_asio::status{};
    };
    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(1000000), js_message_with(1, matching_payload(1000000)), js_sub));
    ASSERT_TRUE(pool.enqueue(matching_payload(5), js_message_with(2, matching_payload(5)), js_sub));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (pool.get_stats().processed < 2 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().publish_inflight == 0 && !js_sub->acked_stream_seqs.empty(); },
        std::chrono::seconds(2)));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_TRUE(failed_once);
    EXPECT_GT(writes.size(), 2u);
    EXPECT_EQ(stats.publish_failures, 1u);
    EXPECT_EQ(stats.published, 1u) << "only the second message's single frame";
    EXPECT_EQ(stats.publish_inflight_bytes, 0u);
    EXPECT_EQ(js_sub->acked_stream_seqs, (std::vector<uint64_t>{2}));
}

TEST(worker_pool, hand_off_loses_nothing_while_workers_and_the_io_thread_race) {
    // Four workers hand off while this thread runs the io_context, so the drain repeatedly
    // empties the queue and clears its scheduled flag while workers are enqueueing - the window
    // a lost wake-up would sit in. Every message must still be written exactly once.
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.worker_threads = 4;
    cfg.publish_max_inflight = 1 << 20;
    cfg.input_queue_max_messages = 1 << 20;
    cfg.input_queue_max_bytes = 1 << 26;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::size_t frames_written = 0;
    conn->on_write_raw = [&](std::span<const char> data) -> asio::awaitable<nats_asio::status> {
        std::string_view w(data.data(), data.size());
        for (auto p = w.find("PUB "); p != std::string_view::npos; p = w.find("PUB ", p + 4)) ++frames_written;
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    constexpr int kMessages = 20000;
    std::thread producer([&] {
        for (int i = 0; i < kMessages; ++i) {
            while (!pool.enqueue(matching_payload(11 + (i % 1000)))) std::this_thread::yield();
            if (i % 97 == 0) std::this_thread::sleep_for(std::chrono::microseconds(50));
        }
    });
    const bool done = drive_until(
        ioc, [&] { return pool.get_stats().published >= kMessages; }, std::chrono::seconds(20));
    producer.join();
    ASSERT_TRUE(done) << "published " << pool.get_stats().published;
    pool.stop();
    ioc.restart();
    ioc.run_for(std::chrono::milliseconds(20));

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.published, static_cast<uint64_t>(kMessages));
    EXPECT_EQ(frames_written, static_cast<std::size_t>(kMessages));
    EXPECT_EQ(stats.publish_inflight, 0u);
    EXPECT_EQ(stats.publish_inflight_bytes, 0u);
}

TEST(worker_pool, a_failed_write_also_fails_earlier_messages_buffered_in_it) {
    // A one-frame message is buffered, then a fan-out message fills the chunk and triggers the
    // write - which fails. That write carried the first message's frame too, so both messages
    // must count as failed and stay unacked.
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.worker_threads = 1;
    cfg.publish_chunk_bytes = 100;
    cfg.publish_max_inflight = 16;
    cfg.input_queue_max_bytes = 1 << 20;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    constexpr int kNumSubs = 20;
    for (int i = 0; i < kNumSubs; ++i) {
        subscriptions.subscribe("value > " + std::to_string(i * 1000), "client-" + std::to_string(i));
    }

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    std::atomic<int> write_raw_calls{0};
    conn->on_write_raw = [&](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        if (write_raw_calls.fetch_add(1) == 0) {
            co_return nats_asio::status(nats_asio::error_code::connection_closed);
        }
        co_return nats_asio::status{};
    };
    auto js_sub = std::make_shared<sidecar_test::fake_js_subscription>();

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    ASSERT_TRUE(pool.enqueue(matching_payload(5), js_message_with(1, matching_payload(5)), js_sub));
    ASSERT_TRUE(pool.enqueue(matching_payload(1000000), js_message_with(2, matching_payload(1000000)), js_sub));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (pool.get_stats().processed < 2 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(drive_until(
        ioc, [&] { return pool.get_stats().publish_inflight == 0; }, std::chrono::seconds(2)));
    ioc.restart();
    ioc.run_for(std::chrono::milliseconds(20));
    pool.stop();

    auto stats = pool.get_stats();
    EXPECT_EQ(stats.publish_failures, 2u);
    EXPECT_EQ(stats.published, 0u);
    EXPECT_TRUE(js_sub->acked_stream_seqs.empty());
}

TEST(worker_pool, every_burst_is_fully_published_without_a_later_message_to_flush_it) {
    // A lost wake-up in the hand-off (a job enqueued just as the drain decides the queue is
    // empty) heals on the next message, so only the LAST message of a burst would stay stuck.
    // Many short concurrent bursts, each required to finish before the next starts, give that
    // window many chances to show up.
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.worker_threads = 4;
    cfg.publish_max_inflight = 1 << 20;
    cfg.input_queue_max_messages = 1 << 20;
    cfg.input_queue_max_bytes = 1 << 26;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    subscriptions.subscribe("value > 10", "client-1");

    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->on_write_raw = [](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        co_return nats_asio::status{};
    };

    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    pool.start();
    std::atomic<bool> stop_io{false};
    std::thread io([&] {
        auto guard = asio::make_work_guard(ioc);
        while (!stop_io.load()) ioc.run_for(std::chrono::milliseconds(5));
    });
    constexpr int kBursts = 3000, kBurst = 4;
    int stuck_burst = -1;
    for (int b = 0; b < kBursts && stuck_burst < 0; ++b) {
        for (int i = 0; i < kBurst; ++i) ASSERT_TRUE(pool.enqueue(matching_payload(11 + i)));
        const uint64_t want = static_cast<uint64_t>(b + 1) * kBurst;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
        while (pool.get_stats().published < want) {
            if (std::chrono::steady_clock::now() > deadline) { stuck_burst = b; break; }
            std::this_thread::yield();
        }
    }
    stop_io.store(true);
    io.join();
    pool.stop();
    EXPECT_EQ(stuck_burst, -1) << "a burst's last message was never written";
    EXPECT_EQ(pool.get_stats().publish_inflight, 0u);
}

namespace {

// Holds every worker thread at its first log line ("Worker N started", debug) until `gate` opens,
// so a test can fill the queue without any of it being processed.
class worker_gate_sink : public spdlog::sinks::sink {
public:
    std::latch gate{1};

    void log(const spdlog::details::log_msg& msg) override {
        if (msg.level == spdlog::level::debug &&
            std::string_view(msg.payload.data(), msg.payload.size()).ends_with("started")) {
            gate.wait();
        }
    }
    void flush() override {}
    void set_pattern(const std::string&) override {}
    void set_formatter(std::unique_ptr<spdlog::formatter>) override {}
};

struct drain_result {
    bool drained = false;
    sidecar::worker_pool::stats stats;
};

// Queues `count` messages, each with one match, then drains a pool that allows only one
// publication in flight. Each write takes `write_delay`.
drain_result drain_deep_queue(bool columnar, int count, std::chrono::milliseconds write_delay,
                              std::chrono::milliseconds timeout) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    cfg.engine = sidecar::engine_type::pstree;
    cfg.input_queue_max_bytes = 1024 * 1024;
    cfg.publish_max_inflight = 1;
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(
        cfg.attributes, cfg.output_prefix, worker_log(), cfg.engine);
    subscriptions.subscribe("value > 10", "client-1");
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->on_write_raw = [&](std::span<const char>) -> asio::awaitable<nats_asio::status> {
        asio::steady_timer timer(co_await asio::this_coro::executor, write_delay);
        co_await timer.async_wait(asio::use_awaitable);
        co_return nats_asio::status{};
    };

    auto sink = std::make_shared<worker_gate_sink>();
    auto log = std::make_shared<spdlog::logger>("gated", sink);
    log->set_level(spdlog::level::debug);
    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, log);
    pool.start();
    for (int i = 0; i < count; ++i) {
        EXPECT_TRUE(pool.enqueue(columnar ? columnar_payload({5, 42}) : matching_payload(42),
                                 columnar));
    }

    drain_result result;
    asio::co_spawn(ioc, [&]() -> asio::awaitable<void> {
        result.drained = co_await pool.drain(timeout);
        EXPECT_TRUE(co_await pool.wait_for_publications(std::chrono::seconds(5)));
    }, asio::detached);
    // Runs once drain() is waiting for the workers.
    asio::post(ioc, [&] { sink->gate.count_down(); });
    ioc.run_for(std::chrono::seconds(30));
    EXPECT_FALSE(pool.enqueue(matching_payload(42))) << "intake stays closed";
    result.stats = pool.get_stats();
    return result;
}

} // namespace

// At shutdown the queue used to be matched while the I/O thread was blocked waiting for the
// workers: the publish limits filled up and every further match was dropped.
TEST(worker_pool, drain_publishes_the_whole_queue_whatever_the_publish_limits) {
    // Columnar on pstree goes through the adaptive count pass, which has its own drop decision.
    for (bool columnar : {false, true}) {
        auto [drained, stats] = drain_deep_queue(columnar, 200, std::chrono::milliseconds(0),
                                                 std::chrono::seconds(20));
        EXPECT_TRUE(drained) << "columnar " << columnar;
        EXPECT_EQ(stats.processed, 200u) << "columnar " << columnar;
        EXPECT_EQ(stats.published, 200u) << "columnar " << columnar;
        EXPECT_EQ(stats.publish_tasks_dropped, 0u) << "columnar " << columnar;
        EXPECT_EQ(stats.publish_inflight, 0u);
        EXPECT_EQ(stats.publish_inflight_bytes, 0u);
    }
}

// Workers waiting for capacity that doesn't come must not keep the process from exiting.
TEST(worker_pool, drain_gives_up_at_its_timeout) {
    auto [drained, stats] = drain_deep_queue(false, 20, std::chrono::milliseconds(500),
                                             std::chrono::milliseconds(50));
    EXPECT_FALSE(drained);
    EXPECT_EQ(stats.processed, 20u);
    EXPECT_GT(stats.publish_tasks_dropped, 0u);
    EXPECT_EQ(stats.published + stats.publish_tasks_dropped, 20u);
    EXPECT_EQ(stats.publish_inflight, 0u);
}

TEST(worker_pool, drain_without_start_or_after_stop_returns_at_once) {
    asio::io_context ioc(1);
    auto cfg = worker_config();
    sidecar::attribute_schema schema(cfg.attributes);
    sidecar::subscription_manager subscriptions(cfg.attributes, cfg.output_prefix, worker_log());
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::worker_pool pool(ioc, cfg, schema, subscriptions, conn, worker_log());
    EXPECT_TRUE(sidecar_test::run_to_completion<bool>(ioc, pool.drain(std::chrono::seconds(1))));
    pool.start();
    pool.stop();
    EXPECT_TRUE(sidecar_test::run_to_completion<bool>(ioc, pool.drain(std::chrono::seconds(1))));
}

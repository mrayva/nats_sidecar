#include "lease_manager.hpp"
#include "subscription_manager.hpp"
#include "fake_connection.hpp"
#include "asio_test_helpers.hpp"
#include <asio/co_spawn.hpp>
#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>
#include <asio/use_awaitable.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <spdlog/sinks/null_sink.h>
#include <algorithm>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>

namespace sidecar {

// Mirrors sidecar_engine_test_access in test_sidecar_lifecycle.cpp: grants
// tests access to lease_manager's private reconcile_once(), which is the
// factored-out body of cleanup_loop()'s per-cycle reconciliation pass. This
// lets a test drive one reconciliation immediately instead of waiting on a
// real check-interval timer.
struct lease_manager_test_access {
    static asio::awaitable<void> reconcile_once(lease_manager& lm) {
        return lm.reconcile_once();
    }
    static asio::awaitable<bool> restore_leases(lease_manager& lm) {
        return lm.restore_leases();
    }
    static void set_restore_retry_delay(lease_manager& lm, std::chrono::milliseconds d) {
        lm.m_restore_retry_delay = d;
    }
    static void set_reconcile_retry_delay(lease_manager& lm, std::chrono::milliseconds d) {
        lm.m_reconcile_retry_delay = d;
    }
};

} // namespace sidecar

namespace {

auto make_log() {
    return std::make_shared<spdlog::logger>(
        "lease-test", std::make_shared<spdlog::sinks::null_sink_mt>());
}

std::vector<sidecar::attribute_def> sample_attributes() {
    return {{"temperature", sidecar::attribute_type::float_val}};
}

using sidecar_test::run_to_completion;
using sidecar_test::run_void_to_completion;

nats_asio::message json_message(const nlohmann::json& body) {
    nats_asio::message msg;
    auto s = body.dump();
    msg.payload.assign(s.begin(), s.end());
    return msg;
}

} // namespace

// --- fake_connection::kv_keys(bucket, pattern, timeout) ---
//
// Exercises the wildcard matcher added alongside iconnection's new
// pattern-aware kv_keys() overload - nothing in production code calls the
// pattern form yet (lease_manager only ever calls the plain kv_keys(bucket,
// timeout)), so without these it would be untested, hand-written logic.

TEST(fake_connection_kv_keys, literal_pattern_matches_only_that_key) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->kv_store[sidecar_test::fake_connection::kv_key("b", "alice.1")] = {};
    conn->kv_store[sidecar_test::fake_connection::kv_key("b", "bob.1")] = {};

    auto [keys, status] = run_to_completion<
        std::pair<std::vector<std::string>, nats_asio::status>>(
        ioc, conn->kv_keys("b", "alice.1", std::chrono::seconds(5)));

    EXPECT_TRUE(status.ok());
    EXPECT_EQ(keys, std::vector<std::string>{"alice.1"});
}

TEST(fake_connection_kv_keys, star_matches_exactly_one_token) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->kv_store[sidecar_test::fake_connection::kv_key("b", "alice.1")] = {};
    conn->kv_store[sidecar_test::fake_connection::kv_key("b", "alice.2")] = {};
    conn->kv_store[sidecar_test::fake_connection::kv_key("b", "alice.1.extra")] = {};
    conn->kv_store[sidecar_test::fake_connection::kv_key("b", "bob.1")] = {};

    auto [keys, status] = run_to_completion<
        std::pair<std::vector<std::string>, nats_asio::status>>(
        ioc, conn->kv_keys("b", "alice.*", std::chrono::seconds(5)));

    ASSERT_TRUE(status.ok());
    std::sort(keys.begin(), keys.end());
    EXPECT_EQ(keys, (std::vector<std::string>{"alice.1", "alice.2"}));
}

TEST(fake_connection_kv_keys, gt_matches_remaining_tokens) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->kv_store[sidecar_test::fake_connection::kv_key("b", "alice.1")] = {};
    conn->kv_store[sidecar_test::fake_connection::kv_key("b", "alice.1.extra")] = {};
    conn->kv_store[sidecar_test::fake_connection::kv_key("b", "bob.1")] = {};

    auto [keys, status] = run_to_completion<
        std::pair<std::vector<std::string>, nats_asio::status>>(
        ioc, conn->kv_keys("b", "alice.>", std::chrono::seconds(5)));

    ASSERT_TRUE(status.ok());
    std::sort(keys.begin(), keys.end());
    EXPECT_EQ(keys, (std::vector<std::string>{"alice.1", "alice.1.extra"}));
}

TEST(fake_connection_kv_keys, excludes_deleted_entries_and_other_buckets) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    conn->kv_store[sidecar_test::fake_connection::kv_key("b", "alice.1")] =
        {{}, 1, {}, nats_asio::kv_entry::operation::del};
    conn->kv_store[sidecar_test::fake_connection::kv_key("other", "alice.1")] = {};

    auto [keys, status] = run_to_completion<
        std::pair<std::vector<std::string>, nats_asio::status>>(
        ioc, conn->kv_keys("b", "alice.*", std::chrono::seconds(5)));

    ASSERT_TRUE(status.ok());
    EXPECT_TRUE(keys.empty());
}

TEST(lease_manager, persist_lease_stores_record_in_kv_store) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "leases", /*ttl=*/60, /*check_interval=*/60,
                              make_log());

    bool ok = run_to_completion<bool>(
        ioc, lm.persist_lease(1, "temperature > 30.0", "client-1"));
    EXPECT_TRUE(ok);

    auto it = conn->kv_store.find(sidecar_test::fake_connection::kv_key("leases", "1.client-1"));
    ASSERT_NE(it, conn->kv_store.end());
    EXPECT_EQ(it->second.op, nats_asio::kv_entry::operation::put);
}

TEST(lease_manager, delete_lease_marks_record_deleted) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "leases", 60, 60, make_log());

    ASSERT_TRUE(run_to_completion<bool>(ioc, lm.persist_lease(1, "temperature > 30.0", "client-1")));
    auto deleted = run_to_completion<sidecar::lease_delete_result>(ioc, lm.delete_lease(1, "client-1"));
    EXPECT_EQ(deleted, sidecar::lease_delete_result::deleted);

    auto it = conn->kv_store.find(sidecar_test::fake_connection::kv_key("leases", "1.client-1"));
    ASSERT_NE(it, conn->kv_store.end());
    EXPECT_EQ(it->second.op, nats_asio::kv_entry::operation::del);
}

// Regression test for a real usability gap found while reviewing the client protocol: deleting an
// already-deleted key returns nats_asio::error_code::key_not_found (a real failure status, not
// success) - delete_lease() must treat that specific failure as success anyway, so a caller
// (sidecar.cpp's on_unsubscribe_request) can safely repeat/retry an unsubscribe the same way
// subscribe is already documented as safe to repeat, instead of getting a hard error for an
// outcome ("this lease is gone") it already wanted.
TEST(lease_manager, delete_lease_on_already_deleted_key_still_succeeds) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "leases", 60, 60, make_log());

    ASSERT_TRUE(run_to_completion<bool>(ioc, lm.persist_lease(1, "temperature > 30.0", "client-1")));
    ASSERT_EQ(run_to_completion<sidecar::lease_delete_result>(ioc, lm.delete_lease(1, "client-1")),
              sidecar::lease_delete_result::deleted);

    auto deleted_again = run_to_completion<sidecar::lease_delete_result>(ioc, lm.delete_lease(1, "client-1"));
    EXPECT_EQ(deleted_again, sidecar::lease_delete_result::deleted)
        << "deleting an already-gone lease must succeed, not error";
}

// This is the exact scenario broken by the nats_asio kv_get bug found during
// dependency review: a lease's KV entry is genuinely gone (expired/deleted
// server-side), and reconciliation must treat that as key_not_found and
// remove the in-memory subscription lease - not silently treat it as "still
// alive" and keep refreshing it forever.
TEST(lease_manager, reconcile_removes_subscription_when_lease_expired_on_server) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "leases", 60, 60, make_log());

    uint64_t sub_id = sub_mgr.subscribe("temperature > 30.0", "client-1");
    ASSERT_TRUE(run_to_completion<bool>(
        ioc, lm.persist_lease(sub_id, "temperature > 30.0", "client-1")));
    ASSERT_EQ(sub_mgr.active_count(), 1u);

    // Simulate server-side TTL expiry: the KV entry is just gone.
    conn->kv_store.erase(sidecar_test::fake_connection::kv_key("leases", "1.client-1"));

    ASSERT_TRUE(run_void_to_completion(ioc, sidecar::lease_manager_test_access::reconcile_once(lm)));

    EXPECT_EQ(sub_mgr.active_count(), 0u);
}

TEST(lease_manager, reconcile_keeps_subscription_when_lease_still_present) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "leases", 60, 60, make_log());

    uint64_t sub_id = sub_mgr.subscribe("temperature > 30.0", "client-1");
    ASSERT_TRUE(run_to_completion<bool>(
        ioc, lm.persist_lease(sub_id, "temperature > 30.0", "client-1")));
    ASSERT_EQ(sub_mgr.active_count(), 1u);

    // Lease is still present server-side - reconciliation must not remove it.
    ASSERT_TRUE(run_void_to_completion(ioc, sidecar::lease_manager_test_access::reconcile_once(lm)));

    EXPECT_EQ(sub_mgr.active_count(), 1u);
}

// --- Races between reconciliation / unsubscribe and a concurrent renewal ---
// Everything runs on one I/O thread, but reconcile_once() and delete_lease() suspend while their
// KV request is in flight, and a subscribe request for the same lease can run to completion in
// that window. A stale "not found" (or a delete the renewal has since overwritten) must not
// remove a lease that KV now holds again.

TEST(lease_manager, reconcile_keeps_a_lease_renewed_while_its_lookup_was_in_flight) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "leases", 60, 60, make_log());

    const std::string expr = "temperature > 30.0";
    uint64_t sub_id = sub_mgr.subscribe(expr, "client-1");
    ASSERT_TRUE(run_to_completion<bool>(ioc, lm.persist_lease(sub_id, expr, "client-1")));
    const auto kv = sidecar_test::fake_connection::kv_key("leases", "1.client-1");

    // The lease has just expired server-side, so the lookup is answered "not found"...
    conn->kv_store.erase(kv);
    bool renewed = false;
    conn->before_kv_reply = [&](std::string_view op, std::string_view, std::string_view)
        -> asio::awaitable<void> {
        if (op != "get" || renewed) co_return;
        renewed = true;
        // ...and while that answer is in flight the client renews (on_subscribe_request's
        // sequence: in-memory subscribe, then persist_lease).
        sub_mgr.subscribe(expr, "client-1");
        EXPECT_TRUE(co_await lm.persist_lease(sub_id, expr, "client-1"));
    };
    ASSERT_TRUE(run_void_to_completion(ioc, sidecar::lease_manager_test_access::reconcile_once(lm)));
    ASSERT_TRUE(renewed);
    conn->before_kv_reply = nullptr;

    ASSERT_NE(conn->kv_store.find(kv), conn->kv_store.end()) << "renewal must be in KV";
    EXPECT_EQ(sub_mgr.active_count(), 1u)
        << "stale not-found removed a subscription whose lease KV holds again";

    // And the lease is still tracked: once it really expires, the next pass removes it.
    ASSERT_TRUE(run_void_to_completion(ioc, sidecar::lease_manager_test_access::reconcile_once(lm)));
    EXPECT_EQ(sub_mgr.active_count(), 1u);
    conn->kv_store.erase(kv);
    ASSERT_TRUE(run_void_to_completion(ioc, sidecar::lease_manager_test_access::reconcile_once(lm)));
    EXPECT_EQ(sub_mgr.active_count(), 0u);
}

// Unsubscribe and re-subscribe for the same lease in flight together: the delete reached KV
// first, the renewal's put after it, so KV ends up holding the lease - the subscription must
// survive, and delete_lease() says so instead of reporting a plain success.
TEST(lease_manager, delete_lease_reports_superseded_when_renewed_while_in_flight) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "leases", 60, 60, make_log());

    const std::string expr = "temperature > 30.0";
    uint64_t sub_id = sub_mgr.subscribe(expr, "client-1");
    ASSERT_TRUE(run_to_completion<bool>(ioc, lm.persist_lease(sub_id, expr, "client-1")));
    const auto kv = sidecar_test::fake_connection::kv_key("leases", "1.client-1");

    bool renewed = false;
    conn->before_kv_reply = [&](std::string_view op, std::string_view, std::string_view)
        -> asio::awaitable<void> {
        if (op != "delete" || renewed) co_return;
        renewed = true;
        sub_mgr.subscribe(expr, "client-1");
        EXPECT_TRUE(co_await lm.persist_lease(sub_id, expr, "client-1"));
    };
    auto result = run_to_completion<sidecar::lease_delete_result>(ioc, lm.delete_lease(sub_id, "client-1"));
    ASSERT_TRUE(renewed);
    conn->before_kv_reply = nullptr;

    EXPECT_EQ(result, sidecar::lease_delete_result::superseded);
    ASSERT_EQ(conn->kv_store.at(kv).op, nats_asio::kv_entry::operation::put);

    // Still tracked by reconciliation (delete_lease must not have dropped it).
    conn->kv_store.erase(kv);
    ASSERT_TRUE(run_void_to_completion(ioc, sidecar::lease_manager_test_access::reconcile_once(lm)));
    EXPECT_EQ(sub_mgr.active_count(), 0u);
}

// --- start() / ensure_bucket() ---

TEST(lease_manager, start_creates_bucket_when_stream_is_missing) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "test-leases", 60, 60, make_log());

    conn->on_request = [](std::string_view subject, std::span<const char>, std::chrono::milliseconds)
        -> asio::awaitable<std::pair<nats_asio::message, nats_asio::status>> {
        if (subject == "$JS.API.STREAM.INFO.KV_test-leases") {
            co_return std::pair{json_message({{"error", {{"code", 404}}}}), nats_asio::status{}};
        }
        if (subject == "$JS.API.STREAM.CREATE.KV_test-leases") {
            co_return std::pair{json_message(nlohmann::json::object()), nats_asio::status{}};
        }
        co_return std::pair{nats_asio::message{}, nats_asio::status(nats_asio::error_code::not_found)};
    };

    EXPECT_TRUE(run_to_completion<bool>(ioc, lm.start()));
}

TEST(lease_manager, start_creates_bucket_with_configured_replicas) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "test-leases", 60, 60, make_log(),
                              /*replicas=*/3);

    nlohmann::json created;
    conn->on_request = [&created](std::string_view subject, std::span<const char> payload,
                                  std::chrono::milliseconds)
        -> asio::awaitable<std::pair<nats_asio::message, nats_asio::status>> {
        if (subject == "$JS.API.STREAM.INFO.KV_test-leases") {
            co_return std::pair{json_message({{"error", {{"code", 404}}}}), nats_asio::status{}};
        }
        if (subject == "$JS.API.STREAM.CREATE.KV_test-leases") {
            created = nlohmann::json::parse(std::string_view(payload.data(), payload.size()));
            co_return std::pair{json_message(nlohmann::json::object()), nats_asio::status{}};
        }
        co_return std::pair{nats_asio::message{}, nats_asio::status(nats_asio::error_code::not_found)};
    };

    EXPECT_TRUE(run_to_completion<bool>(ioc, lm.start()));
    EXPECT_EQ(created.value("num_replicas", 0), 3);
}

TEST(lease_manager, start_accepts_existing_bucket_with_matching_config) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "test-leases", /*ttl=*/60, 60, make_log());

    const uint64_t expected_max_age = 60ULL * 1'000'000'000ULL;  // ttl_seconds -> ns
    conn->on_request = [expected_max_age](
                           std::string_view subject, std::span<const char>, std::chrono::milliseconds)
        -> asio::awaitable<std::pair<nats_asio::message, nats_asio::status>> {
        if (subject == "$JS.API.STREAM.INFO.KV_test-leases") {
            co_return std::pair{
                json_message({{"config", {{"max_age", expected_max_age},
                                          {"max_msgs_per_subject", 1},
                                          {"subjects", {"$KV.test-leases.>"}}}}}),
                nats_asio::status{}};
        }
        co_return std::pair{nats_asio::message{}, nats_asio::status(nats_asio::error_code::not_found)};
    };

    EXPECT_TRUE(run_to_completion<bool>(ioc, lm.start()));
}

TEST(lease_manager, start_refuses_existing_bucket_with_mismatched_ttl) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "test-leases", /*ttl=*/60, 60, make_log());

    // Bucket exists, but its max_age (a prior, different TTL) doesn't match
    // this process's configured lease_ttl_seconds - startup must refuse
    // rather than silently operating against a mismatched bucket.
    conn->on_request = [](std::string_view subject, std::span<const char>, std::chrono::milliseconds)
        -> asio::awaitable<std::pair<nats_asio::message, nats_asio::status>> {
        if (subject == "$JS.API.STREAM.INFO.KV_test-leases") {
            co_return std::pair{
                json_message({{"config", {{"max_age", 1},
                                          {"max_msgs_per_subject", 1},
                                          {"subjects", {"$KV.test-leases.>"}}}}}),
                nats_asio::status{}};
        }
        co_return std::pair{nats_asio::message{}, nats_asio::status(nats_asio::error_code::not_found)};
    };

    EXPECT_FALSE(run_to_completion<bool>(ioc, lm.start()));
}

// Reconcile and restore issue their kv_gets concurrently (bounded): replies held open by the
// hook below pile up, and every lease is still judged on its own reply - expired ones dropped,
// live ones kept, and a restart restores exactly the live ones.
namespace {
struct in_flight_probe {
    std::size_t now = 0;
    std::size_t max = 0;
    std::function<asio::awaitable<void>(std::string_view, std::string_view, std::string_view)>
    hook(asio::io_context& ioc) {
        return [this, &ioc](std::string_view op, std::string_view, std::string_view)
                   -> asio::awaitable<void> {
            if (op != "get") co_return;
            max = std::max(max, ++now);
            asio::steady_timer t(ioc, std::chrono::milliseconds(1));
            co_await t.async_wait(asio::use_awaitable);
            --now;
        };
    }
};
} // namespace

TEST(lease_manager, reconcile_and_restore_look_up_leases_concurrently) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "leases", 60, 60, make_log());

    constexpr std::size_t kLeases = 300;
    std::vector<uint64_t> ids;
    for (std::size_t i = 0; i < kLeases; ++i) {
        const std::string expr = "temperature > " + std::to_string(i) + ".5";
        ids.push_back(sub_mgr.subscribe(expr, "client-1"));
        ASSERT_TRUE(run_to_completion<bool>(ioc, lm.persist_lease(ids.back(), expr, "client-1")));
    }
    // Every third lease expires server-side.
    std::size_t expired = 0;
    for (std::size_t i = 0; i < kLeases; i += 3) {
        conn->kv_store.erase(sidecar_test::fake_connection::kv_key(
            "leases", std::to_string(ids[i]) + ".client-1"));
        ++expired;
    }

    in_flight_probe probe;
    conn->before_kv_reply = probe.hook(ioc);
    ASSERT_TRUE(run_void_to_completion(ioc, sidecar::lease_manager_test_access::reconcile_once(lm),
                                       std::chrono::seconds(20)));
    EXPECT_GT(probe.max, 1u) << "lookups never overlapped";
    EXPECT_LE(probe.max, 64u) << "more lookups in flight than the cap";
    EXPECT_EQ(probe.now, 0u);
    EXPECT_EQ(sub_mgr.active_count(), kLeases - expired);

    // A restarted instance restores exactly the surviving leases.
    sidecar::subscription_manager restarted(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm2(ioc, conn, restarted, "leases", 60, 60, make_log());
    in_flight_probe probe2;
    conn->before_kv_reply = probe2.hook(ioc);
    ASSERT_TRUE(run_to_completion<bool>(ioc, sidecar::lease_manager_test_access::restore_leases(lm2),
                                        std::chrono::seconds(20)));
    conn->before_kv_reply = nullptr;
    EXPECT_GT(probe2.max, 1u) << "restore lookups never overlapped";
    EXPECT_LE(probe2.max, 64u);
    EXPECT_EQ(restarted.active_count(), kLeases - expired);
    for (std::size_t i = 0; i < kLeases; ++i) {
        EXPECT_EQ(restarted.get_subscription(ids[i]).has_value(), i % 3 != 0) << "lease " << i;
    }
}

// Expired leases are dropped in chunks after all lookups finish, so a lease can be renewed after
// its "not found" reply was handled but before its chunk is applied. The renewal must win.
TEST(lease_manager, reconcile_keeps_a_lease_renewed_after_its_expiry_was_seen) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "leases", 60, 60, make_log());

    const std::string renewed_expr = "temperature > 1.5";
    const uint64_t renewed_id = sub_mgr.subscribe(renewed_expr, "client-1");
    ASSERT_TRUE(run_to_completion<bool>(ioc, lm.persist_lease(renewed_id, renewed_expr, "client-1")));
    const uint64_t slow_id = sub_mgr.subscribe("temperature > 2.5", "client-1");
    ASSERT_TRUE(run_to_completion<bool>(ioc, lm.persist_lease(slow_id, "temperature > 2.5", "client-1")));

    // Both expired server-side. The slow lease's reply is held back long enough for the renewed
    // lease's "not found" to be handled first; the client renews while it is held.
    const auto renewed_kv = std::to_string(renewed_id) + ".client-1";
    const auto slow_kv = std::to_string(slow_id) + ".client-1";
    conn->kv_store.erase(sidecar_test::fake_connection::kv_key("leases", renewed_kv));
    conn->kv_store.erase(sidecar_test::fake_connection::kv_key("leases", slow_kv));
    bool renewed = false;
    conn->before_kv_reply = [&](std::string_view op, std::string_view, std::string_view key)
        -> asio::awaitable<void> {
        if (op != "get" || key != slow_kv) co_return;
        asio::steady_timer t(ioc, std::chrono::milliseconds(50));
        co_await t.async_wait(asio::use_awaitable);
        renewed = true;
        sub_mgr.subscribe(renewed_expr, "client-1");
        EXPECT_TRUE(co_await lm.persist_lease(renewed_id, renewed_expr, "client-1"));
    };
    ASSERT_TRUE(run_void_to_completion(ioc, sidecar::lease_manager_test_access::reconcile_once(lm)));
    conn->before_kv_reply = nullptr;
    ASSERT_TRUE(renewed);

    EXPECT_TRUE(sub_mgr.get_subscription(renewed_id).has_value())
        << "a lease renewed before its expiry was applied must survive";
    EXPECT_FALSE(sub_mgr.get_subscription(slow_id).has_value());
}

// More expired leases than one write chunk: all of them go, and the survivors stay.
TEST(lease_manager, reconcile_removes_expired_leases_across_write_chunks) {
    asio::io_context ioc(1);
    auto conn = std::make_shared<sidecar_test::fake_connection>();
    sidecar::subscription_manager sub_mgr(sample_attributes(), "test.output", make_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, "leases", 60, 60, make_log());

    constexpr std::size_t kLeases = 400;  // > 2 * lease_manager::kWriteChunk (128) expire
    std::vector<uint64_t> ids;
    for (std::size_t i = 0; i < kLeases; ++i) {
        const std::string expr = "temperature > " + std::to_string(i) + ".5";
        ids.push_back(sub_mgr.subscribe(expr, "client-1"));
        ASSERT_TRUE(run_to_completion<bool>(ioc, lm.persist_lease(ids.back(), expr, "client-1")));
    }
    std::size_t expired = 0;
    for (std::size_t i = 0; i < kLeases; ++i) {
        if (i % 4 == 0) continue;  // every fourth survives
        conn->kv_store.erase(sidecar_test::fake_connection::kv_key(
            "leases", std::to_string(ids[i]) + ".client-1"));
        ++expired;
    }
    ASSERT_TRUE(run_void_to_completion(ioc, sidecar::lease_manager_test_access::reconcile_once(lm),
                                       std::chrono::seconds(20)));
    EXPECT_EQ(sub_mgr.active_count(), kLeases - expired);
    for (std::size_t i = 0; i < kLeases; ++i) {
        EXPECT_EQ(sub_mgr.get_subscription(ids[i]).has_value(), i % 4 == 0) << "lease " << i;
    }
}

// --- Loading leases this instance missed; startup reads that fail ---
//
// Subscribe requests are core NATS broadcasts, so an instance that was disconnected or still
// starting never hears of one. Its lease is in KV all the same, and reconcile must load it.
namespace {
constexpr const char* kExpr = "temperature > 1.5";

struct instance {
    sidecar::subscription_manager subs{sample_attributes(), "test.output", make_log()};
    sidecar::lease_manager leases;
    instance(asio::io_context& ioc, std::shared_ptr<sidecar_test::fake_connection> conn)
        : leases(ioc, conn, subs, "leases", 60, 60, make_log()) {
        sidecar::lease_manager_test_access::set_restore_retry_delay(leases,
                                                                    std::chrono::milliseconds(1));
    }
    bool reconcile(asio::io_context& ioc) {
        return run_void_to_completion(ioc,
            sidecar::lease_manager_test_access::reconcile_once(leases), std::chrono::seconds(20));
    }
    bool restore(asio::io_context& ioc) {
        return run_to_completion<bool>(ioc,
            sidecar::lease_manager_test_access::restore_leases(leases), std::chrono::seconds(20));
    }
};

struct missed_lease_test : ::testing::Test {
    asio::io_context ioc{1};
    std::shared_ptr<sidecar_test::fake_connection> conn =
        std::make_shared<sidecar_test::fake_connection>();
    instance a{ioc, conn}; // hears every request
    instance b{ioc, conn}; // hears none unless a test says so

    missed_lease_test() { conn->list_deleted_keys = true; }
    uint64_t subscribe_on_a(const std::string& expr, const std::string& client = "client-1") {
        const auto id = a.subs.subscribe(expr, client);
        EXPECT_TRUE(run_to_completion<bool>(ioc, a.leases.persist_lease(id, expr, client)));
        return id;
    }
    void put_raw(const std::string& key, const std::string& value) {
        auto result = run_to_completion<std::pair<uint64_t, nats_asio::status>>(
            ioc, conn->kv_put("leases", key, value, std::chrono::seconds(1)));
        EXPECT_TRUE(result.second.ok());
    }
};
} // namespace

TEST_F(missed_lease_test, reconcile_loads_it_and_later_drops_it_like_any_other) {
    const auto id = subscribe_on_a(kExpr);
    ASSERT_TRUE(b.reconcile(ioc));
    auto sub = b.subs.get_subscription(id);
    ASSERT_TRUE(sub.has_value());
    EXPECT_EQ(sub->expression, kExpr);
    EXPECT_TRUE(b.subs.holds_lease(id, "client-1"));

    // A second client on the subscription b already has.
    a.subs.subscribe(kExpr, "client-2");
    ASSERT_TRUE(run_to_completion<bool>(ioc, a.leases.persist_lease(id, kExpr, "client-2")));
    ASSERT_TRUE(b.reconcile(ioc));
    EXPECT_TRUE(b.subs.holds_lease(id, "client-2"));

    // Both unsubscribe, which b misses too. The delete markers stay listed.
    for (const char* client : {"client-1", "client-2"}) {
        EXPECT_EQ(run_to_completion<sidecar::lease_delete_result>(
                      ioc, a.leases.delete_lease(id, client)),
                  sidecar::lease_delete_result::deleted);
    }
    ASSERT_TRUE(b.reconcile(ioc));
    EXPECT_EQ(b.subs.active_count(), 0u);
    ASSERT_TRUE(b.reconcile(ioc));
    EXPECT_EQ(b.subs.active_count(), 0u) << "a delete marker must not be loaded";
}

TEST_F(missed_lease_test, more_than_one_write_chunk_is_loaded) {
    constexpr std::size_t kLeases = 300;
    std::vector<uint64_t> ids;
    for (std::size_t i = 0; i < kLeases; ++i) {
        ids.push_back(subscribe_on_a("temperature > " + std::to_string(i) + ".5"));
    }
    ASSERT_TRUE(b.reconcile(ioc));
    EXPECT_EQ(b.subs.active_count(), kLeases);
    for (auto id : ids) EXPECT_TRUE(b.subs.holds_lease(id, "client-1")) << id;
}

// The lookup saw the lease alive, then b handled the client's unsubscribe - which also erases b's
// record of the key - before the reply arrived. Loading it would resurrect the subscription.
TEST_F(missed_lease_test, an_unsubscribe_during_the_lookup_wins) {
    const auto id = subscribe_on_a(kExpr);
    bool unsubscribed = false;
    conn->before_kv_reply = [&](std::string_view op, std::string_view, std::string_view)
        -> asio::awaitable<void> {
        if (op != "get" || unsubscribed) co_return;
        unsubscribed = true;
        auto deleted = co_await b.leases.delete_lease(id, "client-1");
        EXPECT_EQ(deleted, sidecar::lease_delete_result::deleted);
        b.subs.remove_lease(id, "client-1");
    };
    ASSERT_TRUE(b.reconcile(ioc));
    conn->before_kv_reply = nullptr;
    ASSERT_TRUE(unsubscribed);
    EXPECT_FALSE(b.subs.get_subscription(id).has_value());
}

// Same, but after the reply was handled: the lease waits for a slower one before being loaded.
TEST_F(missed_lease_test, an_unsubscribe_between_the_lookup_and_the_load_wins) {
    const auto id = subscribe_on_a(kExpr);
    const auto slow_id = subscribe_on_a("temperature > 2.5");
    const auto slow_key = std::to_string(slow_id) + ".client-1";
    bool unsubscribed = false;
    conn->before_kv_reply = [&](std::string_view op, std::string_view, std::string_view key)
        -> asio::awaitable<void> {
        if (op != "get" || key != slow_key) co_return;
        asio::steady_timer t(ioc, std::chrono::milliseconds(50));
        co_await t.async_wait(asio::use_awaitable);
        unsubscribed = true;
        co_await b.leases.delete_lease(id, "client-1");
        b.subs.remove_lease(id, "client-1");
    };
    ASSERT_TRUE(b.reconcile(ioc));
    conn->before_kv_reply = nullptr;
    ASSERT_TRUE(unsubscribed);
    EXPECT_FALSE(b.subs.get_subscription(id).has_value());
    EXPECT_TRUE(b.subs.get_subscription(slow_id).has_value());
}

// b's own write of a lease failed, so it dropped the subscription; a's write went through.
TEST_F(missed_lease_test, a_lease_whose_own_write_failed_is_loaded_when_kv_has_it) {
    const auto id = subscribe_on_a(kExpr);
    conn->fail_kv_put = [](std::string_view, std::string_view) { return true; };
    ASSERT_FALSE(run_to_completion<bool>(ioc, b.leases.persist_lease(id, kExpr, "client-1")));
    conn->fail_kv_put = nullptr;
    ASSERT_TRUE(b.reconcile(ioc));
    EXPECT_TRUE(b.subs.holds_lease(id, "client-1"));
}

TEST_F(missed_lease_test, a_bad_record_is_skipped_until_it_is_written_again) {
    const auto record = [](const std::string& expr) {
        return nlohmann::json({{"version", 1}, {"subscription_id", 7}, {"client_id", "c"},
                               {"expression", expr}}).dump();
    };
    put_raw("7.c", record("no_such_attribute > 1"));
    put_raw("8.c", "not json");
    put_raw("9.c", record(kExpr)); // says 7, the key says 9
    put_raw("junk", "x");
    const auto good = subscribe_on_a(kExpr);
    for (int pass = 0; pass < 2; ++pass) {
        ASSERT_TRUE(b.reconcile(ioc));
        EXPECT_EQ(b.subs.active_count(), 1u);
        EXPECT_TRUE(b.subs.holds_lease(good, "client-1"));
    }
    put_raw("7.c", record("temperature > 9.5"));
    ASSERT_TRUE(b.reconcile(ioc));
    EXPECT_TRUE(b.subs.holds_lease(7, "c"));
}

TEST_F(missed_lease_test, a_failed_listing_or_lookup_changes_nothing_and_known_leases_still_expire) {
    const auto kept = subscribe_on_a(kExpr);
    const auto expires = subscribe_on_a("temperature > 2.5");
    ASSERT_TRUE(b.reconcile(ioc));
    ASSERT_EQ(b.subs.active_count(), 2u);
    const auto missed = subscribe_on_a("temperature > 3.5");
    conn->kv_store.erase("leases/" + std::to_string(expires) + ".client-1");

    conn->kv_keys_status = [] { return nats_asio::status(nats_asio::error_code::request_timeout); };
    ASSERT_TRUE(b.reconcile(ioc));
    conn->kv_keys_status = nullptr;
    EXPECT_TRUE(b.subs.holds_lease(kept, "client-1"));
    EXPECT_FALSE(b.subs.holds_lease(expires, "client-1"));

    conn->kv_get_status = [](std::string_view, std::string_view) {
        return nats_asio::status(nats_asio::error_code::request_timeout);
    };
    ASSERT_TRUE(b.reconcile(ioc));
    conn->kv_get_status = nullptr;
    EXPECT_TRUE(b.subs.holds_lease(kept, "client-1"));
    EXPECT_FALSE(b.subs.holds_lease(missed, "client-1"));
    ASSERT_TRUE(b.reconcile(ioc));
    EXPECT_TRUE(b.subs.holds_lease(missed, "client-1"));
}

// A timed-out read used to be treated as "expired": the instance started without the lease.
TEST_F(missed_lease_test, restore_retries_a_read_that_failed) {
    const auto id = subscribe_on_a(kExpr);
    const auto flaky = subscribe_on_a("temperature > 2.5");
    const auto flaky_key = std::to_string(flaky) + ".client-1";
    int failures = 0;
    std::map<std::string, int> reads;
    conn->kv_get_status = [&](std::string_view, std::string_view key) {
        ++reads[std::string(key)];
        return key == flaky_key && failures++ < 2
            ? nats_asio::status(nats_asio::error_code::request_timeout) : nats_asio::status{};
    };
    ASSERT_TRUE(b.restore(ioc));
    EXPECT_TRUE(b.subs.holds_lease(id, "client-1"));
    EXPECT_TRUE(b.subs.holds_lease(flaky, "client-1"));
    EXPECT_EQ(reads[flaky_key], 3);
    EXPECT_EQ(reads[std::to_string(id) + ".client-1"], 1) << "only the failed read is repeated";
}

TEST_F(missed_lease_test, restore_refuses_to_start_when_a_lease_stays_unreadable) {
    subscribe_on_a(kExpr);
    conn->kv_get_status = [](std::string_view, std::string_view) {
        return nats_asio::status(nats_asio::error_code::request_timeout);
    };
    EXPECT_FALSE(b.restore(ioc));
}

TEST_F(missed_lease_test, restore_is_not_blocked_by_expired_deleted_or_unusable_entries) {
    const auto id = subscribe_on_a(kExpr);
    const auto gone = subscribe_on_a("temperature > 2.5");
    run_to_completion<sidecar::lease_delete_result>(ioc, a.leases.delete_lease(gone, "client-1"));
    put_raw("junk", "x");
    put_raw("5.a*b", "x"); // no kv_get can read this key
    put_raw("8.c", "not json");
    ASSERT_TRUE(b.restore(ioc));
    EXPECT_EQ(b.subs.active_count(), 1u);
    EXPECT_TRUE(b.subs.holds_lease(id, "client-1"));
}

// --- reconcile_soon() ---
//
// The check interval is 60 s in all of these, so only a requested pass can explain a change.
namespace {
struct reconcile_soon_test : missed_lease_test {
    reconcile_soon_test() {
        conn->on_request = [](std::string_view, std::span<const char>, std::chrono::milliseconds)
            -> asio::awaitable<std::pair<nats_asio::message, nats_asio::status>> {
            co_return std::pair{
                json_message({{"config", {{"max_age", 60'000'000'000ULL},
                                          {"max_msgs_per_subject", 1},
                                          {"subjects", {"$KV.leases.>"}}}}}),
                nats_asio::status{}};
        };
        sidecar::lease_manager_test_access::set_reconcile_retry_delay(
            b.leases, std::chrono::milliseconds(5));
    }
    bool start_b() { return run_to_completion<bool>(ioc, b.leases.start()); }
    bool b_gets(uint64_t id, std::chrono::milliseconds within = std::chrono::seconds(5)) {
        return sidecar_test::drive_until(
            ioc, [&] { return b.subs.holds_lease(id, "client-1"); }, within);
    }
    void stop_b() {
        b.leases.stop();
        ioc.restart();
        ioc.run_for(std::chrono::milliseconds(20)); // lets cleanup_loop() return
    }
};
} // namespace

TEST_F(reconcile_soon_test, a_pass_runs_only_when_asked_for_and_every_time) {
    ASSERT_TRUE(start_b());
    const auto first = subscribe_on_a(kExpr);
    EXPECT_FALSE(b_gets(first, std::chrono::milliseconds(100)));
    b.leases.reconcile_soon();
    EXPECT_TRUE(b_gets(first));
    const auto second = subscribe_on_a("temperature > 2.5");
    EXPECT_FALSE(b_gets(second, std::chrono::milliseconds(100)));
    b.leases.reconcile_soon();
    EXPECT_TRUE(b_gets(second));
    stop_b();
}

// The lease appears after the running pass listed the bucket: that pass can't see it.
TEST_F(reconcile_soon_test, a_request_during_a_pass_runs_another_one) {
    const auto first = subscribe_on_a(kExpr);
    ASSERT_TRUE(start_b());
    std::optional<uint64_t> second;
    conn->before_kv_reply = [&](std::string_view op, std::string_view, std::string_view)
        -> asio::awaitable<void> {
        if (op != "get" || second) co_return;
        second = a.subs.subscribe("temperature > 2.5", "client-1");
        co_await a.leases.persist_lease(*second, "temperature > 2.5", "client-1");
        b.leases.reconcile_soon();
    };
    b.leases.reconcile_soon();
    ASSERT_TRUE(sidecar_test::drive_until(ioc, [&] { return second.has_value(); },
                                          std::chrono::seconds(5)));
    EXPECT_TRUE(b_gets(*second));
    EXPECT_TRUE(b.subs.holds_lease(first, "client-1"));
    stop_b();
}

TEST_F(reconcile_soon_test, a_pass_kv_did_not_answer_is_retried_soon) {
    ASSERT_TRUE(start_b());
    const auto id = subscribe_on_a(kExpr);
    int listings = 0, reads = 0;
    conn->kv_keys_status = [&] {
        return ++listings <= 2 ? nats_asio::status(nats_asio::error_code::no_responders)
                               : nats_asio::status{};
    };
    conn->kv_get_status = [&](std::string_view, std::string_view) {
        return ++reads == 1 ? nats_asio::status(nats_asio::error_code::request_timeout)
                            : nats_asio::status{};
    };
    b.leases.reconcile_soon();
    EXPECT_TRUE(b_gets(id));
    EXPECT_EQ(listings, 4);
    // Complete now: no more retries.
    sidecar_test::drive_until(ioc, [] { return false; }, std::chrono::milliseconds(100));
    EXPECT_EQ(listings, 4);
    stop_b();
}

TEST_F(reconcile_soon_test, nothing_is_read_while_disconnected) {
    ASSERT_TRUE(start_b());
    const auto id = subscribe_on_a(kExpr);
    int listings = 0;
    conn->kv_keys_status = [&] { ++listings; return nats_asio::status{}; };
    conn->connected = false;
    b.leases.reconcile_soon();
    EXPECT_FALSE(b_gets(id, std::chrono::milliseconds(100)));
    EXPECT_EQ(listings, 0);
    conn->connected = true;
    b.leases.reconcile_soon();
    EXPECT_TRUE(b_gets(id));
    stop_b();
}

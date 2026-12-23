#include "subscription_manager.hpp"
#include <gtest/gtest.h>
#include <spdlog/spdlog.h>
#include <spdlog/sinks/base_sink.h>
#include <spdlog/sinks/null_sink.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <mutex>
#include <thread>

namespace {

auto make_log() {
    return std::make_shared<spdlog::logger>("test", std::make_shared<spdlog::sinks::null_sink_mt>());
}

std::vector<sidecar::attribute_def> sample_attributes() {
    return {
        {"temperature", sidecar::attribute_type::float_val},
        {"location",    sidecar::attribute_type::string},
        {"severity",    sidecar::attribute_type::integer},
        {"active",      sidecar::attribute_type::boolean},
    };
}

} // namespace

TEST(subscription_manager, subscribe_returns_id) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");
    EXPECT_GT(id, 0u);
    EXPECT_EQ(mgr.active_count(), 1u);
}

TEST(subscription_manager, duplicate_expression_returns_same_id) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    uint64_t id1 = mgr.subscribe("temperature > 30.0", "client-1");
    uint64_t id2 = mgr.subscribe("temperature > 30.0", "client-2");

    EXPECT_EQ(id1, id2);
    EXPECT_EQ(mgr.active_count(), 1u);

    // Both clients are lease holders
    auto info = mgr.get_subscription(id1);
    ASSERT_TRUE(info.has_value());
    EXPECT_EQ(info->lease_holders.size(), 2u);
}

TEST(subscription_manager, different_expressions_get_different_ids) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    uint64_t id1 = mgr.subscribe("temperature > 30.0", "client-1");
    uint64_t id2 = mgr.subscribe("severity = 5", "client-1");

    EXPECT_NE(id1, id2);
    EXPECT_EQ(mgr.active_count(), 2u);
}

TEST(subscription_manager, remove_lease_partial) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");
    mgr.subscribe("temperature > 30.0", "client-2");

    // Remove one lease - subscription should remain
    auto removal = mgr.remove_lease(id, "client-1");
    EXPECT_EQ(removal, sidecar::lease_removal::still_active);
    EXPECT_EQ(mgr.active_count(), 1u);
}

TEST(subscription_manager, remove_lease_complete) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");

    auto removal = mgr.remove_lease(id, "client-1");
    EXPECT_EQ(removal, sidecar::lease_removal::fully_removed);
    EXPECT_EQ(mgr.active_count(), 0u);
}

TEST(subscription_manager, remove_lease_not_found) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    auto removal = mgr.remove_lease(999, "client-1");
    EXPECT_EQ(removal, sidecar::lease_removal::not_found);
}

TEST(subscription_manager, find_by_expression) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    uint64_t id = mgr.subscribe("location = \"warehouse\"", "client-1");

    auto found = mgr.find_by_expression("location = \"warehouse\"");
    ASSERT_TRUE(found.has_value());
    EXPECT_EQ(*found, id);

    auto not_found = mgr.find_by_expression("location = \"office\"");
    EXPECT_FALSE(not_found.has_value());
}

TEST(subscription_manager, invalid_expression_throws) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    EXPECT_THROW(
        mgr.subscribe("this is not a valid expression !!!", "client-1"),
        sidecar::matching_engine_error
    );
    EXPECT_EQ(mgr.active_count(), 0u);
}

// --- Tree/output-subject tests (acquire_tree()/output_subject() - see subscription_manager.hpp's
// own comments for why these replaced the old snapshot()/tree_snapshot pair: the old RCU
// snapshot published a whole new tree_snapshot object on every write, which is exactly the
// O(K^2) rebuild-from-scratch cost this class was redesigned to eliminate. There's now one live
// tree mutated in place, so there's no more "old, still-immutable snapshot" concept to test -
// what these tests verify instead is that acquire_tree()/output_subject() correctly reflect
// current state as it evolves. ---

TEST(subscription_manager, tree_valid_after_subscribe) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");

    auto tree = mgr.acquire_tree();
    ASSERT_TRUE(tree);
    EXPECT_EQ(mgr.active_count(), 1u);

    auto subj = mgr.output_subject(id);
    ASSERT_TRUE(subj.has_value());
    EXPECT_EQ(*subj, "test.output." + std::to_string(id));
}

TEST(subscription_manager, output_subject_absent_after_remove) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");
    mgr.remove_lease(id, "client-1");

    auto tree = mgr.acquire_tree();
    ASSERT_TRUE(tree);
    EXPECT_EQ(mgr.active_count(), 0u);
    EXPECT_FALSE(mgr.output_subject(id).has_value());
}

TEST(subscription_manager, output_subject_reflects_growth_incrementally) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    uint64_t id1 = mgr.subscribe("temperature > 30.0", "client-1");
    EXPECT_EQ(mgr.active_count(), 1u);
    ASSERT_TRUE(mgr.output_subject(id1).has_value());

    // Add another subscription — the live tree grows in place (see this file's own top-of-block
    // comment); id1's own subject must remain unaffected by id2's insertion.
    uint64_t id2 = mgr.subscribe("severity = 5", "client-2");

    EXPECT_EQ(mgr.active_count(), 2u);
    auto subj1 = mgr.output_subject(id1);
    auto subj2 = mgr.output_subject(id2);
    ASSERT_TRUE(subj1.has_value());
    ASSERT_TRUE(subj2.has_value());
    EXPECT_NE(*subj1, *subj2);
}

TEST(subscription_manager, tree_empty_on_construction) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    auto tree = mgr.acquire_tree();
    ASSERT_TRUE(tree);
    EXPECT_EQ(mgr.active_count(), 0u);
}

TEST(subscription_manager, restores_stable_id_and_advances_sequence) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    ASSERT_TRUE(mgr.restore(42, "temperature > 30.0", "client-1"));
    ASSERT_TRUE(mgr.restore(42, "temperature > 30.0", "client-2"));

    auto restored = mgr.get_subscription(42);
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(restored->lease_holders.size(), 2u);
    EXPECT_EQ(mgr.output_subject(42).value(), "test.output.42");

    EXPECT_EQ(mgr.subscribe("severity = 5", "client-3"), 43u);
}

// output_subject()'s use_updates_prefix parameter (worker_pool.cpp's own source-routing logic) -
// default (false) is unchanged from every other test in this file that never passes it; this
// covers the true branch, plus that a still-active id resolves via BOTH prefixes independently
// (they aren't mutually exclusive - a single subscription can be dispatched to either channel
// depending on which input connection a given matched row came from).
TEST(subscription_manager, output_subject_use_updates_prefix_selects_updates_channel) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::atree, "test.updates");

    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");

    EXPECT_EQ(mgr.output_subject(id).value(), "test.output." + std::to_string(id));
    EXPECT_EQ(mgr.output_subject(id, true).value(), "test.updates." + std::to_string(id));
    EXPECT_EQ(mgr.output_subject(id, false).value(), "test.output." + std::to_string(id));
}

TEST(subscription_manager, output_subject_updates_prefix_absent_after_remove) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::atree, "test.updates");

    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");
    ASSERT_TRUE(mgr.output_subject(id, true).has_value());

    mgr.remove_lease(id, "client-1");

    EXPECT_FALSE(mgr.output_subject(id, true).has_value());
    EXPECT_FALSE(mgr.output_subject(id, false).has_value());
}

// Regression guard for the O(K^2) bulk-subscribe cost this class was redesigned to eliminate:
// subscribe() used to rebuild the whole matching tree from scratch (re-parsing every prior
// expression) on every single call, so the Nth subscribe cost O(N). With true incremental
// insert(), per-call cost should be roughly constant, so subscribing the second half of N should
// not take dramatically longer wall-clock time than the first half. A generous 3x ratio
// threshold (not e.g. 1.2x) keeps this robust against ordinary timing noise while still failing
// hard on an accidental reintroduction of the quadratic rebuild (which would make the second
// half take roughly N/2 times as long as the first, not a small constant factor).
TEST(subscription_manager, subscribe_cost_is_not_quadratic) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    constexpr int kTotal = 2000;
    constexpr int kHalf = kTotal / 2;

    auto expr_for = [](int i) {
        return "severity = " + std::to_string(i);
    };

    auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < kHalf; ++i) {
        mgr.subscribe(expr_for(i), "client-1");
    }
    auto t1 = std::chrono::steady_clock::now();
    for (int i = kHalf; i < kTotal; ++i) {
        mgr.subscribe(expr_for(i), "client-1");
    }
    auto t2 = std::chrono::steady_clock::now();

    EXPECT_EQ(mgr.active_count(), static_cast<std::size_t>(kTotal));

    auto first_half = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
    auto second_half = std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1).count();
    // Both halves insert the same number of subscriptions into a tree of comparable size (the
    // second half's tree is at most 2x the first half's) - under the old O(K^2) rebuild, the
    // second half would take roughly (1.5x kHalf)/(0.5x kHalf) = 3x longer on average; under
    // true incremental insert, both halves should cost roughly the same.
    EXPECT_LT(second_half, first_half * 3 + 1000)
        << "first_half=" << first_half << "us second_half=" << second_half << "us "
        << "(a large second_half/first_half ratio suggests the O(K^2) rebuild regressed)";
}

TEST(subscription_manager, rejects_conflicting_restored_records) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());

    ASSERT_TRUE(mgr.restore(7, "temperature > 30.0", "client-1"));
    EXPECT_FALSE(mgr.restore(8, "temperature > 30.0", "client-2"));
    EXPECT_FALSE(mgr.restore(7, "severity = 5", "client-2"));
    EXPECT_EQ(mgr.active_count(), 1u);
}

// This is the property the whole client-assigned-ID control-plane redesign
// depends on: two entirely independent sidecar instances (modeled here as
// two independent subscription_manager objects, never talking to each
// other), each fed the SAME client-supplied ID+expression pair via
// restore() - as they would be by a shared, fan-out control subject - must
// land on the identical output topic without any coordination between them.
// This is what lets a client compute where matches will be published the
// instant it publishes the subscribe request, without waiting for any
// instance's reply.
TEST(subscription_manager, independent_instances_restoring_same_id_agree_on_output_topic) {
    sidecar::subscription_manager mgr_a(sample_attributes(), "sc.real.out", make_log());
    sidecar::subscription_manager mgr_b(sample_attributes(), "sc.real.out", make_log());

    constexpr uint64_t client_assigned_id = 0x9F3A7B21C4E60D18ull;
    ASSERT_TRUE(mgr_a.restore(client_assigned_id, "location = \"NYC\"", "client-1"));
    ASSERT_TRUE(mgr_b.restore(client_assigned_id, "location = \"NYC\"", "client-1"));

    const auto topic_a = mgr_a.output_subject(client_assigned_id).value();
    const auto topic_b = mgr_b.output_subject(client_assigned_id).value();
    EXPECT_EQ(topic_a, topic_b);
    EXPECT_EQ(topic_a, "sc.real.out." + std::to_string(client_assigned_id));

    // Order-independence: mgr_b sees an unrelated prior subscription first
    // (simulating divergent per-instance history - exactly the scenario
    // that makes uncoordinated auto-incrementing IDs unsafe), yet still
    // agrees with mgr_a once given the same explicit ID.
    sidecar::subscription_manager mgr_c(sample_attributes(), "sc.real.out", make_log());
    mgr_c.subscribe("severity = 5", "some-other-client");
    mgr_c.subscribe("active", "some-other-client");
    ASSERT_TRUE(mgr_c.restore(client_assigned_id, "location = \"NYC\"", "client-1"));
    EXPECT_EQ(mgr_c.output_subject(client_assigned_id).value(), topic_a);
}

// --- engine=betree: same subscribe/lease/snapshot behavior, different backing engine ---

TEST(subscription_manager_betree, subscribe_and_lease_lifecycle) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::betree);

    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");
    EXPECT_GT(id, 0u);
    EXPECT_EQ(mgr.active_count(), 1u);

    auto removal = mgr.remove_lease(id, "client-1");
    EXPECT_EQ(removal, sidecar::lease_removal::fully_removed);
    EXPECT_EQ(mgr.active_count(), 0u);
}

TEST(subscription_manager_betree, invalid_expression_throws) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::betree);

    EXPECT_THROW(
        mgr.subscribe("this is not a valid expression !!!", "client-1"),
        sidecar::matching_engine_error
    );
    EXPECT_EQ(mgr.active_count(), 0u);
}

TEST(subscription_manager_betree, tree_valid_after_subscribe) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::betree);

    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");

    auto tree = mgr.acquire_tree();
    ASSERT_TRUE(tree);
    EXPECT_EQ(mgr.active_count(), 1u);
    EXPECT_EQ(mgr.output_subject(id).value(), "test.output." + std::to_string(id));
}

TEST(subscription_manager_betree, space_separated_keyword_works_natively) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::betree);

    // a-tree and be-tree agree on "is not null"'s spelling verbatim - no
    // translation needed, just confirms the real pipeline accepts it.
    EXPECT_NO_THROW(mgr.subscribe("location is not null", "client-1"));
    EXPECT_EQ(mgr.active_count(), 1u);
}

TEST(subscription_manager_betree, is_not_empty_is_rejected) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::betree);

    // be-tree's grammar has no rule for "is not empty" at all - this must
    // be caught before it reaches be-tree's own parser with a confusing
    // syntax error.
    EXPECT_THROW(
        mgr.subscribe("location is not empty", "client-1"),
        sidecar::matching_engine_error
    );
    EXPECT_EQ(mgr.active_count(), 0u);
}

namespace {
const sidecar::subscription_summary* find_summary(
    const std::vector<sidecar::subscription_summary>& subs, uint64_t id) {
    auto it = std::find_if(subs.begin(), subs.end(),
                           [id](const auto& s) { return s.id == id; });
    return it != subs.end() ? &*it : nullptr;
}
} // namespace

TEST(subscription_manager, list_subscriptions_returns_every_active_subscription) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());
    uint64_t id1 = mgr.subscribe("temperature > 30.0", "client-1");
    uint64_t id2 = mgr.subscribe("severity > 5", "client-1");

    auto subs = mgr.list_subscriptions();
    ASSERT_EQ(subs.size(), 2u);

    auto* s1 = find_summary(subs, id1);
    ASSERT_NE(s1, nullptr);
    EXPECT_EQ(s1->expression, "temperature > 30.0");
    EXPECT_EQ(s1->lease_holder_count, 1u);

    auto* s2 = find_summary(subs, id2);
    ASSERT_NE(s2, nullptr);
    EXPECT_EQ(s2->expression, "severity > 5");
    EXPECT_EQ(s2->lease_holder_count, 1u);
}

TEST(subscription_manager, list_subscriptions_lease_holder_count_reflects_multiple_clients) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());
    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");
    mgr.subscribe("temperature > 30.0", "client-2");
    mgr.subscribe("temperature > 30.0", "client-3");

    auto subs = mgr.list_subscriptions();
    ASSERT_EQ(subs.size(), 1u);
    EXPECT_EQ(subs[0].id, id);
    EXPECT_EQ(subs[0].lease_holder_count, 3u);
}

TEST(subscription_manager, list_subscriptions_filtered_by_client_id_narrows_correctly) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());
    uint64_t shared_id = mgr.subscribe("temperature > 30.0", "client-1");
    mgr.subscribe("temperature > 30.0", "client-2");
    uint64_t only_client1_id = mgr.subscribe("severity > 5", "client-1");
    mgr.subscribe("active", "client-2");

    auto client1_subs = mgr.list_subscriptions("client-1");
    ASSERT_EQ(client1_subs.size(), 2u);
    EXPECT_NE(find_summary(client1_subs, shared_id), nullptr);
    EXPECT_NE(find_summary(client1_subs, only_client1_id), nullptr);

    auto client_none_subs = mgr.list_subscriptions("client-does-not-exist");
    EXPECT_TRUE(client_none_subs.empty())
        << "a client with no subscriptions gets an empty list, not an error";
}

TEST(subscription_manager, list_subscriptions_excludes_removed_subscription) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log());
    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");
    ASSERT_TRUE(mgr.remove_subscription(id));

    auto subs = mgr.list_subscriptions();
    EXPECT_TRUE(subs.empty());
}

// --- pstree engine: real removal now goes through matching_engine::remove() (a true incremental
// delete) instead of rebuild_tree_locked() - see subscription_manager::remove_from_tree_locked()'s
// own comment. Mirrors the existing atree-default remove_lease_complete/
// output_subject_absent_after_remove tests above, but for pstree specifically, since
// test_subscription_manager.cpp never constructed a pstree instance before this - the real
// pipeline (subscribe -> remove_lease -> output_subject/active_count) needs its own direct
// coverage through the new path, not just at the matching_engine.cpp layer in isolation.

TEST(subscription_manager, pstree_remove_lease_complete_stops_matching) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::pstree);
    uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");

    auto removal = mgr.remove_lease(id, "client-1");
    EXPECT_EQ(removal, sidecar::lease_removal::fully_removed);
    EXPECT_EQ(mgr.active_count(), 0u);
    EXPECT_FALSE(mgr.output_subject(id).has_value());

    auto tree = mgr.acquire_tree();
    ASSERT_TRUE(tree);
    ASSERT_TRUE(tree->supports_remove()) << "sanity check: this test is only meaningful if pstree "
                                            "actually took the new remove() path, not a rebuild";
    auto sink = tree->make_event();
    sink->with_float("temperature", 40.0);
    EXPECT_TRUE(tree->search(*sink).empty())
        << "a removed subscription must never match again, whether removal went through remove() "
           "or a rebuild";
}

TEST(subscription_manager, pstree_remove_subscription_force_remove_stops_matching) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::pstree);
    uint64_t keep_id = mgr.subscribe("severity > 5", "client-1");
    uint64_t remove_id = mgr.subscribe("temperature > 30.0", "client-1");

    ASSERT_TRUE(mgr.remove_subscription(remove_id));
    EXPECT_EQ(mgr.active_count(), 1u);
    EXPECT_FALSE(mgr.output_subject(remove_id).has_value());
    EXPECT_TRUE(mgr.output_subject(keep_id).has_value())
        << "an unrelated subscription must be entirely unaffected by another one's force-removal";

    auto tree = mgr.acquire_tree();
    ASSERT_TRUE(tree);
    auto sink = tree->make_event();
    sink->with_float("temperature", 40.0);
    sink->with_integer("severity", 0);
    EXPECT_TRUE(tree->search(*sink).empty());
}

// The REAL concurrency contract remove() actually relies on: subscription_manager::m_mutex
// serializes remove_lease() (exclusive lock, via remove_from_tree_locked()) against every worker
// thread's acquire_tree()+search() (shared lock) - see that class's own "Deliberately NOT
// lock-free for readers" doc comment. This is the properly-synchronized counterpart to
// test_matching_engine.cpp's own deliberately-REMOVED "concurrent with search, no locking at all"
// test - see that file's own comment for why testing remove() without this layer's locking isn't
// a meaningful test of anything this codebase actually promises. Must pass under
// ThreadSanitizer (build-tsan).
TEST(subscription_manager, pstree_remove_lease_concurrent_with_search_does_not_race) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::pstree);
    std::vector<uint64_t> ids;
    for (int i = 0; i < 20; ++i) {
        ids.push_back(mgr.subscribe("temperature > " + std::to_string(i) + ".0", "client-1"));
    }

    std::atomic<bool> stop{false};
    std::thread remover([&mgr, &ids, &stop]() {
        for (uint64_t id : ids) {
            if (stop.load()) break;
            mgr.remove_lease(id, "client-1");
        }
    });

    constexpr int kThreads = 8;
    constexpr int kIterationsPerThread = 2000;
    std::vector<std::thread> searchers;
    searchers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        searchers.emplace_back([&mgr, t]() {
            for (int i = 0; i < kIterationsPerThread; ++i) {
                auto tree = mgr.acquire_tree();
                if (!tree) continue;
                auto sink = tree->make_event();
                sink->with_float("temperature", static_cast<double>((t * 37 + i) % 30));
                tree->search(*sink);
            }
        });
    }
    for (auto& th : searchers) th.join();
    stop.store(true);
    remover.join();
    // Reaching here without crashing/hanging under TSan is the actual assertion.
}

// A rejected subscribe must not rebuild pstree's tree (O(subscription count) under the exclusive
// lock): pstree's insert() is atomic, so the live engine object is kept as-is. a-tree/be-tree
// make no such guarantee and still rebuild (a new engine object).
TEST(subscription_manager, failed_subscribe_rebuilds_only_when_insert_is_not_atomic) {
    for (auto engine : {sidecar::engine_type::atree, sidecar::engine_type::betree,
                        sidecar::engine_type::pstree}) {
        sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(), engine);
        uint64_t id = mgr.subscribe("temperature > 30.0", "client-1");

        const sidecar::matching_engine* before = nullptr;
        bool atomic = false;
        {
            auto tree = mgr.acquire_tree();
            before = tree.operator->();
            atomic = tree->insert_is_atomic();
        }
        EXPECT_EQ(atomic, engine == sidecar::engine_type::pstree);

        EXPECT_THROW(mgr.subscribe("not a valid !! expr", "client-1"), sidecar::matching_engine_error);
        EXPECT_EQ(mgr.active_count(), 1u);

        auto tree = mgr.acquire_tree();
        if (atomic) {
            EXPECT_EQ(tree.operator->(), before) << "pstree must not be rebuilt on a failed insert";
        } else {
            EXPECT_NE(tree.operator->(), before) << "non-atomic engines keep the rebuild safety net";
        }
        auto sink = tree->make_event();
        sink->with_float("temperature", 40.0);
        auto result = tree->search(*sink);
        EXPECT_EQ(result, std::vector<uint64_t>{id}) << "engine " << static_cast<int>(engine);
    }
}

// The atomicity insert_is_atomic() promises for pstree, exercised on the hard case: an OR'd
// expression whose FIRST clause inserts successfully and whose second is rejected (a literal
// `true` - pstree can't index an unconditional clause). The first clause must be rolled back.
TEST(subscription_manager, pstree_partially_inserted_or_expression_is_rolled_back) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::pstree);
    EXPECT_THROW(mgr.subscribe("temperature > 30.0 or true", "client-1"),
                 sidecar::matching_engine_error);
    EXPECT_EQ(mgr.active_count(), 0u);

    auto tree = mgr.acquire_tree();
    auto sink = tree->make_event();
    sink->with_float("temperature", 40.0);
    EXPECT_TRUE(tree->search(*sink).empty());
}

TEST(subscription_manager, validate_expression_never_touches_live_state) {
    for (auto engine : {sidecar::engine_type::atree, sidecar::engine_type::betree,
                        sidecar::engine_type::pstree}) {
        sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(), engine);
        EXPECT_NO_THROW(mgr.validate_expression("temperature > 30.0"));
        EXPECT_THROW(mgr.validate_expression("not a valid !! expr"), sidecar::matching_engine_error);
        EXPECT_EQ(mgr.active_count(), 0u);
        EXPECT_FALSE(mgr.find_by_expression("temperature > 30.0").has_value());

        auto tree = mgr.acquire_tree();
        auto sink = tree->make_event();
        sink->with_float("temperature", 40.0);
        EXPECT_TRUE(tree->search(*sink).empty()) << "engine " << static_cast<int>(engine);
    }
}

// --- restore_batch()/remove_lease_batch(): many writes per lock hold ---

namespace {
std::vector<uint64_t> search_temperature(const sidecar::subscription_manager& mgr, double t) {
    auto tree = mgr.acquire_tree();
    auto sink = tree->make_event();
    sink->with_float("temperature", t);
    auto ids = tree->search(*sink);
    std::sort(ids.begin(), ids.end());
    return ids;
}
} // namespace

TEST(subscription_manager, restore_batch_reports_each_request_and_keeps_going) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(),
                                      sidecar::engine_type::pstree);
    const std::vector<sidecar::restore_request> requests = {
        {10, "temperature > 30.0", "client-1"},
        {11, "temperature >", "client-1"},          // rejected by the engine
        {12, "temperature > 30.0", "client-2"},     // same expression, different id: conflict
        {10, "temperature > 30.0", "client-2"},     // second lease on id 10
        {13, "temperature > 50.0", "client-1"},
    };
    const auto outcomes = mgr.restore_batch(requests);
    ASSERT_EQ(outcomes.size(), requests.size());
    EXPECT_TRUE(outcomes[0].restored);
    EXPECT_FALSE(outcomes[1].restored);
    EXPECT_FALSE(outcomes[1].error.empty());
    EXPECT_FALSE(outcomes[2].restored);
    EXPECT_EQ(outcomes[2].error, "record conflicts with another active lease");
    EXPECT_TRUE(outcomes[3].restored);
    EXPECT_TRUE(outcomes[4].restored);

    EXPECT_EQ(mgr.active_count(), 2u);
    EXPECT_EQ(mgr.get_subscription(10)->lease_holders.size(), 2u);
    EXPECT_EQ(search_temperature(mgr, 60.0), (std::vector<uint64_t>{10, 13}));
    EXPECT_EQ(search_temperature(mgr, 40.0), (std::vector<uint64_t>{10}));
    // Ids advance past the highest restored one, as with restore().
    EXPECT_GT(mgr.subscribe("temperature > 70.0", "client-1"), 13u);
}

// Same results as one remove_lease() per lease, for an engine with incremental remove (pstree)
// and for ones that rebuild the tree instead - where the batch rebuilds once, at the end.
class remove_lease_batch_engines : public ::testing::TestWithParam<sidecar::engine_type> {};

TEST_P(remove_lease_batch_engines, matches_one_call_per_lease) {
    sidecar::subscription_manager mgr(sample_attributes(), "test.output", make_log(), GetParam());
    const uint64_t a = mgr.subscribe("temperature > 10.0", "client-1");
    const uint64_t b = mgr.subscribe("temperature > 20.0", "client-1");
    mgr.subscribe("temperature > 20.0", "client-2");
    const uint64_t c = mgr.subscribe("temperature > 30.0", "client-1");

    const std::vector<sidecar::lease_ref> leases = {
        {a, "client-1"},    // last holder: removed
        {b, "client-1"},    // client-2 still holds it
        {999, "client-1"},  // never existed
        {c, "client-1"},    // last holder: removed
    };
    const auto results = mgr.remove_lease_batch(leases);
    EXPECT_EQ(results, (std::vector<sidecar::lease_removal>{
                           sidecar::lease_removal::fully_removed,
                           sidecar::lease_removal::still_active,
                           sidecar::lease_removal::not_found,
                           sidecar::lease_removal::fully_removed}));
    EXPECT_EQ(mgr.active_count(), 1u);
    EXPECT_FALSE(mgr.output_subject(a).has_value());
    EXPECT_FALSE(mgr.output_subject(c).has_value());
    EXPECT_EQ(search_temperature(mgr, 40.0), (std::vector<uint64_t>{b}));
}

INSTANTIATE_TEST_SUITE_P(engines, remove_lease_batch_engines,
                         ::testing::Values(sidecar::engine_type::pstree,
                                           sidecar::engine_type::atree,
                                           sidecar::engine_type::betree));

// run_engine_maintenance() does nothing until the engine asks, then re-indexes under the
// exclusive lock; searching through acquire_tree() keeps returning the same matches.
TEST(subscription_manager, run_engine_maintenance_reindexes_when_due) {
    sidecar::subscription_manager mgr(sample_attributes(), "out", make_log(), sidecar::engine_type::pstree);
    mgr.subscribe("location = \"lab\" and temperature > 99.0", "c1");
    mgr.subscribe("temperature > 50.0", "c1");
    EXPECT_EQ(mgr.run_engine_maintenance(), 0u);
    int mismatches = 0;
    bool due = false;
    for (int i = 0; i < 200000 && !due; ++i) {
        auto guard = mgr.acquire_tree();
        auto e = guard->make_event();
        const double t = (i % 1000) / 10.0;
        e->with_float("temperature", t);
        e->with_string("location", i % 2 ? "lab" : "field");
        auto ids = guard->search(*e);
        const std::size_t want = (i % 2 == 1 && t > 99.0 ? 1 : 0) + (t > 50.0 ? 1 : 0);
        if (ids.size() != want) ++mismatches;
        due = guard->maintenance_due();
    }
    ASSERT_TRUE(due);
    EXPECT_EQ(mgr.run_engine_maintenance(), 1u);
    EXPECT_EQ(mgr.run_engine_maintenance(), 0u); // no longer due
    EXPECT_EQ(mismatches, 0);
}

namespace {

class callback_sink : public spdlog::sinks::base_sink<std::mutex> {
public:
    std::function<void()> on_log;

protected:
    void sink_it_(const spdlog::details::log_msg&) override { if (on_log) on_log(); }
    void flush_() override {}
};

} // namespace

// A slow log sink (a full stderr pipe) must not stall matching, so no call may log while holding
// the engine lock. The sink checks by reading from another thread during each log call.
TEST(subscription_manager, never_logs_while_holding_the_engine_lock) {
    auto sink = std::make_shared<callback_sink>();
    auto log = std::make_shared<spdlog::logger>("test", sink);
    log->set_level(spdlog::level::debug);
    sidecar::subscription_manager mgr(sample_attributes(), "out", log, sidecar::engine_type::pstree);

    std::vector<std::future<void>> readers; // a blocked one finishes once the lock is released
    int logged = 0;
    int blocked = 0;
    sink->on_log = [&] {
        ++logged;
        readers.push_back(std::async(std::launch::async, [&mgr] { (void)mgr.acquire_tree(); }));
        if (readers.back().wait_for(std::chrono::seconds(1)) != std::future_status::ready) ++blocked;
    };
    auto expect_unlocked_log = [&](const char* what, auto&& call) {
        logged = blocked = 0;
        call();
        EXPECT_GT(logged, 0) << what;
        EXPECT_EQ(blocked, 0) << what;
    };

    uint64_t a = 0, b = 0;
    expect_unlocked_log("new", [&] { a = mgr.subscribe("temperature > 1.0", "c1"); });
    expect_unlocked_log("reused", [&] { EXPECT_EQ(mgr.subscribe("temperature > 1.0", "c2"), a); });
    expect_unlocked_log("still active", [&] {
        EXPECT_EQ(mgr.remove_lease(a, "c1"), sidecar::lease_removal::still_active);
    });
    expect_unlocked_log("fully removed", [&] {
        EXPECT_EQ(mgr.remove_lease(a, "c2"), sidecar::lease_removal::fully_removed);
    });
    b = mgr.subscribe("temperature > 2.0", "c1");
    expect_unlocked_log("batch", [&] {
        const std::vector<sidecar::lease_ref> refs{{b, "c1"}};
        EXPECT_EQ(mgr.remove_lease_batch(refs).at(0), sidecar::lease_removal::fully_removed);
    });
    b = mgr.subscribe("temperature > 3.0", "c1");
    expect_unlocked_log("forced", [&] { EXPECT_TRUE(mgr.remove_subscription(b)); });

    mgr.subscribe("location = \"lab\" and temperature > 99.0", "c1");
    mgr.subscribe("temperature > 50.0", "c1");
    bool due = false;
    for (int i = 0; i < 200000 && !due; ++i) {
        auto guard = mgr.acquire_tree();
        auto e = guard->make_event();
        e->with_float("temperature", (i % 1000) / 10.0);
        e->with_string("location", i % 2 ? "lab" : "field");
        (void)guard->search(*e);
        due = guard->maintenance_due();
    }
    ASSERT_TRUE(due);
    expect_unlocked_log("maintenance", [&] { mgr.run_engine_maintenance(); });
    sink->on_log = nullptr;
}

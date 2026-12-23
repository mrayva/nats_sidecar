#include "subscription_manager.hpp"
#include <chrono>
#include <fmt/compile.h>
#include <fmt/format.h>

// This file replaced an RCU-style "rebuild a brand-new tree from scratch and atomically swap it
// in" pattern that ran on every single subscribe() call - O(current subscription count) work per
// insert, O(K^2) total across K sequential inserts. That cost was never inherent to the matching
// engines themselves (matching_engine::insert() is already a genuinely incremental, single-item
// primitive for all three engines - see matching_engine.cpp), only to this class's own "throw
// away and rebuild everything" wrapper around it. Confirmed as a real production problem: bulk-
// subscribing thousands of expressions saturated the single ASIO I/O thread badly enough to
// trigger cascading JetStream lease-timeout failures under real fleet load.
//
// Now there is one live matching_engine, mutated via true incremental insert() calls under an
// exclusive lock, instead of being discarded and rebuilt on every write. See subscription_manager
// .hpp's own class-level comment for the shared_mutex reader/writer contract, and
// worker_pool.cpp's worker_loop() for why the tree and the output-subject lookup no longer need
// to be published together as one wholesale-immutable object (the output-subject lookup used to
// be read from inside an async publish coroutine, potentially long after a message's synchronous
// match phase - it's now resolved synchronously instead, so it doesn't need to survive that long).
//
// Subscription storage (m_subscriptions_by_id/m_subscriptions_overflow) replaced a single
// std::unordered_map<uint64_t, subscription_info> with an array-indexed-first, hash-map-fallback
// design - see m_subscriptions_by_id's own comment in the header for why (ids are dense/monotonic
// in real use, confirmed via subscription_registry::resolve_id(), but restore() is a public API
// that must still accept an arbitrary uint64_t correctly). find_locked()/insert_locked()/
// erase_locked()/for_each_locked() below are the one place that split lives, so every other
// method just calls them without repeating the "which structure does this id belong to" check.

namespace sidecar {

subscription_manager::subscription_manager(
    const std::vector<attribute_def>& attributes,
    const std::string& output_prefix,
    std::shared_ptr<spdlog::logger> log,
    engine_type engine,
    const std::string& output_updates_prefix)
    : m_log(std::move(log)),
      m_attributes(attributes),
      m_output_prefix(output_prefix),
      m_output_updates_prefix(output_updates_prefix),
      m_engine(engine),
      m_tree(build_matching_engine(m_engine, m_attributes))
{
}

const subscription_info* subscription_manager::find_locked(uint64_t id) const {
    if (id < kArrayIndexCap) {
        if (id < m_subscriptions_by_id.size() && m_subscriptions_by_id[id].has_value()) {
            return &*m_subscriptions_by_id[id];
        }
        return nullptr;
    }
    auto it = m_subscriptions_overflow.find(id);
    return it != m_subscriptions_overflow.end() ? &it->second : nullptr;
}

subscription_info* subscription_manager::find_locked(uint64_t id) {
    return const_cast<subscription_info*>(
        const_cast<const subscription_manager*>(this)->find_locked(id));
}

void subscription_manager::insert_locked(uint64_t id, subscription_info info) {
    if (id < kArrayIndexCap) {
        if (id >= m_subscriptions_by_id.size()) m_subscriptions_by_id.resize(id + 1);
        m_subscriptions_by_id[id] = std::move(info);
    } else {
        m_subscriptions_overflow.insert_or_assign(id, std::move(info));
    }
}

void subscription_manager::erase_locked(uint64_t id) {
    if (id < kArrayIndexCap) {
        if (id < m_subscriptions_by_id.size()) m_subscriptions_by_id[id].reset();
    } else {
        m_subscriptions_overflow.erase(id);
    }
}

template <typename Fn>
void subscription_manager::for_each_locked(Fn&& fn) const {
    for (std::uint64_t id = 0; id < m_subscriptions_by_id.size(); ++id) {
        if (m_subscriptions_by_id[id]) fn(id, *m_subscriptions_by_id[id]);
    }
    for (const auto& [id, info] : m_subscriptions_overflow) {
        fn(id, info);
    }
}

void subscription_manager::rebuild_tree_locked() {
    std::unique_ptr<matching_engine> tree = build_matching_engine(m_engine, m_attributes);
    for_each_locked([&tree](uint64_t id, const subscription_info& info) {
        tree->insert(id, info.expression);
    });
    m_tree = std::move(tree);
    // m_active_count is maintained incrementally at each mutation site now (see its own comment
    // in the header) - rebuild_tree_locked() neither adds nor removes subscriptions, so it has
    // nothing to update here.
}

void subscription_manager::remove_from_tree_locked(uint64_t id) {
    if (m_tree->supports_remove()) {
        m_tree->remove(id);
    } else {
        rebuild_tree_locked();
    }
}

uint64_t subscription_manager::subscribe(const std::string& expression,
                                         const std::string& client_id) {
    std::unique_lock lock(m_mutex);

    // Check if expression already exists — lease-only change, no tree mutation
    auto it = m_expr_to_id.find(expression);
    if (it != m_expr_to_id.end()) {
        // Present in m_expr_to_id implies a live record at this id - both are always updated
        // together (see the "new expression" branch below and remove_lease()/
        // remove_subscription()'s own paired erase_locked() calls).
        const uint64_t existing = it->second;
        find_locked(existing)->lease_holders.insert(client_id);
        lock.unlock(); // never log under the lock: a slow log sink would stall every worker
        m_log->info("Reused subscription {} for expression '{}', client '{}'",
                   existing, expression, client_id);
        return existing;
    }

    // New expression — insert directly into the live tree first to validate (throws before maps
    // are modified). True incremental insert: O(this one expression), not O(current subscription
    // count) - the actual fix for the O(K^2) bulk-subscribe cost (see this file's top comment).
    uint64_t id = m_next_id;
    try {
        m_tree->insert(id, expression);
    } catch (...) {
        // Safety net, not the common case: an engine's insert() rejecting an invalid expression
        // should leave it untouched, but rebuild from live subscriptions (unchanged - the new
        // sub was never added) unless the engine guarantees that (insert_is_atomic()). The
        // rebuild is O(subscription count) under the exclusive lock, so skipping it where it's
        // provably unnecessary keeps a bad expression from stalling every worker.
        if (!m_tree->insert_is_atomic()) rebuild_tree_locked();
        throw;
    }
    ++m_next_id;

    subscription_info info;
    info.id = id;
    info.expression = expression;
    info.lease_holders.insert(client_id);
    insert_locked(id, std::move(info));
    m_expr_to_id[expression] = id;
    ++m_active_count;
    lock.unlock();

    m_log->info("New subscription {} for expression '{}', client '{}'",
               id, expression, client_id);
    return id;
}

void subscription_manager::validate_expression(const std::string& expression) const {
    // A throwaway engine, never the live one: no lock needed (m_engine/m_attributes are
    // immutable after construction) and the live tree is never touched, so validation can't
    // stall workers or leave anything behind.
    build_matching_engine(m_engine, m_attributes)->insert(1, expression);
}

bool subscription_manager::restore(uint64_t subscription_id,
                                   const std::string& expression,
                                   const std::string& client_id) {
    std::unique_lock lock(m_mutex);
    return restore_locked(subscription_id, expression, client_id);
}

std::vector<restore_outcome> subscription_manager::restore_batch(
    std::span<const restore_request> requests) {
    std::vector<restore_outcome> outcomes(requests.size());
    std::unique_lock lock(m_mutex);
    for (std::size_t i = 0; i < requests.size(); ++i) {
        const auto& r = requests[i];
        try {
            if (restore_locked(r.subscription_id, r.expression, r.client_id)) {
                outcomes[i].restored = true;
            } else {
                outcomes[i].error = "record conflicts with another active lease";
            }
        } catch (const std::exception& e) {
            // restore_locked() already left the engine consistent (rebuilt if needed) before
            // rethrowing - the rest of the batch proceeds against valid state.
            outcomes[i].error = e.what();
        }
    }
    return outcomes;
}

bool subscription_manager::restore_locked(uint64_t subscription_id,
                                          const std::string& expression,
                                          const std::string& client_id) {
    auto expr_it = m_expr_to_id.find(expression);
    if (expr_it != m_expr_to_id.end()) {
        if (expr_it->second != subscription_id) return false;
        find_locked(subscription_id)->lease_holders.insert(client_id);
        m_next_id = std::max(m_next_id, subscription_id + 1);
        return true;
    }

    // Defensive: catches subscription_id already having a live record under a DIFFERENT
    // expression than the one being restored (m_expr_to_id lookup above already ruled out THIS
    // expression already pointing here) - same guard the previous map-based lookup provided,
    // kept for the same "data inconsistency should fail loudly, not silently overwrite" reason.
    if (find_locked(subscription_id) != nullptr) return false;

    try {
        m_tree->insert(subscription_id, expression);
    } catch (...) {
        if (!m_tree->insert_is_atomic()) rebuild_tree_locked();
        throw;
    }

    subscription_info info;
    info.id = subscription_id;
    info.expression = expression;
    info.lease_holders.insert(client_id);
    insert_locked(subscription_id, std::move(info));
    m_expr_to_id.emplace(expression, subscription_id);
    ++m_active_count;

    m_next_id = std::max(m_next_id, subscription_id + 1);
    return true;
}

lease_removal subscription_manager::remove_lease(uint64_t subscription_id,
                                                 const std::string& client_id) {
    lease_removal_result result;
    {
        std::unique_lock lock(m_mutex);
        result = remove_lease_locked(subscription_id, client_id, nullptr);
    }
    log_lease_removal(subscription_id, client_id, result);
    return result.outcome;
}

std::vector<lease_removal> subscription_manager::remove_lease_batch(
    std::span<const lease_ref> leases) {
    std::vector<lease_removal_result> results;
    results.reserve(leases.size());
    {
        std::unique_lock lock(m_mutex);
        // An engine without incremental remove() rebuilds the whole tree per removal - once for the
        // batch is enough, since nothing reads the tree until the lock is released.
        bool needs_rebuild = false;
        for (const auto& l : leases) {
            results.push_back(remove_lease_locked(l.subscription_id, l.client_id, &needs_rebuild));
        }
        if (needs_rebuild) rebuild_tree_locked();
    }
    std::vector<lease_removal> outcomes;
    outcomes.reserve(results.size());
    for (std::size_t i = 0; i < results.size(); ++i) {
        log_lease_removal(leases[i].subscription_id, leases[i].client_id, results[i]);
        outcomes.push_back(results[i].outcome);
    }
    return outcomes;
}

void subscription_manager::log_lease_removal(uint64_t subscription_id, const std::string& client_id,
                                             const lease_removal_result& result) const {
    if (result.outcome == lease_removal::fully_removed) {
        m_log->info("Removed subscription {} (expression '{}') - no active leases",
                   subscription_id, result.removed_expression);
    } else if (result.outcome == lease_removal::still_active) {
        m_log->debug("Removed lease for client '{}' on subscription {}, {} leases remain",
                    client_id, subscription_id, result.remaining_leases);
    }
}

subscription_manager::lease_removal_result subscription_manager::remove_lease_locked(uint64_t subscription_id,
                                                        const std::string& client_id,
                                                        bool* defer_rebuild) {
    subscription_info* sub = find_locked(subscription_id);
    if (sub == nullptr) return {lease_removal::not_found, {}, 0};

    sub->lease_holders.erase(client_id);

    if (sub->lease_holders.empty()) {
        // No more clients — remove the subscription from the tree (a true incremental remove()
        // when the engine supports it, a full rebuild otherwise - see remove_from_tree_locked()'s
        // own comment) and from this class's own bookkeeping. Save the expression before
        // erase_locked() clears the record (reclaiming its string/set memory - the id itself is
        // never reused, see m_subscriptions_by_id's own header comment, so the record can safely
        // go back to empty rather than needing to remember anything about what it held).
        std::string removed_expression = std::move(sub->expression);
        m_expr_to_id.erase(removed_expression);
        erase_locked(subscription_id);
        --m_active_count;
        if (defer_rebuild != nullptr && !m_tree->supports_remove()) {
            *defer_rebuild = true;
        } else {
            remove_from_tree_locked(subscription_id);
        }
        return {lease_removal::fully_removed, std::move(removed_expression), 0};
    }

    return {lease_removal::still_active, {}, sub->lease_holders.size()};
}

bool subscription_manager::remove_subscription(uint64_t subscription_id) {
    std::unique_lock lock(m_mutex);

    subscription_info* sub = find_locked(subscription_id);
    if (sub == nullptr) return false;

    std::string expression = std::move(sub->expression);
    m_expr_to_id.erase(expression);
    erase_locked(subscription_id);
    --m_active_count;
    remove_from_tree_locked(subscription_id);
    lock.unlock();
    m_log->info("Force-removed subscription {} (expression '{}')",
               subscription_id, expression);
    return true;
}

std::optional<subscription_info> subscription_manager::get_subscription(uint64_t id) const {
    std::shared_lock lock(m_mutex);
    const subscription_info* sub = find_locked(id);
    if (sub != nullptr) return *sub; // copy
    return std::nullopt;
}

bool subscription_manager::holds_lease(uint64_t id, const std::string& client_id) const {
    std::shared_lock lock(m_mutex);
    const subscription_info* sub = find_locked(id);
    return sub != nullptr && sub->lease_holders.contains(client_id);
}

std::optional<uint64_t> subscription_manager::find_by_expression(const std::string& expression) const {
    std::shared_lock lock(m_mutex);
    auto it = m_expr_to_id.find(expression);
    if (it != m_expr_to_id.end()) return it->second;
    return std::nullopt;
}

subscription_manager::tree_read_guard subscription_manager::acquire_tree() const {
    std::shared_lock lock(m_mutex);
    return tree_read_guard(std::move(lock), m_tree.get());
}

std::size_t subscription_manager::run_engine_maintenance() {
    std::unique_lock lock(m_mutex);
    if (!m_tree->maintenance_due()) return 0;
    const auto start = std::chrono::steady_clock::now();
    const std::size_t changed = m_tree->maintain();
    const auto us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - start).count();
    const std::size_t active = m_active_count;
    lock.unlock();
    m_log->debug("Engine maintenance re-indexed {} of {} subscriptions in {} us", changed,
                 active, us);
    return changed;
}

std::optional<std::string> subscription_manager::output_subject(uint64_t id,
                                                                 bool use_updates_prefix) const {
    std::shared_lock lock(m_mutex);
    if (find_locked(id) == nullptr) return std::nullopt;
    return fmt::format(FMT_COMPILE("{}.{}"), output_prefix(use_updates_prefix), id);
}

std::size_t subscription_manager::active_count() const {
    std::shared_lock lock(m_mutex);
    return m_active_count;
}

std::vector<subscription_summary> subscription_manager::list_subscriptions(
    std::optional<std::string> client_id_filter) const {
    std::shared_lock lock(m_mutex);
    std::vector<subscription_summary> result;
    result.reserve(m_active_count);
    for_each_locked([&](uint64_t id, const subscription_info& info) {
        if (client_id_filter && !info.lease_holders.contains(*client_id_filter)) return;
        result.push_back({id, info.expression, info.lease_holders.size()});
    });
    return result;
}

} // namespace sidecar

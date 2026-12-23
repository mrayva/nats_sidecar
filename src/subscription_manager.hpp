#pragma once

#include "config.hpp"
#include "matching_engine.hpp"
#include "writer_priority_shared_mutex.hpp"
#include <spdlog/spdlog.h>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace sidecar {

// Result of removing a single client's lease from a subscription.
enum class lease_removal {
    not_found,      // subscription_id doesn't exist (already gone)
    still_active,   // other clients still hold a lease on it
    fully_removed   // this was the last lease holder; subscription is gone
};

struct subscription_info {
    uint64_t id;
    std::string expression;
    // Clients holding active leases for this subscription
    std::unordered_set<std::string> lease_holders;
};

// One row of list_subscriptions()'s own output - deliberately narrower than subscription_info:
// lease_holder_count (not the raw lease_holders set) so a caller exposing this over a network
// endpoint (see sidecar.cpp's on_list_subscriptions_request()) isn't handed every other client's
// own identifier just by asking "what's subscribed right now" - see that endpoint's own comment
// for the full reasoning.
// One persisted lease to restore (see subscription_manager::restore_batch()).
struct restore_request {
    uint64_t subscription_id;
    std::string expression;
    std::string client_id;
};

// restore_batch()'s per-request result: `error` is empty when the lease was restored, otherwise
// why not - a conflict with already-restored state (restore() returning false) or the engine
// rejecting the expression (restore() throwing).
struct restore_outcome {
    bool restored = false;
    std::string error;
};

// One lease to drop (see subscription_manager::remove_lease_batch()).
struct lease_ref {
    uint64_t subscription_id;
    std::string client_id;
};

struct subscription_summary {
    uint64_t id;
    std::string expression;
    std::size_t lease_holder_count;
};

// Manages boolean expression subscriptions in the matching engine.
// One live matching_engine, mutated via true incremental insert() calls (see subscribe()/
// restore()) and protected by a shared_mutex: writers (subscribe/restore/remove, always on the
// single ASIO thread - see m_mutex's own comment) take a unique_lock, readers (worker threads'
// search() calls, via acquire_tree()) take a shared_lock, exactly like the multi-reader
// concurrent access this class's previous RCU-snapshot design already relied on being safe.
// Deliberately NOT lock-free for readers (unlike the pattern this replaced) - see
// subscription_manager.cpp's own top-of-file comment for why that trade is the actual fix here,
// not an accident.
class subscription_manager {
public:
    // `output_updates_prefix` empty (the default) is fine whenever output_stream_enabled is false
    // (see m_output_updates_prefix's own comment) - only a real deployment with the durable
    // output feature turned on needs to pass a non-empty value here.
    subscription_manager(const std::vector<attribute_def>& attributes,
                         const std::string& output_prefix,
                         std::shared_ptr<spdlog::logger> log,
                         // atree, not pstree: pstree structurally rejects list-attribute
                         // operators (one of/none of/all of - see README's pstree limitations) -
                         // this default is a "broadest expression syntax, engine choice doesn't
                         // matter" convenience for callers (mostly tests) that don't care which
                         // engine backs them, not config::engine's own default (see that field's
                         // own comment for the sidecar's actual, user-facing default, which is
                         // pstree). Bare "is null"-only subscriptions used to be a second reason
                         // (pstree rejected those outright too) - no longer true as of the
                         // per-attribute side-list fix (pstree@138a2f3, see README's own updated
                         // pstree limitations bullet) - list-valued attributes remain the one
                         // real reason this stays atree instead of matching config::engine.
                         engine_type engine = engine_type::atree,
                         const std::string& output_updates_prefix = "");

    // Subscribe with a boolean expression. Returns the subscription ID
    // (new or existing). Throws matching_engine_error on invalid expression.
    uint64_t subscribe(const std::string& expression, const std::string& client_id);

    // Throws matching_engine_error if `expression` would be rejected by this manager's engine,
    // without touching any live state. Lets a caller check an expression before doing anything
    // irreversible with it (see sidecar_engine::on_subscribe_request(), which must not register
    // an invalid expression in the permanent subscription registry).
    void validate_expression(const std::string& expression) const;

    // Restore a persisted subscription using its original ID. Returns false
    // if the record conflicts with already-restored state.
    bool restore(uint64_t subscription_id, const std::string& expression,
                 const std::string& client_id);

    // Remove a specific client's lease from a subscription.
    lease_removal remove_lease(uint64_t subscription_id, const std::string& client_id);

    // Batched restore()/remove_lease(): every request in one exclusive-lock hold, with results in
    // request order. Each single-item call has to wait for every in-flight worker search to finish
    // before it gets the lock (and holds back new ones meanwhile), so applying N writes one at a
    // time costs N of those drains; a batch pays one. Keep batches small enough that the hold
    // itself stays short (lease_manager uses kWriteChunk) and yield between them so workers - and,
    // on the I/O thread, NATS traffic - get to run.
    std::vector<restore_outcome> restore_batch(std::span<const restore_request> requests);
    std::vector<lease_removal> remove_lease_batch(std::span<const lease_ref> leases);

    // Remove all leases for a subscription. Returns true if it existed.
    bool remove_subscription(uint64_t subscription_id);

    // Look up subscription by ID
    std::optional<subscription_info> get_subscription(uint64_t id) const;

    // Whether `client_id` holds a lease on an active subscription `id`.
    bool holds_lease(uint64_t id, const std::string& client_id) const;

    // Look up subscription ID by expression string
    std::optional<uint64_t> find_by_expression(const std::string& expression) const;

    // RAII handle giving synchronous, lock-protected read access to the current live matching
    // tree - holds a shared_lock for its own lifetime. Must only be used synchronously (e.g.
    // across a matching_engine::search() call) and must never be held across an asio coroutine
    // suspension point: doing so would block every writer (subscribe/restore/remove) for as long
    // as the await takes, or worse. Let it go out of scope as soon as the synchronous match call
    // is done - see worker_pool.cpp's worker_loop() for the intended usage shape.
    class tree_read_guard {
    public:
        const matching_engine& operator*() const { return *m_tree; }
        const matching_engine* operator->() const { return m_tree; }
        explicit operator bool() const { return m_tree != nullptr; }

    private:
        friend class subscription_manager;
        tree_read_guard(std::shared_lock<writer_priority_shared_mutex> lock, const matching_engine* tree)
            : m_lock(std::move(lock)), m_tree(tree) {}

        std::shared_lock<writer_priority_shared_mutex> m_lock;
        const matching_engine* m_tree;
    };

    // Acquire synchronous read access to the current live tree. See tree_read_guard's own
    // comment for the usage contract.
    tree_read_guard acquire_tree() const;

    // Runs the engine's maintain() under the exclusive lock if maintenance_due() still holds
    // once the lock is taken (several workers may notice at once). Called by a worker that saw
    // maintenance_due() under its read guard, after releasing it - never while holding one.
    // Returns how many subscriptions the engine re-indexed.
    std::size_t run_engine_maintenance();

    // Output subject for `id` if it is still an active subscription right now, nullopt
    // otherwise (e.g. removed between a worker's search() and this call - already an expected,
    // silently-handled case at every call site, not a new failure mode). Cheap: a brief
    // shared_lock plus an O(1) map lookup, safe to call synchronously from a worker thread.
    //
    // `use_updates_prefix`: false (default) returns "<output_prefix>.<id>", the always-on
    // core/flush channel, unchanged from before this parameter existed. true returns
    // "<output_updates_prefix>.<id>" instead - the durable-JetStream-backed channel for
    // js-mode-input-sourced matches (see worker_pool.cpp's routing logic, gated on
    // config::output_stream_enabled AND queued_message::js_msg - this method itself doesn't know
    // or care which; it just builds whichever string the caller asked for).
    std::optional<std::string> output_subject(uint64_t id, bool use_updates_prefix = false) const;

    // The prefix output_subject() puts before ".<id>" - no lock and no liveness check: both
    // prefixes are fixed at construction. The publish hot path (worker_pool) builds
    // "<prefix>.<id>" itself from this for ids search() just returned, which were live at match
    // time by construction.
    const std::string& output_prefix(bool use_updates_prefix = false) const noexcept {
        return use_updates_prefix ? m_output_updates_prefix : m_output_prefix;
    }

    // Stats
    std::size_t active_count() const;

    // Snapshot of currently-active subscriptions, optionally filtered to just those `client_id`
    // leases (nullopt: every active subscription, the "what's the server actually doing"
    // admin use case - see sidecar.cpp's on_list_subscriptions_request()). No pagination here -
    // callers apply offset/limit themselves after filtering, since subscription counts at this
    // project's scale don't justify a streaming/cursor design. Order is unspecified (follows
    // for_each_locked()'s own array-then-overflow-map traversal order), same as every other
    // "no particular order" contract in this class.
    std::vector<subscription_summary> list_subscriptions(
        std::optional<std::string> client_id_filter = std::nullopt) const;

private:
    // Discards the current tree and rebuilds it from scratch by re-parsing and re-inserting
    // every expression in m_subscriptions. O(current subscription count) - only used where that
    // cost is unavoidable: as a safety net after a failed incremental insert() (see subscribe()/
    // restore()'s own comments), and as remove_from_tree_locked()'s own fallback for an engine
    // that doesn't support true removal (a-tree/be-tree - see matching_engine::supports_remove()'s
    // own comment for why this is no longer universal). Must be called with m_mutex already held
    // exclusively.
    void rebuild_tree_locked();

    // Removes `id` from the live tree - the actual real-removal path remove_lease()'s
    // fully_removed branch and remove_subscription() call, as opposed to rebuild_tree_locked()'s
    // OWN two call sites (subscribe()/restore()'s insert-failure rollback, unrelated to removal at
    // all). Uses the engine's own true incremental remove() when supported (pstree), falling back
    // to a full rebuild otherwise (a-tree/be-tree, unchanged behavior) - see matching_engine.hpp's
    // own supports_remove()/remove() doc comments for the full reasoning. Must be called with
    // m_mutex already held exclusively.
    void remove_from_tree_locked(uint64_t id);

    // restore()/remove_lease() bodies, for the single and batched forms. m_mutex held exclusively.
    bool restore_locked(uint64_t subscription_id, const std::string& expression,
                        const std::string& client_id);
    // Neither logs: what remove_lease_locked() did comes back for log_lease_removal(), called once
    // the lock is released.
    struct lease_removal_result {
        lease_removal outcome = lease_removal::not_found;
        std::string removed_expression;   // fully_removed only
        std::size_t remaining_leases = 0; // still_active only
    };
    // `defer_rebuild` non-null: for an engine without incremental remove(), set it instead of
    // rebuilding the tree here - the caller rebuilds once after its whole batch.
    lease_removal_result remove_lease_locked(uint64_t subscription_id, const std::string& client_id,
                                             bool* defer_rebuild);
    void log_lease_removal(uint64_t subscription_id, const std::string& client_id,
                           const lease_removal_result& result) const;

    // Below: the array-vs-overflow-map split (see m_subscriptions_by_id's own comment for why
    // both exist) collapsed into one small set of helpers so subscribe()/restore()/remove_lease()/
    // remove_subscription()/get_subscription()/output_subject()/rebuild_tree_locked() each call
    // one of these instead of repeating the "which structure does this id belong to" branch six
    // times over. All assume m_mutex is already held by the caller (shared or exclusive as
    // appropriate - these don't lock themselves).

    // Non-owning pointer to id's live record, or nullptr if id has no active subscription.
    subscription_info* find_locked(uint64_t id);
    const subscription_info* find_locked(uint64_t id) const;

    // Inserts a new live record for id (id must not already be live - callers check that via
    // find_locked() first, same as the map-based code this replaced did).
    void insert_locked(uint64_t id, subscription_info info);

    // Removes id's live record (id must currently be live). Does not touch m_active_count -
    // callers already do that alongside their own m_expr_to_id.erase() call.
    void erase_locked(uint64_t id);

    // Invokes fn(id, info) for every currently-live subscription, in no particular order - shared
    // by rebuild_tree_locked() (only needs info.expression) and list_subscriptions() (needs
    // info.expression and info.lease_holders.size() too), so the array-vs-overflow-map traversal
    // lives in exactly one place rather than being duplicated for the second caller.
    template <typename Fn>
    void for_each_locked(Fn&& fn) const;

    std::shared_ptr<spdlog::logger> m_log;

    // Protects everything below: the writer-only subscription bookkeeping AND the live tree
    // itself. Writers (subscribe/restore/remove, always on the single ASIO thread - near-zero
    // contention among writers by construction) take a unique_lock; readers (worker threads'
    // acquire_tree()/output_subject() calls) take a shared_lock, so concurrent searches across
    // worker threads remain exactly as concurrent as they were under the old RCU design.
    // Writer-priority, not std::shared_mutex: glibc's default rwlock lets readers starve the
    // writer indefinitely under steady matching load - see writer_priority_shared_mutex.hpp.
    mutable writer_priority_shared_mutex m_mutex;

    // Needed to rebuild the tree from scratch (rebuild_tree_locked()) and to construct a fresh
    // one at startup.
    std::vector<attribute_def> m_attributes;
    std::string m_output_prefix;
    // Empty when output_stream_enabled is false (the default) - output_subject()'s
    // use_updates_prefix=true path is simply never called in that case (worker_pool.cpp's own
    // routing logic gates on config::output_stream_enabled before ever passing true here), so an
    // empty prefix here never actually gets used to build a real subject.
    std::string m_output_updates_prefix;
    engine_type m_engine;

    // The one live matching tree, mutated in place via true incremental insert() calls -
    // protected by m_mutex (see above), not swapped wholesale on every write like the old
    // tree_snapshot/m_snapshot pattern this replaced.
    std::unique_ptr<matching_engine> m_tree;
    // No longer derivable as "m_subscriptions.size()" (a live hash map's own entry count) now
    // that subscriptions are array-indexed with dead slots left in place - maintained explicitly
    // at every mutation site instead (subscribe()/restore()'s new-subscription branches
    // increment, remove_lease()'s fully_removed and remove_subscription() decrement).
    // rebuild_tree_locked() no longer touches this - it neither adds nor removes subscriptions,
    // only reconstructs the tree from whatever's already live.
    std::size_t m_active_count = 0;

    // Writer-only state (protected by m_mutex)
    uint64_t m_next_id = 1;
    std::unordered_map<std::string, uint64_t> m_expr_to_id;

    // Indexed DIRECTLY by subscription id - not a hash map - for every id below
    // kArrayIndexCap. Ids are confirmed dense, monotonic, permanent integers in real use
    // (subscription_registry::resolve_id() hands them out as NATS JetStream KV bucket revision
    // numbers - see that function's own comment), so array indexing is available here in a way
    // it wouldn't be for a truly arbitrary key space. Validated via an isolated microbenchmark
    // before this change (array vs unordered_map, same workload shape): ~51-54% fewer cycles,
    // consistent across two fan-out levels - real hashtable/cache-locality cost eliminated, not
    // just relocated (see git history/README for the full writeup).
    //
    // A dead id's SLOT gets cleared (reset() - same memory-reclamation as unordered_map::erase())
    // but the array's own LENGTH only ever grows up to kArrayIndexCap, since a future restore()
    // for any previously-seen id must still land in bounds; ids themselves are never reused for a
    // different expression (the registry's own permanence guarantee already assumes the same id
    // resolves to the same expression forever, restore()'d or not - reusing a dead id here would
    // break that). Memory cost is therefore proportional to the highest id ever assigned
    // fleet-wide (capped), not the active count - accepted as a real, if usually small (each
    // empty slot costs a few bytes), tradeoff rather than pre-building a paged/compacting
    // structure with no evidence it's needed yet.
    //
    // kArrayIndexCap exists because ids aren't ALWAYS small in practice - restore() is a public
    // API that accepts a caller-supplied id directly (see restore()'s own doc comment), and this
    // class has to stay correct for an arbitrary uint64_t there even though the real production
    // path never produces one (a real test exercises exactly this: a ~0x9F3A7B2... id, simulating
    // an uncoordinated/externally-assigned id rather than the registry's own dense sequence).
    // 1 million comfortably covers any realistic fleet-wide cumulative subscription count for
    // this project's current scale (worst case ~1M * sizeof(std::optional<subscription_info>),
    // on the order of tens of MB, not a real concern) while still safely falling back to
    // m_subscriptions_overflow - functionally identical to this class's old, sole
    // std::unordered_map, just now the rarely-taken path - for anything larger, rather than
    // attempting a multi-terabyte allocation.
    static constexpr uint64_t kArrayIndexCap = 1'000'000;
    std::vector<std::optional<subscription_info>> m_subscriptions_by_id;
    std::unordered_map<uint64_t, subscription_info> m_subscriptions_overflow;
};

} // namespace sidecar

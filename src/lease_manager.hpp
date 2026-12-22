#pragma once

#include "subscription_manager.hpp"
#include <nats_asio/nats_asio.hpp>
#include <asio/awaitable.hpp>
#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>
#include <nlohmann/json_fwd.hpp>
#include <spdlog/spdlog.h>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace sidecar {

struct lease_manager_test_access;

// Outcome of lease_manager::delete_lease().
enum class lease_delete_result {
    failed,     // the KV delete failed; nothing changed locally
    deleted,    // the lease is gone (or already was) - drop the client's in-memory lease too
    superseded, // a renewal of this same lease was issued while the delete was in flight, so KV
                // holds the lease again - keep the in-memory lease (see delete_lease())
};

// Lease key format: <subscription-id>.<client-id>. The JSON value contains the
// complete subscription record, and NATS KV max_age enforces its TTL. Periodic
// reconciliation removes subscriptions whose records have expired, and loads live records this
// instance doesn't hold because it missed their (core NATS, at-most-once) subscribe request.

class lease_manager {
public:
    lease_manager(asio::io_context& ioc,
                  nats_asio::iconnection_sptr conn,
                  subscription_manager& sub_mgr,
                  const std::string& bucket,
                  uint32_t ttl_seconds,
                  uint32_t check_interval_seconds,
                  std::shared_ptr<spdlog::logger> log,
                  uint32_t replicas = 1); // JetStream replicas when creating the bucket

    ~lease_manager();

    // Validate/provision the KV bucket, restore leases, and start reconciliation.
    // Must be called after NATS connection is established.
    asio::awaitable<bool> start();

    // Create or refresh the server-owned lease record. The bucket TTL applies
    // to every write, so repeating subscribe safely renews the lease.
    asio::awaitable<bool> persist_lease(uint64_t subscription_id,
                                        const std::string& expression,
                                        const std::string& client_id);

    // After a failed persist_lease(): whether the client's lease stands anyway - KV is known to
    // hold it, or another write of it is still in flight. If not, drop the in-memory lease.
    bool lease_held_or_pending(uint64_t subscription_id, const std::string& client_id) const;

    asio::awaitable<lease_delete_result> delete_lease(uint64_t subscription_id,
                                                      const std::string& client_id);

    // Run a reconciliation pass now instead of at the next check interval (if one is running,
    // right after it). For when a subscribe request may just have been missed: after connecting,
    // or once the control subjects are subscribed. Until start() it is only noted.
    void reconcile_soon();

    void stop();

    // Build a lease key from subscription ID and client ID
    static std::string make_lease_key(uint64_t subscription_id, const std::string& client_id);

    // Parse a lease key back into subscription_id and client_id.
    // Returns false if the key format is invalid.
    static bool parse_lease_key(const std::string& key,
                                uint64_t& subscription_id,
                                std::string& client_id);

private:
    friend struct lease_manager_test_access;

    asio::awaitable<bool> ensure_bucket();
    // ensure_bucket()'s two branches, factored out for readability: check an
    // existing bucket's config against what this process expects, or create
    // a missing one from scratch.
    bool validate_existing_bucket(const nlohmann::json& info) const;
    asio::awaitable<bool> create_bucket(const std::string& stream_name,
                                        std::chrono::milliseconds timeout);
    asio::awaitable<bool> restore_leases();
    asio::awaitable<void> cleanup_loop();
    // One reconciliation pass over m_leases and the bucket, factored out of
    // cleanup_loop's timer-wait loop so it can be driven directly in tests
    // without waiting on a real check-interval timer.
    asio::awaitable<void> reconcile_once();
    asio::awaitable<std::pair<nats_asio::message, nats_asio::status>>
    request_plain(const std::string& subject, const std::string& payload,
                  std::chrono::milliseconds timeout);
    asio::awaitable<std::pair<nats_asio::kv_entry, nats_asio::status>>
    get_lease(const std::string& key);
    asio::awaitable<std::pair<std::vector<std::string>, nats_asio::status>>
    list_lease_keys();
    // get_lease() for every key, with up to kMaxLeaseGetsInFlight requests outstanding, calling
    // on_result(index into keys, entry, status) on the I/O thread as each reply arrives (so in
    // completion order, not key order). Returns once every key has been handled. A pass with one
    // request in flight at a time spent ~155us per lease on a local server - nearly all of it
    // round-trip wait - and would grow with network latency to a remote one.
    static constexpr std::size_t kMaxLeaseGetsInFlight = 64;
    using lease_get_handler =
        std::function<void(std::size_t, nats_asio::kv_entry&, const nats_asio::status&)>;
    asio::awaitable<void> get_leases(const std::vector<std::string>& keys,
                                     const lease_get_handler& on_result);

    // Whether restore_leases()/reconcile_once() can use this listed key at all.
    static bool usable_lease_key(const std::string& key);
    // The subscription a lease entry describes; nullopt if it is marked deleted. Throws if the
    // record is malformed or doesn't match its key.
    static std::optional<restore_request> parse_record(const std::string& key,
                                                       const nats_asio::kv_entry& entry);
    // One lease read from KV, to be loaded into the subscription manager.
    struct pending_restore {
        std::string key;
        uint64_t revision;
        std::chrono::system_clock::time_point created;
    };
    // Loads one chunk (requests[i] belongs to pending[i]) and tracks what was loaded. Returns how
    // many were; the rest are logged and noted in m_rejected.
    std::size_t apply_restores(std::span<const restore_request> requests,
                               std::span<const pending_restore> pending);
    void reject(const std::string& key, uint64_t revision, std::string_view why);

    // Attempts at reading the leases during startup, and the wait before the second one (doubled
    // for each after that).
    static constexpr int kRestoreAttempts = 4;
    std::chrono::milliseconds m_restore_retry_delay{500};

    // Leases restored/removed per subscription_manager lock hold. Every write waits for the
    // in-flight worker searches to drain and blocks new ones while it waits, and it runs on the
    // I/O thread - so one write per lease made a mass expiry (or a large restore) cost one drain
    // per lease and stall NATS I/O for each. A chunk pays one drain; between chunks,
    // yield_to_io() lets workers and NATS traffic run. 128 is ~1 ms of pstree inserts
    // (benchmarks/reload_latency_bench.cpp --write-batch).
    static constexpr std::size_t kWriteChunk = 128;
    static asio::awaitable<void> yield_to_io();

    asio::io_context& m_ioc;
    nats_asio::iconnection_sptr m_conn;
    subscription_manager& m_sub_mgr;
    std::string m_bucket;
    uint32_t m_ttl_seconds;
    uint32_t m_replicas;
    uint32_t m_check_interval_seconds;
    std::shared_ptr<spdlog::logger> m_log;
    std::unique_ptr<asio::steady_timer> m_cleanup_timer;

    // Every lease this instance holds, by lease key. `write_seq` orders writes to one key: it is
    // bumped synchronously when persist_lease()/delete_lease() issues its KV request (before the
    // first suspension). reconcile_once() and delete_lease() note it before awaiting KV and act on
    // the reply only if it is unchanged afterwards - otherwise a renewal was issued while their
    // own request was in flight (all on the one I/O thread, but interleaved at co_await points),
    // so their reply no longer describes the lease and acting on it would drop a live
    // subscription whose lease KV holds again.
    struct tracked_lease {
        std::chrono::system_clock::time_point expiry;
        uint64_t write_seq = 0;
        bool in_kv = false;    // KV confirmed it (written or read), and no delete since
        int pending_puts = 0;  // persist_lease() calls awaiting KV's answer
    };
    std::unordered_map<std::string, tracked_lease> m_leases;
    uint64_t m_next_write_seq = 0;
    // Marks a write to `key` as issued now (creating its entry if needed) and returns its seq.
    uint64_t begin_write(const std::string& key);

    // Keys written or deleted by this instance since the running reconcile pass started. A listed
    // key it doesn't track has no write_seq to compare, and an unsubscribe erases its entry: this
    // is what keeps the pass from loading a lease again from a reply that predates the unsubscribe.
    std::unordered_set<std::string> m_written_this_pass;
    bool m_reconciling = false;

    bool m_reconcile_requested = false;
    // Set by reconcile_once() if KV didn't answer for the listing or some lease. The next pass
    // then comes after m_reconcile_retry_delay (doubled each time, up to the check interval):
    // JetStream may need a moment after the server restart that made the sidecar reconnect.
    bool m_pass_incomplete = false;
    std::chrono::milliseconds m_reconcile_retry_delay{1000};

    // Records that couldn't be loaded, by key, with the revision seen: not parsed (or logged)
    // again on every pass unless the lease is written again.
    std::unordered_map<std::string, uint64_t> m_rejected;

    std::atomic<bool> m_stopping{false};
};

} // namespace sidecar

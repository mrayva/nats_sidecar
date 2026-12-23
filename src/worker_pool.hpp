#pragma once

#include "config.hpp"
#include "event_bridge.hpp"
#include "nats_link_status.hpp"
#include "subscription_manager.hpp"
#include <nats_asio/nats_asio.hpp>
#include <asio/io_context.hpp>
#include <asio/awaitable.hpp>
#include <concurrentqueue/moodycamel/blockingconcurrentqueue.h>
#include <spdlog/spdlog.h>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace sidecar {

// One NATS PUB frame per id in `matched_ids` that has an entry in
// `output_subjects` (ids missing from the map - e.g. a subscription removed
// between search and publish - are silently skipped), all sharing the same
// payload. Exposed as a free function (rather than kept inline in the
// publish coroutine) so its exact wire output is directly testable.
struct pub_frames {
    std::string wire;
    std::size_t count = 0;
};
pub_frames build_pub_frames(const std::vector<uint64_t>& matched_ids,
                            const std::unordered_map<uint64_t, std::string>& output_subjects,
                            std::span<const char> payload);

class worker_pool {
public:
    struct stats {
        uint64_t processed = 0;
        uint64_t matched = 0;
        uint64_t published = 0;
        uint64_t match_failures = 0;
        uint64_t input_dropped = 0;
        uint64_t publish_tasks_dropped = 0;
        uint64_t publish_failures = 0;
        std::size_t queue_depth = 0;
        std::size_t queue_bytes = 0;
        std::size_t publish_inflight = 0;
        std::size_t publish_inflight_bytes = 0;
        // Wall-clock time spent estimating publish size and reserving publish capacity for a
        // matched row (worker_pool.cpp, between search() returning and the publish coroutine
        // being handed to the I/O thread) - NOT the async publish coroutine itself (frame
        // serialization/write/backpressure wait live there, deliberately excluded: mixing real
        // CPU cost with network I/O/backpressure wait time in one average would be the same
        // "obvious metric can lie to you" trap this project's own "true sustained rate"
        // methodology already avoids elsewhere). Only rows that actually reach the publish
        // coroutine count - a row dropped by the publish_max_inflight backpressure check never
        // really got fanned out, so it isn't counted here. fanout_time_count is the number of
        // such rows, not messages - a columnar batch's rows are counted individually.
        uint64_t fanout_time_ns_total = 0;
        uint64_t fanout_time_count = 0;

        // matching_engine::search() time alone, one row at a time - see match_timing.hpp.
        // A previous, similarly-scoped avg_match_us/match_time_ns_total pair was removed: a real
        // `perf` profile found its clock_gettime + 1-in-8-row sampling design both wildly
        // inaccurate (its timing-sample estimate was ~100-140x off from ground truth) and
        // non-trivially expensive on its own (~7.6% CPU just for the clock_gettime calls). This
        // pair replaces it with an RDTSC-based cycle count over one row in
        // kMatchTimingSampleInterval (match_timing.hpp says why not every row), accumulated via
        // match_timing.hpp's thread_local counters and drained once per
        // deserialize_and_match/deserialize_and_match_columnar() call - see worker_loop().
        // match_time_count counts the timed rows, so cycles_total / count is still the mean
        // search() time. Converted to microseconds only at stats-report time via
        // cycles_per_microsecond().
        uint64_t match_time_cycles_total = 0;
        uint64_t match_time_count = 0;
    };

    worker_pool(asio::io_context& ioc, const config& cfg,
                const attribute_schema& schema,
                subscription_manager& sub_mgr,
                nats_asio::iconnection_sptr conn,
                std::shared_ptr<spdlog::logger> log);
    ~worker_pool();

    // Spawn N worker threads. Must be called once.
    void start();

    // Signal workers to stop, drain the queue, and join threads. Blocks the caller. When that is
    // the I/O thread nothing is published meanwhile, so queued messages beyond the publish limits
    // are dropped - shut down with drain() to avoid that.
    void stop();

    // From here on, workers wait for publish capacity instead of dropping messages. For the moments
    // between the io_context stopping and drain() running on it again; drain() or stop() must follow.
    void prepare_drain();

    // Graceful stop, run on the I/O thread: stops accepting input, then lets the workers finish the
    // queue while the I/O thread keeps publishing. Workers wait for publish capacity instead of
    // dropping messages (see prepare_drain()). After `timeout` it falls back to stop(). Returns whether every queued
    // message was processed in time; follow with wait_for_publications().
    asio::awaitable<bool> drain(std::chrono::milliseconds timeout);

    // Enqueue a payload for worker processing (move semantics). Plain
    // queue-group mode: no ack concept, matching today's at-most-once
    // behavior exactly. `columnar` marks this payload as a pg_zerialize-style
    // columnar batch (see event_bridge.hpp's deserialize_and_match_columnar) -
    // set per-message from the originating connection's own `columnar` flag,
    // since one process can mix columnar and non-columnar connections.
    // Returns false when shutdown has begun or a queue limit is reached.
    bool enqueue(std::vector<char> payload, bool columnar = false);

    // JetStream-consumer-mode overload: the payload's originating js_message
    // and the specific connection's own js_sub travel with it so the worker
    // can resolve delivery (ack/nak/term) against the *right* consumer
    // after processing completes, not just at enqueue time - see
    // worker_loop()'s four resolution cases. A process can have any number
    // of js-mode connections live at once, each with its own js_sub, so
    // this is per-message rather than a single pool-wide handle.
    bool enqueue(std::vector<char> payload, nats_asio::js_message js_msg,
                 nats_asio::ijs_subscription_sptr js_sub, bool columnar = false);

    // Wait for every accepted publication coroutine to complete.
    asio::awaitable<bool> wait_for_publications(std::chrono::milliseconds timeout);

    // Approximate queue depth.
    std::size_t queue_depth() const;

    // Atomically read aggregate stats from all workers.
    stats get_stats() const;

private:
    // Published/publish_failures/publish_inflight are touched from inside the
    // publish drain posted onto m_ioc via asio::co_spawn(..., detached).
    // That coroutine can outlive any particular worker_pool instance (e.g. if
    // it's still suspended when the pool is destroyed), so it captures a
    // shared_ptr to this block by value rather than references into the pool
    // itself - a dangling reference there would be a use-after-free the type
    // system can't catch.
    struct publish_counters {
        std::atomic<uint64_t> published{0};
        std::atomic<uint64_t> publish_failures{0};
        std::atomic<std::size_t> publish_inflight{0};
        // Sum of each in-flight task's own upfront estimated wire size (see
        // estimate_pub_bytes() in worker_pool.cpp) - reserved before a task
        // is spawned, released when it completes, bounding aggregate
        // publish memory regardless of how many tasks are concurrently
        // in flight (publish_max_inflight alone only bounds their count).
        std::atomic<std::size_t> publish_inflight_bytes{0};
    };

    void worker_loop(unsigned int worker_id);

    // Stops accepting input and tells the workers to exit once the queue is empty.
    void request_stop();

    // One matched message's publish work, handed from a worker to the I/O thread: its frames are
    // written as "<prefix>.<id>" PUBs, then its reservation is released and (on success) its
    // JetStream message acked.
    struct publish_job {
        std::vector<row_match> matches;
        std::string output_prefix;
        std::size_t reserved_bytes = 0;
        nats_asio::ijs_subscription_sptr js_sub;
        std::optional<nats_asio::js_message> js_msg;
    };

    // Worker -> I/O thread hand-off. Workers push jobs onto a lock-free queue and post to the
    // io_context only when no drain is already scheduled (`scheduled`), so under load they almost
    // never touch asio's scheduler mutex - profiling (2026-12-20) showed workers blocking ~2,900
    // times per 30M rows on it under real NATS, one co_spawn per message. One drain coroutine
    // then packs many messages' frames into each write_raw(). Shared (not a pool member by value)
    // for the same reason as publish_counters: a scheduled drain can outlive the pool.
    struct publish_dispatch {
        moodycamel::ConcurrentQueue<publish_job> jobs;
        std::atomic<bool> scheduled{false};
        nats_asio::iconnection_sptr conn;
        std::shared_ptr<spdlog::logger> log;
        std::shared_ptr<publish_counters> counters;
        std::chrono::milliseconds backpressure_timeout{0};
        std::size_t chunk_bytes = 0;
        // Touched only by the one active drain (see drain_publish_jobs()), reused across passes.
        std::vector<publish_job> batch;
        std::string wire;
    };
    static asio::awaitable<void> drain_publish_jobs(std::shared_ptr<publish_dispatch> d);
    void submit_publish_job(publish_job job);

    // The element actually carried through m_queue. js_msg/js_sub are both
    // nullopt/null for plain queue-group-mode payloads (no ack concept,
    // matches today's behavior); both populated for JetStream-consumer-mode
    // payloads, whose delivery must be resolved (ack/nak/term) - against
    // this specific js_sub, not any other live connection's - once
    // processing finishes.
    struct queued_message {
        std::vector<char> payload;
        std::optional<nats_asio::js_message> js_msg;
        nats_asio::ijs_subscription_sptr js_sub;
        bool columnar = false;
    };
    bool enqueue_impl(queued_message qm);

    // Posts an ack()/term() call for a JetStream message onto m_ioc,
    // detached - same pattern as the publish drain,
    // since ack()/term() are themselves coroutines that need m_conn's I/O
    // thread, but worker_loop runs on a plain std::thread. Captures m_log
    // and the given js_sub by value (not `this`), so the posted coroutine
    // stays valid even if this worker_pool is destroyed while it's still
    // suspended - the exact same lifetime concern publish_counters already
    // solves for the publish path.
    void spawn_ack(nats_asio::ijs_subscription_sptr js_sub, nats_asio::js_message msg);
    void spawn_term(nats_asio::ijs_subscription_sptr js_sub, nats_asio::js_message msg);

    // Below: the reserve-then-check-then-rollback-on-reject atomic dance worker_loop()'s direct
    // path has always done inline, extracted into shared helpers so the adaptive count-path
    // (see worker_loop()'s own comment) can never drift from it - same comparison, same atomics,
    // same thresholds, on both call sites.

    // Reserves one publish-task slot and `estimated_bytes` against the configured limits. A
    // message alone in flight is exempt from the byte limit, so an oversized one can go out.
    // Returns true (reserved - caller may proceed) or false (rejected - already rolled back both
    // reservations; caller still bumps m_publish_tasks_dropped and `continue`s itself, matching
    // this dance's pre-refactor inline shape).
    bool try_reserve_publish_capacity(std::size_t estimated_bytes);

    // try_reserve_publish_capacity(), except that during drain() it waits for capacity instead of
    // failing. Never call it while holding a tree_read_guard.
    bool reserve_publish_capacity(std::size_t estimated_bytes);

    // True-up an already-reserved publish_inflight_bytes amount from a provisional (count-pass)
    // estimate to the real one, via a single signed delta - NOT a second independent
    // reservation: publish_inflight's own task-slot reservation happens exactly once per message
    // regardless of path, and the publish drain releases exactly one reservation's
    // worth of bytes at completion via its own captured `reserved_bytes` - a second
    // try_reserve_publish_capacity() call here would double-reserve and leak on release.
    // Returns false (leaving the reservation unchanged) if growing it would exceed the byte cap.
    [[nodiscard]] bool adjust_reserved_publish_bytes(std::size_t old_estimate, std::size_t new_estimate);

    // Releases an already-made reservation with no corresponding publish task ever spawned - the
    // count-path "kept but the real match then found nothing after all" edge. Required, not
    // optional: without it, repeated mispredicted-then-empty messages permanently leak
    // publish_inflight/publish_inflight_bytes capacity. Distinct from the backpressure-drop
    // rollback inside try_reserve_publish_capacity() - this one does NOT bump
    // m_publish_tasks_dropped, since this message was never actually rejected by backpressure.
    void release_reserved_publish_capacity(std::size_t estimated_bytes);

    asio::io_context& m_ioc;
    binary_format m_format;
    // Set once at construction from cfg.output_format (see that field's own comment) - unset
    // means "same as m_format", passed straight through to deserialize_and_match_columnar's own
    // identically-defaulted parameter. Row-mode ignores this entirely (see enqueue()/worker_loop
    // below - only the columnar branch reads it), since row-mode has no re-encode step to
    // decouple.
    std::optional<binary_format> m_output_format;
    const attribute_schema& m_schema;
    subscription_manager& m_sub_mgr;
    nats_asio::iconnection_sptr m_conn;
    std::shared_ptr<spdlog::logger> m_log;

    // Set once at construction from cfg.engine - sidecar.cpp constructs m_sub_mgr and this pool
    // from the SAME cfg, so this can never diverge from what subscription_manager's own live
    // tree actually is (subscription_manager itself keeps its own copy private, with no public
    // getter - see its own m_engine field's comment). Used only to gate worker_loop()'s adaptive
    // count-then-emit dispatch to pstree specifically (the only engine matching_engine::
    // supports_count() is true for) - a-tree/be-tree messages always take the direct,
    // byte-for-byte-unchanged path regardless of this field.
    engine_type m_engine;

    unsigned int m_thread_count;
    std::atomic<bool> m_running{false};
    std::atomic<bool> m_accepting{false};
    std::atomic<bool> m_wait_for_publish_capacity{false}; // see prepare_drain()
    std::atomic<unsigned int> m_live_workers{0};

    std::size_t m_queue_max_messages;
    std::size_t m_queue_max_bytes;
    std::size_t m_publish_max_inflight;
    std::chrono::milliseconds m_publish_backpressure_timeout;
    std::size_t m_publish_chunk_bytes;
    std::size_t m_publish_max_inflight_bytes;

    // Gates output routing (see worker_loop()'s own comment where this is used): when false (the
    // default), every matched row publishes to subscription_manager::output_subject()'s default
    // (core/flush) prefix regardless of source - zero behavior change for a deployment that
    // hasn't opted into durable output. When true, a row sourced from a js-mode input connection
    // (queued_message::js_msg set) routes to the updates/durable prefix instead.
    bool m_output_stream_enabled;

    moodycamel::BlockingConcurrentQueue<queued_message> m_queue;
    std::vector<std::thread> m_threads;
    std::mutex m_enqueue_mutex;
    std::atomic<std::size_t> m_queued_messages{0};
    std::atomic<std::size_t> m_queued_bytes{0};
    std::shared_ptr<publish_counters> m_publish_counters = std::make_shared<publish_counters>();
    std::shared_ptr<publish_dispatch> m_publish_dispatch = std::make_shared<publish_dispatch>();

    // Aggregate stats (relaxed atomics)
    std::atomic<uint64_t> m_processed{0};
    std::atomic<uint64_t> m_matched{0};
    std::atomic<uint64_t> m_match_failures{0};
    std::atomic<uint64_t> m_input_dropped{0};
    std::atomic<uint64_t> m_publish_tasks_dropped{0};
    std::atomic<uint64_t> m_fanout_time_ns_total{0};
    std::atomic<uint64_t> m_fanout_time_count{0};
    std::atomic<uint64_t> m_match_time_cycles_total{0};
    std::atomic<uint64_t> m_match_time_count{0};
};

// Machine-readable mirror of sidecar_engine::stats_loop()'s own "stats: ..." text log line, same
// field names, same values - exposed as a free function (like build_pub_frames above) so its
// exact output is directly testable without capturing spdlog output. Only emitted when
// config::stats_format is "json" or "both" (see stats_loop()), under a distinct "stats_json:"
// log prefix so it can never collide with a "stats:"-matching grep.
// With `nats`, the NATS connection state is added as a "nats" object (see nats_link_status.hpp).
std::string build_stats_json(uint64_t received, const worker_pool::stats& ws,
                              std::size_t subscriptions, double avg_fanout_us,
                              double avg_match_us,
                              const nats_link_status::snapshot* nats = nullptr);

} // namespace sidecar

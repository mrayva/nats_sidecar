#include "worker_pool.hpp"
#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/redirect_error.hpp>
#include <asio/steady_timer.hpp>
#include <asio/use_awaitable.hpp>
#include <nlohmann/json.hpp>
#include <charconv>
#include <chrono>
#include <string_view>

namespace sidecar {

namespace {
// Renders " <size>\r\n" at `p`; buffer needs 23 bytes free.
char* put_size_line(char* p, std::size_t size) {
    *p++ = ' ';
    p = std::to_chars(p, p + 20, size).ptr;
    *p++ = '\r';
    *p++ = '\n';
    return p;
}

void append_pub_frame(std::string& wire, const std::string& subject,
                      std::span<const char> payload) {
    char tail[24];
    char* end = put_size_line(tail, payload.size());
    wire.append("PUB ", 4);
    wire.append(subject);
    wire.append(tail, static_cast<std::size_t>(end - tail));
    wire.append(payload.data(), payload.size());
    wire.append("\r\n", 2);
}

// Same frame, subject built in place as "<prefix>.<id>" - what every matched row's publish
// actually uses (see drain_publish_jobs()). Equivalent to formatting the subject
// with subscription_manager::output_subject() first, minus a heap-allocated string per id.
//
// Runs on the single I/O thread once per published frame - the output side's binding constraint
// under high fan-out - so it avoids fmt's back_inserter (one push_back per character): the
// numeric part ".<id> <size>\r\n" is rendered with to_chars into one stack buffer and the
// frame goes in as five bulk appends. Together with dropping the per-id subject resolution on
// the worker side: ~+20% output frames/s and ~+11% rows/s in sidecar_pipeline_bench at high
// fan-out (3000 subs, 5% selectivity, pstree, arrow).
void append_pub_frame(std::string& wire, std::string_view prefix, uint64_t sub_id,
                      std::span<const char> payload) {
    char tail[48];
    char* p = tail;
    *p++ = '.';
    p = std::to_chars(p, p + 20, sub_id).ptr;
    p = put_size_line(p, payload.size());
    wire.append("PUB ", 4);
    wire.append(prefix);
    wire.append(tail, static_cast<std::size_t>(p - tail));
    wire.append(payload.data(), payload.size());
    wire.append("\r\n", 2);
}
} // namespace

pub_frames build_pub_frames(const std::vector<uint64_t>& matched_ids,
                            const std::unordered_map<uint64_t, std::string>& output_subjects,
                            std::span<const char> payload) {
    pub_frames frames;
    // Rough upper-bound estimate (subject/size overhead is small relative to
    // the payload for most workloads) to avoid repeated reallocation while
    // appending one frame per matched subscription.
    frames.wire.reserve(matched_ids.size() * (payload.size() + 64));

    for (uint64_t sub_id : matched_ids) {
        auto subj_it = output_subjects.find(sub_id);
        if (subj_it == output_subjects.end()) continue;
        append_pub_frame(frames.wire, subj_it->second, payload);
        ++frames.count;
    }
    return frames;
}

std::string build_stats_json(uint64_t received, const worker_pool::stats& ws,
                              std::size_t subscriptions, double avg_fanout_us,
                              double avg_match_us,
                              const nats_link_status::snapshot* nats) {
    nlohmann::json j = {
        {"received", received},
        {"processed", ws.processed},
        {"matched", ws.matched},
        {"published", ws.published},
        {"match_failures", ws.match_failures},
        {"publish_failures", ws.publish_failures},
        {"input_dropped", ws.input_dropped},
        {"publish_tasks_dropped", ws.publish_tasks_dropped},
        {"subscriptions", subscriptions},
        {"queue_depth", ws.queue_depth},
        {"queue_bytes", ws.queue_bytes},
        {"publish_inflight", ws.publish_inflight},
        {"avg_fanout_us", avg_fanout_us},
        {"avg_match_us", avg_match_us}
    };
    if (nats) j["nats"] = to_json(*nats);
    return j.dump();
}

worker_pool::worker_pool(asio::io_context& ioc, const config& cfg,
                         const attribute_schema& schema,
                         subscription_manager& sub_mgr,
                         nats_asio::iconnection_sptr conn,
                         std::shared_ptr<spdlog::logger> log)
    : m_ioc(ioc), m_format(cfg.format), m_output_format(cfg.output_format), m_schema(schema),
      m_sub_mgr(sub_mgr), m_conn(std::move(conn)), m_log(std::move(log)), m_engine(cfg.engine),
      m_thread_count(cfg.worker_threads > 0 ? cfg.worker_threads
                                            : std::thread::hardware_concurrency()),
      m_queue_max_messages(cfg.input_queue_max_messages),
      m_queue_max_bytes(cfg.input_queue_max_bytes),
      m_publish_max_inflight(cfg.publish_max_inflight),
      m_publish_backpressure_timeout(cfg.publish_backpressure_timeout_ms),
      m_publish_chunk_bytes(cfg.publish_chunk_bytes),
      m_publish_max_inflight_bytes(cfg.publish_max_inflight_bytes),
      m_output_stream_enabled(cfg.output_stream_enabled)
{
    if (m_thread_count == 0) m_thread_count = 1;
    m_publish_dispatch->conn = m_conn;
    m_publish_dispatch->log = m_log;
    m_publish_dispatch->counters = m_publish_counters;
    m_publish_dispatch->backpressure_timeout = m_publish_backpressure_timeout;
    m_publish_dispatch->chunk_bytes = m_publish_chunk_bytes;
}

worker_pool::~worker_pool() {
    stop();
}

void worker_pool::start() {
    if (m_running.exchange(true)) return; // already started
    m_accepting.store(true, std::memory_order_release);

    m_threads.reserve(m_thread_count);
    m_live_workers.store(m_thread_count, std::memory_order_release);
    for (unsigned int i = 0; i < m_thread_count; ++i) {
        m_threads.emplace_back(&worker_pool::worker_loop, this, i);
    }
    m_log->info("Worker pool started with {} threads", m_thread_count);
}

void worker_pool::request_stop() {
    std::lock_guard<std::mutex> lock(m_enqueue_mutex);
    m_accepting.store(false, std::memory_order_release);
    m_running.store(false, std::memory_order_release);
}

void worker_pool::prepare_drain() {
    m_wait_for_publish_capacity.store(true, std::memory_order_release);
}

asio::awaitable<bool> worker_pool::drain(std::chrono::milliseconds timeout) {
    prepare_drain(); // first, so no worker sees the pool stopping without also seeing this
    request_stop();

    asio::steady_timer timer(co_await asio::this_coro::executor);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    bool drained = true;
    while (m_live_workers.load(std::memory_order_acquire) != 0) {
        if (std::chrono::steady_clock::now() >= deadline) {
            drained = false;
            break;
        }
        timer.expires_after(std::chrono::milliseconds(5));
        std::error_code ec;
        co_await timer.async_wait(asio::redirect_error(asio::use_awaitable, ec));
    }
    stop();
    co_return drained;
}

void worker_pool::stop() {
    // Joining blocks the caller, which may be the I/O thread - the only one that frees publish
    // capacity. A worker still waiting for some would never get it.
    m_wait_for_publish_capacity.store(false, std::memory_order_release);
    request_stop();
    if (m_threads.empty()) return; // never started, or already stopped

    for (auto& t : m_threads) {
        if (t.joinable()) t.join();
    }
    m_threads.clear();
    m_log->info("Worker pool stopped");
}

bool worker_pool::enqueue(std::vector<char> payload, bool columnar) {
    return enqueue_impl(queued_message{std::move(payload), std::nullopt, nullptr, columnar});
}

bool worker_pool::enqueue(std::vector<char> payload, nats_asio::js_message js_msg,
                          nats_asio::ijs_subscription_sptr js_sub, bool columnar) {
    return enqueue_impl(queued_message{
        std::move(payload), std::move(js_msg), std::move(js_sub), columnar});
}

bool worker_pool::enqueue_impl(queued_message qm) {
    std::lock_guard<std::mutex> lock(m_enqueue_mutex);
    // Backpressure here (queue full/shutting down) intentionally leaves any
    // JetStream message unacked rather than acking or terming it - ack_wait
    // will trigger real redelivery once there's room, matching the "leave
    // unacked on transient failure" rule the rest of worker_loop follows.
    if (!m_accepting.load(std::memory_order_acquire) ||
        m_queued_messages.load(std::memory_order_relaxed) >= m_queue_max_messages ||
        qm.payload.size() > m_queue_max_bytes - std::min(
            m_queue_max_bytes, m_queued_bytes.load(std::memory_order_relaxed))) {
        m_input_dropped.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    const auto bytes = qm.payload.size();
    m_queued_messages.fetch_add(1, std::memory_order_relaxed);
    m_queued_bytes.fetch_add(bytes, std::memory_order_relaxed);
    if (!m_queue.enqueue(std::move(qm))) {
        m_queued_messages.fetch_sub(1, std::memory_order_relaxed);
        m_queued_bytes.fetch_sub(bytes, std::memory_order_relaxed);
        m_input_dropped.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    return true;
}

void worker_pool::spawn_ack(nats_asio::ijs_subscription_sptr js_sub, nats_asio::js_message msg) {
    if (!js_sub) return;
    auto log = m_log;
    asio::co_spawn(m_ioc,
        [js_sub = std::move(js_sub), msg = std::move(msg), log]() mutable -> asio::awaitable<void> {
            auto s = co_await js_sub->ack(msg);
            if (s.failed()) {
                log->warn("Failed to ack JetStream input message (stream_seq={}): {}",
                          msg.stream_sequence, s.error());
            }
        },
        asio::detached);
}

void worker_pool::spawn_term(nats_asio::ijs_subscription_sptr js_sub, nats_asio::js_message msg) {
    if (!js_sub) return;
    auto log = m_log;
    asio::co_spawn(m_ioc,
        [js_sub = std::move(js_sub), msg = std::move(msg), log]() mutable -> asio::awaitable<void> {
            auto s = co_await js_sub->term(msg);
            if (s.failed()) {
                log->warn("Failed to term JetStream input message (stream_seq={}): {}",
                          msg.stream_sequence, s.error());
            }
        },
        asio::detached);
}

bool worker_pool::try_reserve_publish_capacity(std::size_t estimated_bytes) {
    const auto previous_inflight = m_publish_counters->publish_inflight.fetch_add(
        1, std::memory_order_acq_rel);
    const auto previous_inflight_bytes = m_publish_counters->publish_inflight_bytes.fetch_add(
        estimated_bytes, std::memory_order_acq_rel);
    // With nothing else in flight the byte cap doesn't apply: a message whose own estimate exceeds
    // it would otherwise be dropped every time, however idle the pool - never published, and in
    // JetStream mode redelivered forever. At most one such message is admitted at a time, and its
    // frames are still built and written in publish_chunk_bytes pieces.
    if (previous_inflight >= m_publish_max_inflight ||
        (previous_inflight > 0 &&
         previous_inflight_bytes + estimated_bytes > m_publish_max_inflight_bytes)) {
        m_publish_counters->publish_inflight.fetch_sub(1, std::memory_order_acq_rel);
        m_publish_counters->publish_inflight_bytes.fetch_sub(
            estimated_bytes, std::memory_order_acq_rel);
        return false;
    }
    return true;
}

bool worker_pool::reserve_publish_capacity(std::size_t estimated_bytes) {
    while (!try_reserve_publish_capacity(estimated_bytes)) {
        if (!m_wait_for_publish_capacity.load(std::memory_order_acquire)) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

bool worker_pool::adjust_reserved_publish_bytes(std::size_t old_estimate, std::size_t new_estimate) {
    if (new_estimate > old_estimate) {
        const std::size_t delta = new_estimate - old_estimate;
        const auto previous = m_publish_counters->publish_inflight_bytes.fetch_add(
            delta, std::memory_order_acq_rel);
        // Same exception as there: a message alone in flight (this one's own slot is the 1).
        if (previous + delta > m_publish_max_inflight_bytes &&
            m_publish_counters->publish_inflight.load(std::memory_order_acquire) > 1) {
            // Growing the provisional (count-pass) reservation to the real size would exceed the
            // byte cap - same check try_reserve_publish_capacity() applies to a fresh reservation.
            m_publish_counters->publish_inflight_bytes.fetch_sub(delta, std::memory_order_acq_rel);
            return false;
        }
    } else if (new_estimate < old_estimate) {
        m_publish_counters->publish_inflight_bytes.fetch_sub(
            old_estimate - new_estimate, std::memory_order_acq_rel);
    }
    return true;
}

void worker_pool::release_reserved_publish_capacity(std::size_t estimated_bytes) {
    m_publish_counters->publish_inflight.fetch_sub(1, std::memory_order_acq_rel);
    m_publish_counters->publish_inflight_bytes.fetch_sub(estimated_bytes, std::memory_order_acq_rel);
}

std::size_t worker_pool::queue_depth() const {
    return m_queued_messages.load(std::memory_order_relaxed);
}

worker_pool::stats worker_pool::get_stats() const {
    return {
        m_processed.load(std::memory_order_relaxed),
        m_matched.load(std::memory_order_relaxed),
        m_publish_counters->published.load(std::memory_order_relaxed),
        m_match_failures.load(std::memory_order_relaxed),
        m_input_dropped.load(std::memory_order_relaxed),
        m_publish_tasks_dropped.load(std::memory_order_relaxed),
        m_publish_counters->publish_failures.load(std::memory_order_relaxed),
        m_queued_messages.load(std::memory_order_relaxed),
        m_queued_bytes.load(std::memory_order_relaxed),
        m_publish_counters->publish_inflight.load(std::memory_order_relaxed),
        m_publish_counters->publish_inflight_bytes.load(std::memory_order_relaxed),
        m_fanout_time_ns_total.load(std::memory_order_relaxed),
        m_fanout_time_count.load(std::memory_order_relaxed),
        m_match_time_cycles_total.load(std::memory_order_relaxed),
        m_match_time_count.load(std::memory_order_relaxed)
    };
}

void worker_pool::submit_publish_job(publish_job job) {
    auto& d = *m_publish_dispatch;
    const std::size_t reserved = job.reserved_bytes;
    if (!d.jobs.enqueue(std::move(job))) {
        // Allocation failure inside the queue: nothing was handed off, so give the reservation
        // back here and count it like a failed publish (a js message stays unacked).
        release_reserved_publish_capacity(reserved);
        m_publish_counters->publish_failures.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    // Only the worker that flips `scheduled` false -> true posts a drain; every other one just
    // leaves its job for the drain already scheduled or running. acq_rel on both this exchange and
    // the drain's own clearing exchange is what makes the hand-off lossless - see
    // drain_publish_jobs().
    if (!d.scheduled.exchange(true, std::memory_order_acq_rel)) {
        asio::co_spawn(m_ioc, drain_publish_jobs(m_publish_dispatch), asio::detached);
    }
}

// Runs on the I/O thread. At most one drain is active at a time: a new one is only posted after
// the previous one cleared `scheduled`, and a drain clears it only once it holds no jobs and no
// buffered frames. Per job, the observable contract is the one the old per-message publish
// coroutine had: frames are written in bounded chunks (publish_chunk_bytes), the job's reservation
// is released once its frames are written or have failed, `published` counts a job's frames only
// if all of them were written, every failed job counts one publish_failure, and its JetStream
// message is acked only after a successful write. What changes is that consecutive jobs share
// writes, so one write_raw() usually carries many messages' frames.
asio::awaitable<void> worker_pool::drain_publish_jobs(std::shared_ptr<publish_dispatch> d) {
    constexpr std::size_t kMaxJobsPerPass = 64;
    if (d->batch.size() < kMaxJobsPerPass) d->batch.resize(kMaxJobsPerPass);
    std::vector<std::size_t> frames(kMaxJobsPerPass);
    std::vector<char> ok(kMaxJobsPerPass);

    for (;;) {
        const std::size_t n = d->jobs.try_dequeue_bulk(d->batch.begin(), kMaxJobsPerPass);
        if (n == 0) {
            // Clearing with an RMW (not a plain store) is deliberate: if a worker's exchange(true)
            // came first, this one reads its value and so synchronizes with it, making that
            // worker's enqueued job visible to the size_approx() below. If the worker's exchange
            // comes after, it reads false and posts a new drain itself.
            d->scheduled.exchange(false, std::memory_order_acq_rel);
            if (d->jobs.size_approx() == 0) co_return;
            if (d->scheduled.exchange(true, std::memory_order_acq_rel)) co_return; // a new drain owns it
            continue;
        }

        auto& counters = *d->counters;
        std::string& wire = d->wire;
        if (wire.capacity() < d->chunk_bytes) wire.reserve(d->chunk_bytes);
        std::size_t open_from = 0; // first job with frames in `wire` (or still being appended)

        // Marks jobs [from, to) as failed after a failed write, counting each once.
        auto fail_jobs = [&](std::size_t from, std::size_t to) {
            for (std::size_t j = from; j < to; ++j) {
                if (!ok[j]) continue;
                ok[j] = 0;
                counters.publish_failures.fetch_add(1, std::memory_order_relaxed);
            }
        };
        auto flush = [&]() -> asio::awaitable<bool> {
            if (wire.empty()) co_return true;
            if (d->conn->is_backpressure_active()) {
                auto drain_status = co_await d->conn->wait_for_drain(d->backpressure_timeout);
                if (drain_status.failed()) {
                    d->log->warn("Output backpressure wait failed: {}", drain_status.error());
                    wire.clear();
                    co_return false;
                }
            }
            auto write_status = co_await d->conn->write_raw(
                std::span<const char>(wire.data(), wire.size()));
            wire.clear();
            if (write_status.failed()) {
                d->log->warn("Failed to write matched publications: {}", write_status.error());
                co_return false;
            }
            co_return true;
        };

        try {
            for (std::size_t i = 0; i < n; ++i) {
                frames[i] = 0;
                ok[i] = 1;
                // An empty buffer means every earlier job's frames are already written (or
                // failed), so a failure from here on can only involve jobs i and later.
                if (wire.empty()) open_from = i;
                const auto& job = d->batch[i];
                bool job_failed = false;
                for (const auto& rm : job.matches) {
                    std::span<const char> payload(rm.payload.data(), rm.payload.size());
                    for (uint64_t sub_id : rm.matched_ids) {
                        append_pub_frame(wire, job.output_prefix, sub_id, payload);
                        ++frames[i];
                        if (wire.size() >= d->chunk_bytes) {
                            if (!co_await flush()) {
                                fail_jobs(open_from, i + 1);
                                open_from = i + 1;
                                job_failed = true;
                                break;
                            }
                            open_from = i; // jobs before i are now fully written
                        }
                    }
                    if (job_failed) break;
                }
            }
            if (!co_await flush()) fail_jobs(open_from, n);
        } catch (const std::exception& e) {
            wire.clear();
            d->log->error("Publication task failed: {}", e.what());
            fail_jobs(0, n);
        }
        // A rare oversized frame can leave a much larger buffer behind; don't keep it forever.
        if (wire.capacity() > 2 * d->chunk_bytes) std::string().swap(wire);

        for (std::size_t i = 0; i < n; ++i) {
            auto job = std::move(d->batch[i]);
            d->batch[i] = publish_job{};
            if (ok[i]) counters.published.fetch_add(frames[i], std::memory_order_relaxed);
            counters.publish_inflight.fetch_sub(1, std::memory_order_acq_rel);
            counters.publish_inflight_bytes.fetch_sub(job.reserved_bytes, std::memory_order_acq_rel);
            // Ack only after a successful write - a failed one leaves the message unacked, so
            // ack_wait triggers real redelivery instead of silent loss.
            if (ok[i] && job.js_sub && job.js_msg) {
                auto ack_status = co_await job.js_sub->ack(*job.js_msg);
                if (ack_status.failed()) {
                    d->log->warn("Failed to ack JetStream input message (stream_seq={}): {}",
                                 job.js_msg->stream_sequence, ack_status.error());
                }
            }
        }
    }
}

asio::awaitable<bool> worker_pool::wait_for_publications(
    std::chrono::milliseconds timeout) {
    asio::steady_timer timer(co_await asio::this_coro::executor);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (m_publish_counters->publish_inflight.load(std::memory_order_acquire) != 0) {
        if (std::chrono::steady_clock::now() >= deadline) co_return false;
        timer.expires_after(std::chrono::milliseconds(10));
        std::error_code ec;
        co_await timer.async_wait(asio::redirect_error(asio::use_awaitable, ec));
        if (ec && ec != asio::error::operation_aborted) co_return false;
    }
    co_return true;
}

void worker_pool::worker_loop(unsigned int worker_id) {
    m_log->debug("Worker {} started", worker_id);

    queued_message qm;
    while (m_running.load(std::memory_order_acquire) ||
           m_queued_messages.load(std::memory_order_acquire) != 0) {
        // Block with timeout to allow checking m_running for graceful shutdown
        bool got = m_queue.wait_dequeue_timed(
            qm, std::chrono::milliseconds(100));

        if (!got) continue;

        m_queued_messages.fetch_sub(1, std::memory_order_relaxed);
        m_queued_bytes.fetch_sub(qm.payload.size(), std::memory_order_relaxed);

        std::span<const char> payload_span(qm.payload.data(), qm.payload.size());

        // row_matches unifies both paths: a non-columnar message always
        // yields 0 or 1 entries (its own payload, verbatim - the exact
        // behavior this replaces); a columnar message yields 0..N entries,
        // one per row that matched something. Everything from here on
        // (stats, malformed/empty/matched branches, the publish hand-off)
        // is one shared code path for both, differing only in how many
        // entries row_matches holds.
        std::optional<std::vector<row_match>> row_matches;

        // Backpressure-adaptive dispatch (columnar + pstree only - see m_engine's own comment):
        // cheap, lock-free peek at CURRENT publish_inflight/publish_inflight_bytes, taken before
        // acquiring the tree at all. This is a heuristic ("would the real gate likely reject
        // something roughly this size right now"), not a commitment - the real, authoritative
        // decision is still the identical fetch_add-based check in try_reserve_publish_capacity()
        // below, on whichever path reaches it. When the peek says "probably fine" (the common
        // case, and the ONLY case for a-tree/be-tree or row-mode), everything below behaves
        // exactly as it did before this change - byte-for-byte the same code path.
        const bool adaptive_eligible = qm.columnar && (m_engine == engine_type::pstree);
        bool likely_under_pressure = false;
        if (adaptive_eligible) {
            auto peek_inflight = m_publish_counters->publish_inflight.load(std::memory_order_acquire);
            auto peek_bytes = m_publish_counters->publish_inflight_bytes.load(std::memory_order_acquire);
            likely_under_pressure = (peek_inflight >= m_publish_max_inflight) ||
                                     (peek_bytes >= m_publish_max_inflight_bytes);
        }

        bool dropped_by_adaptive_gate = false;
        bool adaptive_no_match = false;
        bool already_reserved = false;
        std::size_t reserved_bytes = 0;
        std::size_t adaptive_matched_row_count = 0;
        bool engine_maintenance_due = false;

        {
            // Synchronous, lock-protected read access to the current live tree. tree_guard's
            // shared_lock must not survive past this block - never held across the
            // publish drain (which can suspend on backpressure) -
            // see subscription_manager::tree_read_guard's own doc comment for why.
            // Never empty: subscription_manager always holds an engine (build_matching_engine
            // never returns null), with or without subscriptions.
            auto tree_guard = m_sub_mgr.acquire_tree();

            if (adaptive_eligible && likely_under_pressure) {
                // Count-only pass: get each row's match COUNT without ever materializing which
                // ids matched - see event_bridge.hpp's count_match_columnar_batch() for why this
                // is cheaper than the real match specifically for a message likely to be
                // dropped anyway. Runs against the SAME tree_guard snapshot a real match would
                // use below (no writer can intervene between this and a fallback real pass -
                // both see identical frozen state), so a "kept" verdict here and the real
                // match's own row count can never structurally disagree.
                auto count_est = count_match_columnar_batch(
                    *tree_guard, m_schema, m_format, payload_span, m_log);
                if (count_est) {
                    adaptive_matched_row_count = count_est->matched_row_count;
                    if (adaptive_matched_row_count == 0) {
                        // Nothing matched in any row: there is nothing to publish, so no capacity
                        // is needed - and it must be acked like the normal no-match path, not
                        // counted as a backpressure drop (which leaves a JetStream message
                        // unacked for redelivery).
                        adaptive_no_match = true;
                    } else if (!try_reserve_publish_capacity(count_est->estimated_bytes)) {
                        // WIN: the real match (deserialize_and_match_columnar(), matchEvent()'s
                        // own expensive push_back-heavy walk) never ran at all for this message.
                        // Except in drain(), which waits for capacity instead of dropping: the
                        // direct path below then does that, after tree_guard is released (waiting
                        // under it could deadlock with a writer on the I/O thread).
                        dropped_by_adaptive_gate =
                            !m_wait_for_publish_capacity.load(std::memory_order_acquire);
                    } else {
                        // Misprediction: the peek looked like pressure, but this specific
                        // message's own real estimate fits after all. Fall through to the real,
                        // unchanged match below - already_reserved/reserved_bytes let the
                        // backpressure block further down true up this provisional reservation
                        // instead of reserving a second time.
                        already_reserved = true;
                        reserved_bytes = count_est->estimated_bytes;
                        row_matches = deserialize_and_match_columnar(
                            *tree_guard, m_schema, m_format, payload_span, m_log, m_output_format);
                    }
                }
                // count_est == nullopt (malformed batch): row_matches stays nullopt, falls
                // through to the direct path below exactly as if adaptive dispatch had never
                // run - one shared malformed-input handler, not duplicated here.
            }

            if (!dropped_by_adaptive_gate && !adaptive_no_match && !already_reserved && !row_matches) {
                // Direct path: byte-for-byte today's code, unconditionally reached whenever the
                // adaptive branch above didn't run or didn't decide anything (not under
                // pressure, wrong engine, row-mode, or its own count pass came back malformed).
                if (qm.columnar) {
                    row_matches = deserialize_and_match_columnar(
                        *tree_guard, m_schema, m_format, payload_span, m_log, m_output_format);
                } else {
                    auto matches = deserialize_and_match(
                        *tree_guard, m_schema, m_format, payload_span, m_log);
                    if (matches) {
                        row_matches.emplace();
                        if (!matches->empty()) {
                            row_matches->push_back({std::move(*matches), std::move(qm.payload)});
                        }
                    }
                }
            }
            engine_maintenance_due = tree_guard->maintenance_due();
        }
        // Only after the read guard is gone: run_engine_maintenance() takes the exclusive lock.
        if (engine_maintenance_due) m_sub_mgr.run_engine_maintenance();

        if (adaptive_no_match) {
            m_processed.fetch_add(1, std::memory_order_relaxed);
            if (qm.js_msg) spawn_ack(qm.js_sub, std::move(*qm.js_msg));
            qm.payload.clear();
            continue;
        }

        if (dropped_by_adaptive_gate) {
            // Stat parity with the direct path below: m_processed increments unconditionally
            // once this message has been dequeued and attempted (true here too - the count pass
            // genuinely ran), regardless of what happens after; m_matched already increments on
            // the direct path's own drop branch before ITS backpressure check runs (a message
            // dropped by backpressure still counts as "matched" in stats) - the count-pass's
            // exact matched_row_count (not the approximated estimated_bytes) preserves that same
            // observable meaning here, specifically under the high-pressure conditions where
            // this branch fires most. match_timing stays untouched here deliberately (see
            // count_message()'s own comment in event_bridge.hpp for why folding a cheap
            // count-only pass into avg_match_us would be misleading) - only a real search() call
            // ever feeds that stat.
            m_processed.fetch_add(1, std::memory_order_relaxed);
            m_publish_tasks_dropped.fetch_add(1, std::memory_order_relaxed);
            m_matched.fetch_add(adaptive_matched_row_count, std::memory_order_relaxed);
            qm.payload.clear();
            continue;
        }

        {
            auto [match_cycles, match_count] = drain_match_timing();
            if (match_count > 0) {
                m_match_time_cycles_total.fetch_add(match_cycles, std::memory_order_relaxed);
                m_match_time_count.fetch_add(match_count, std::memory_order_relaxed);
            }
        }

        m_processed.fetch_add(1, std::memory_order_relaxed);

        if (!row_matches) {
            // Malformed payload (or, for a columnar batch, any row's match
            // failing outright) - a poison message that will never succeed
            // no matter how many times it's redelivered. term(), not ack:
            // this is a real, visible "permanently gave up" signal (shows
            // up in js_get_consumer_info's stats) rather than a silent drop.
            m_match_failures.fetch_add(1, std::memory_order_relaxed);
            if (already_reserved) release_reserved_publish_capacity(reserved_bytes);
            if (qm.js_msg) spawn_term(qm.js_sub, std::move(*qm.js_msg));
            qm.payload.clear();
            continue;
        }

        if (row_matches->empty()) {
            // Legitimately processed, nothing matched (in any row) - ack
            // now. Otherwise every non-matching message (most real traffic,
            // for any given filter) would sit unacked until ack_wait and
            // redeliver forever for no reason.
            if (already_reserved) release_reserved_publish_capacity(reserved_bytes);
            if (qm.js_msg) spawn_ack(qm.js_sub, std::move(*qm.js_msg));
            qm.payload.clear();
            continue;
        }

        m_matched.fetch_add(row_matches->size(), std::memory_order_relaxed);

        // Start of the timed fan-out-resolution window (see stats::fanout_time_ns_total's own
        // comment for exactly what this does and deliberately does not cover) - only recorded if
        // this row_matches actually reaches asio::co_spawn() below, not the backpressure-drop
        // path (see that branch's own `continue` - a dropped message never really got fanned out).
        auto fanout_start = std::chrono::steady_clock::now();

        // Upfront estimate of this message's total publish wire size (same
        // per-frame estimate build_pub_frames() itself uses), reserved
        // against publish_inflight_bytes BEFORE any buffer is actually
        // built. publish_max_inflight alone only bounds the number of
        // concurrent publish tasks - each one could still independently
        // grow toward publish_chunk_bytes before ever checking connection
        // backpressure, so up to publish_max_inflight * publish_chunk_bytes
        // could accumulate with no aggregate cap (a real near-miss found
        // 2026-08-29, right after the chunking fix: RSS climbed toward
        // multiple GB/instance under sustained high fan-out). Reserving the
        // estimate here, before the task is even spawned, bounds aggregate
        // outstanding publish memory the same way input_queue_max_bytes
        // already bounds aggregate input memory.
        std::size_t estimated_bytes = 0;
        for (const auto& rm : *row_matches) {
            estimated_bytes += rm.matched_ids.size() * (rm.payload.size() + 64);
        }

        if (already_reserved) {
            // True-up the count-pass's provisional reservation to the real value - NOT a second
            // independent reservation (see adjust_reserved_publish_bytes()'s own comment for why
            // that would double-reserve/leak). publish_inflight's own task-slot reservation
            // already happened exactly once, above, in try_reserve_publish_capacity().
            if (!adjust_reserved_publish_bytes(reserved_bytes, estimated_bytes)) {
                // The real estimate no longer fits under the byte cap: give back the whole
                // provisional reservation and treat it exactly like a failed fresh reservation.
                release_reserved_publish_capacity(reserved_bytes);
                if (!m_wait_for_publish_capacity.load(std::memory_order_acquire) ||
                    !reserve_publish_capacity(estimated_bytes)) {
                    m_publish_tasks_dropped.fetch_add(1, std::memory_order_relaxed);
                    qm.payload.clear();
                    continue;
                }
            }
            reserved_bytes = estimated_bytes;
        } else if (!reserve_publish_capacity(estimated_bytes)) {
            m_publish_tasks_dropped.fetch_add(1, std::memory_order_relaxed);
            // Backpressure at the inflight-publish-task/byte limit: leave
            // any js_msg unacked (do not ack, do not term) so ack_wait
            // triggers real redelivery once there's room - this is the
            // actual mechanism that closes the loss gap plain queue-group
            // mode had no equivalent of.
            qm.payload.clear();
            continue;
        } else {
            reserved_bytes = estimated_bytes;
        }

        // Hand the match off to the I/O thread (see submit_publish_job()/drain_publish_jobs()):
        // the write, the reservation release and - only after a successful write - the
        // JetStream ack all happen there, so ack stays ordered strictly after publish.
        // Output subject for every matched id is "<prefix>.<id>", written straight into the wire
        // buffer by drain_publish_jobs() - nothing is resolved per id here. Every id in
        // row_matches came out of search() while tree_guard's shared lock was held, so it was a
        // live subscription at match time; a subscription removed after that still gets this one
        // message, the same window the previous per-id output_subject() lookup (a shared lock +
        // a formatted string + a hash-map insert per distinct id, which dominated per-row cost at
        // high fan-out) only narrowed, never closed.
        // Source-routed output: a row arriving via a js-mode input connection (qm.js_msg set -
        // see queued_message's own comment and the two enqueue() overloads) routes to the
        // durable/updates prefix instead of the always-on core/flush prefix, but ONLY when
        // output_stream_enabled is true - a deployment using js-mode input purely for ingestion
        // durability sees every row published exactly as before. One message's rows share one
        // source, so this is a single branch per message.
        const bool via_updates = m_output_stream_enabled && qm.js_msg.has_value();
        std::string output_prefix = m_sub_mgr.output_prefix(via_updates);

        auto fanout_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - fanout_start);
        m_fanout_time_ns_total.fetch_add(
            static_cast<uint64_t>(fanout_ns.count()), std::memory_order_relaxed);
        m_fanout_time_count.fetch_add(row_matches->size(), std::memory_order_relaxed);

        // reserved_bytes already holds the right value here - set above, either directly (the
        // direct/non-adaptive path) or trued-up from the count-pass's provisional estimate (the
        // adaptive "kept" path); it is what the drain releases once this job is written.
        submit_publish_job(publish_job{std::move(*row_matches), std::move(output_prefix),
                                       reserved_bytes, qm.js_sub, std::move(qm.js_msg)});

        qm.payload.clear();
    }

    m_log->debug("Worker {} stopped", worker_id);
    m_live_workers.fetch_sub(1, std::memory_order_acq_rel);
}

} // namespace sidecar

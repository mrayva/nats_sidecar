#include "lease_manager.hpp"
#include <algorithm>
#include <charconv>
#include <utility>
#include <asio/this_coro.hpp>
#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/post.hpp>
#include <asio/redirect_error.hpp>
#include <asio/use_awaitable.hpp>
#include <nlohmann/json.hpp>

#include "jetstream_replicas.hpp"

namespace sidecar {

lease_manager::lease_manager(asio::io_context& ioc,
                             nats_asio::iconnection_sptr conn,
                             subscription_manager& sub_mgr,
                             const std::string& bucket,
                             uint32_t ttl_seconds,
                             uint32_t check_interval_seconds,
                             std::shared_ptr<spdlog::logger> log,
                             uint32_t replicas)
    : m_ioc(ioc), m_conn(std::move(conn)), m_sub_mgr(sub_mgr),
      m_bucket(bucket), m_ttl_seconds(ttl_seconds), m_replicas(replicas),
      m_check_interval_seconds(check_interval_seconds),
      m_log(std::move(log))
{}

lease_manager::~lease_manager() { stop(); }

asio::awaitable<std::pair<nats_asio::message, nats_asio::status>>
lease_manager::request_plain(const std::string& subject,
                             const std::string& payload,
                             std::chrono::milliseconds timeout) {
    co_return co_await m_conn->request(
        subject, std::span<const char>(payload.data(), payload.size()), timeout);
}

asio::awaitable<std::pair<nats_asio::kv_entry, nats_asio::status>>
lease_manager::get_lease(const std::string& key) {
    co_return co_await m_conn->kv_get(m_bucket, key, std::chrono::seconds(5));
}

asio::awaitable<std::pair<std::vector<std::string>, nats_asio::status>>
lease_manager::list_lease_keys() {
    co_return co_await m_conn->kv_keys(m_bucket, std::chrono::seconds(5));
}

asio::awaitable<void> lease_manager::get_leases(const std::vector<std::string>& keys,
                                               const lease_get_handler& on_result) {
    if (keys.empty()) co_return;
    auto ex = co_await asio::this_coro::executor;
    std::size_t next = 0;
    std::size_t running = std::min(kMaxLeaseGetsInFlight, keys.size());
    asio::steady_timer all_done(ex, asio::steady_timer::time_point::max());
    // Each worker takes the next unclaimed key until none remain. All of them, and this frame,
    // run on the one I/O thread, so the shared counters need no synchronization, and this frame
    // (which they reference) outlives them because it waits for the last one below.
    const std::size_t workers = running;
    for (std::size_t w = 0; w < workers; ++w) {
        asio::co_spawn(ex,
            [this, &keys, &on_result, &next, &running, &all_done]() -> asio::awaitable<void> {
                while (next < keys.size()) {
                    const std::size_t i = next++;
                    auto entry_result = co_await get_lease(keys[i]);
                    auto& [entry, status] = entry_result;
                    try {
                        on_result(i, entry, status);
                    } catch (const std::exception& e) {
                        m_log->error("lease_manager: handling lease '{}' failed: {}", keys[i], e.what());
                    }
                }
                if (--running == 0) all_done.cancel();
            },
            asio::detached);
    }
    // Workers may all finish before this frame first suspends (a reply that completes without
    // suspending - e.g. not connected), and cancel() only wakes a wait already pending: so wait
    // only while some are still running. Nothing else runs between the check and the wait.
    while (running > 0) {
        std::error_code ec;
        co_await all_done.async_wait(asio::redirect_error(asio::use_awaitable, ec));
    }
}

std::string lease_manager::make_lease_key(uint64_t subscription_id,
                                          const std::string& client_id) {
    return std::to_string(subscription_id) + "." + client_id;
}

uint64_t lease_manager::begin_write(const std::string& key) {
    auto [it, inserted] = m_leases.try_emplace(key);
    if (inserted) {
        it->second.expiry = std::chrono::system_clock::now() + std::chrono::seconds(m_ttl_seconds);
    }
    it->second.write_seq = ++m_next_write_seq;
    if (m_reconciling) m_written_this_pass.insert(key);
    return it->second.write_seq;
}

bool lease_manager::parse_lease_key(const std::string& key,
                                    uint64_t& subscription_id,
                                    std::string& client_id) {
    auto dot = key.find('.');
    if (dot == std::string::npos || dot == 0 || dot == key.size() - 1) {
        return false;
    }

    auto id_str = key.substr(0, dot);
    auto [ptr, ec] = std::from_chars(id_str.data(), id_str.data() + id_str.size(),
                                     subscription_id);
    if (ec != std::errc{} || ptr != id_str.data() + id_str.size()) return false;

    client_id = key.substr(dot + 1);
    return true;
}

asio::awaitable<bool> lease_manager::ensure_bucket() {
    constexpr auto timeout = std::chrono::seconds(5);

    const std::string stream_name = "KV_" + m_bucket;
    const std::string info_subject = "$JS.API.STREAM.INFO." + stream_name;
    auto info_reply_result = co_await request_plain(info_subject, "{}", timeout);
    auto& [info_reply, info_status] = info_reply_result;

    if (info_status.failed()) {
        m_log->error("lease_manager: failed to inspect KV bucket '{}': {}",
                     m_bucket, info_status.error());
        co_return false;
    }

    nlohmann::json info;
    bool missing = false;
    try {
        info = nlohmann::json::parse(
            std::string_view(info_reply.payload.data(), info_reply.payload.size()));
        missing = info.contains("error") && info["error"].value("code", 0) == 404;
    } catch (const std::exception& e) {
        m_log->error("lease_manager: invalid stream info response: {}", e.what());
        co_return false;
    }

    if (!missing) co_return validate_existing_bucket(info);
    co_return co_await create_bucket(stream_name, timeout);
}

bool lease_manager::validate_existing_bucket(const nlohmann::json& info) const {
    if (info.contains("error") || !info.contains("config")) {
        auto description = info.contains("error")
            ? info["error"].value("description", "stream info failed")
            : std::string("missing stream config");
        m_log->error("lease_manager: failed to inspect bucket '{}': {}", m_bucket, description);
        return false;
    }

    const uint64_t expected_max_age = static_cast<uint64_t>(m_ttl_seconds) * 1'000'000'000ULL;
    const std::string expected_subject = "$KV." + m_bucket + ".>";

    const auto& cfg = info["config"];
    const auto max_age = cfg.value("max_age", uint64_t{0});
    const auto history = cfg.value("max_msgs_per_subject", int64_t{0});
    const auto subjects = cfg.value("subjects", std::vector<std::string>{});
    const bool subject_ok = std::find(subjects.begin(), subjects.end(),
                                      expected_subject) != subjects.end();
    if (max_age != expected_max_age || history != 1 || !subject_ok) {
        m_log->error(
            "lease_manager: bucket '{}' configuration mismatch "
            "(expected ttl={}s, history=1, subject='{}')",
            m_bucket, m_ttl_seconds, expected_subject);
        return false;
    }

    warn_on_replica_mismatch(*m_log, "KV_" + m_bucket, cfg, m_replicas);
    m_log->info("lease_manager: validated KV bucket '{}' (TTL={}s)", m_bucket, m_ttl_seconds);
    return true;
}

asio::awaitable<bool> lease_manager::create_bucket(const std::string& stream_name,
                                                    std::chrono::milliseconds timeout) {
    const uint64_t expected_max_age = static_cast<uint64_t>(m_ttl_seconds) * 1'000'000'000ULL;
    const std::string expected_subject = "$KV." + m_bucket + ".>";

    nlohmann::json stream_config = {
        {"name", stream_name},
        {"subjects", {expected_subject}},
        {"retention", "limits"},
        {"storage", "file"},
        {"max_msgs", -1},
        {"max_bytes", -1},
        {"max_age", expected_max_age},
        {"max_msgs_per_subject", 1},
        {"max_msg_size", -1},
        {"discard", "old"},
        {"num_replicas", m_replicas},
        {"allow_rollup_hdrs", true},
        {"deny_delete", true},
        {"allow_direct", true}
    };
    auto create_reply_result = co_await request_plain(
        "$JS.API.STREAM.CREATE." + stream_name, stream_config.dump(), timeout);
    auto& [create_reply, create_status] = create_reply_result;
    if (create_status.failed()) {
        m_log->error("lease_manager: failed to create KV bucket '{}': {}",
                     m_bucket, create_status.error());
        co_return false;
    }

    try {
        auto response = nlohmann::json::parse(
            std::string_view(create_reply.payload.data(), create_reply.payload.size()));
        if (response.contains("error")) {
            m_log->error("lease_manager: failed to create KV bucket '{}': {}",
                         m_bucket,
                         response["error"].value("description", "unknown error"));
            co_return false;
        }
    } catch (const std::exception& e) {
        m_log->error("lease_manager: invalid bucket creation response: {}", e.what());
        co_return false;
    }

    m_log->info("lease_manager: created KV bucket '{}' (TTL={}s)",
                m_bucket, m_ttl_seconds);
    co_return true;
}

asio::awaitable<bool> lease_manager::persist_lease(
    uint64_t subscription_id, const std::string& expression,
    const std::string& client_id) {
    nlohmann::json record = {
        {"version", 1},
        {"subscription_id", subscription_id},
        {"client_id", client_id},
        {"expression", expression}
    };
    const std::string value = record.dump();
    const std::string key = make_lease_key(subscription_id, client_id);
    // Before the put goes out, so a reconcile/delete already awaiting KV for this key sees that
    // its reply has been overtaken (see m_leases). Tracked even if the put then fails: the next
    // reconcile pass resolves an untracked-in-KV lease the normal way.
    begin_write(key);
    ++m_leases[key].pending_puts;
    auto revision_result = co_await m_conn->kv_put(
        m_bucket, key, std::span<const char>(value.data(), value.size()),
        std::chrono::seconds(5));
    auto& [revision, status] = revision_result;
    // The entry may have been dropped, and even recreated, by a delete_lease() meanwhile.
    if (auto it = m_leases.find(key); it != m_leases.end() && it->second.pending_puts > 0) {
        --it->second.pending_puts;
    }
    if (status.failed()) {
        m_log->error("lease_manager: failed to persist lease '{}': {}",
                     key, status.error());
        co_return false;
    }
    if (revision == 0) {
        m_log->error("lease_manager: persisted lease '{}' without a revision", key);
        co_return false;
    }
    m_log->debug("lease_manager: persisted lease '{}' at revision {}", key, revision);
    // operator[]: a delete_lease() that completed during the put may have dropped the entry -
    // the put still landed after it, so the lease is live and tracked again.
    auto& lease = m_leases[key];
    lease.expiry = std::chrono::system_clock::now() + std::chrono::seconds(m_ttl_seconds);
    lease.in_kv = true;
    co_return true;
}

bool lease_manager::lease_held_or_pending(uint64_t subscription_id,
                                          const std::string& client_id) const {
    auto it = m_leases.find(make_lease_key(subscription_id, client_id));
    return it != m_leases.end() && (it->second.in_kv || it->second.pending_puts > 0);
}

asio::awaitable<lease_delete_result> lease_manager::delete_lease(
    uint64_t subscription_id, const std::string& client_id) {
    const std::string key = make_lease_key(subscription_id, client_id);
    const uint64_t seq = begin_write(key);
    const bool was_in_kv = std::exchange(m_leases[key].in_kv, false);
    auto revision_result2 = co_await m_conn->kv_delete(
        m_bucket, key, std::chrono::seconds(5));
    auto& [revision, status] = revision_result2;

    // A persist_lease() for this key issued while the delete was in flight went out after it, so
    // KV holds the lease again: report that instead of "deleted", and keep tracking it.
    auto superseded = [&] {
        auto it = m_leases.find(key);
        return it != m_leases.end() && it->second.write_seq != seq;
    };

    if (status.failed()) {
        if (status.code() == nats_asio::error_code::key_not_found) {
            // Already gone - a double-unsubscribe, a retried request after a network hiccup, or a
            // lease that already expired naturally via TTL. Treat as success: the caller's actual
            // intent ("I don't want this lease anymore") is already satisfied, exactly the same
            // "already gone counts as done" reasoning subscription_manager::remove_lease()'s own
            // not_found branch already applies one layer up - this makes unsubscribe safe to
            // retry/repeat, matching subscribe's own documented idempotency, instead of the caller
            // getting a hard error for an outcome it already wanted.
            if (superseded()) co_return lease_delete_result::superseded;
            m_log->debug("lease_manager: lease '{}' already gone - treating unsubscribe as "
                        "already-satisfied", key);
            m_leases.erase(key);
            co_return lease_delete_result::deleted;
        }
        m_log->error("lease_manager: failed to delete lease '{}': {}",
                     key, status.error());
        if (was_in_kv) m_leases[key].in_kv = true;
        co_return lease_delete_result::failed;
    }
    if (revision == 0) {
        m_log->error("lease_manager: deleted lease '{}' without a revision", key);
        if (was_in_kv) m_leases[key].in_kv = true;
        co_return lease_delete_result::failed;
    }
    if (superseded()) {
        m_log->info("lease_manager: lease '{}' was renewed while its delete was in flight - "
                    "keeping it", key);
        co_return lease_delete_result::superseded;
    }
    m_log->debug("lease_manager: deleted lease '{}' at revision {}", key, revision);
    m_leases.erase(key);
    co_return lease_delete_result::deleted;
}

bool lease_manager::usable_lease_key(const std::string& key) {
    uint64_t subscription_id = 0;
    std::string client_id;
    return parse_lease_key(key, subscription_id, client_id) &&
           nats_asio::validate_kv_key(key).empty();
}

std::optional<restore_request> lease_manager::parse_record(const std::string& key,
                                                           const nats_asio::kv_entry& entry) {
    auto record = nlohmann::json::parse(
        std::string_view(entry.value.data(), entry.value.size()));
    if (record.value("deleted", false)) return std::nullopt;
    uint64_t key_subscription_id = 0;
    std::string key_client_id;
    parse_lease_key(key, key_subscription_id, key_client_id);
    restore_request request{record.at("subscription_id").get<uint64_t>(),
                            record.at("expression").get<std::string>(),
                            record.at("client_id").get<std::string>()};
    if (record.at("version").get<int>() != 1 ||
        request.subscription_id != key_subscription_id || request.client_id != key_client_id) {
        throw std::runtime_error("record does not match its key");
    }
    return request;
}

void lease_manager::reject(const std::string& key, uint64_t revision, std::string_view why) {
    m_rejected[key] = revision;
    m_log->warn("lease_manager: ignoring invalid lease '{}': {}", key, why);
}

std::size_t lease_manager::apply_restores(std::span<const restore_request> requests,
                                          std::span<const pending_restore> pending) {
    std::size_t restored = 0;
    const auto outcomes = m_sub_mgr.restore_batch(requests);
    for (std::size_t i = 0; i < outcomes.size(); ++i) {
        const auto& p = pending[i];
        if (!outcomes[i].restored) {
            reject(p.key, p.revision, outcomes[i].error);
            continue;
        }
        const auto created = p.created == std::chrono::system_clock::time_point{}
            ? std::chrono::system_clock::now() : p.created;
        auto& lease = m_leases[p.key];
        lease.expiry = created + std::chrono::seconds(m_ttl_seconds);
        lease.in_kv = true;
        ++restored;
    }
    return restored;
}

asio::awaitable<bool> lease_manager::restore_leases() {
    auto keys_result = co_await list_lease_keys();
    auto& [keys, keys_status] = keys_result;
    if (keys_status.failed()) {
        m_log->error("lease_manager: failed to list leases: {}", keys_status.error());
        co_return false;
    }

    std::vector<std::string> to_read;
    to_read.reserve(keys.size());
    for (auto& key : keys) {
        if (!usable_lease_key(key)) {
            m_log->warn("lease_manager: ignoring invalid lease key '{}'", key);
            continue;
        }
        to_read.push_back(std::move(key));
    }

    // Parse and validate every record as its reply arrives, but apply them afterwards in
    // chunks (subscription_manager::restore_batch()) rather than one restore() per reply - see
    // kWriteChunk's own comment.
    std::vector<restore_request> requests;
    std::vector<pending_restore> pending;
    auto delay = m_restore_retry_delay;
    for (int attempt = 1; !to_read.empty(); ++attempt) {
        std::vector<std::string> failed;
        std::string error;
        co_await get_leases(to_read, [&](std::size_t i, nats_asio::kv_entry& entry,
                                         const nats_asio::status& status) {
            const std::string& key = to_read[i];
            if (status.failed()) {
                // Not found: expired since the listing, or a delete marker. Anything else (a
                // timeout, a dropped connection) says nothing about the lease - read it again.
                if (status.code() != nats_asio::error_code::key_not_found) {
                    failed.push_back(key);
                    error = status.error();
                }
                return;
            }
            if (entry.op != nats_asio::kv_entry::operation::put) return;
            try {
                auto request = parse_record(key, entry);
                if (!request) return;
                requests.push_back(std::move(*request));
                pending.push_back({key, entry.revision, entry.created});
            } catch (const std::exception& e) {
                reject(key, entry.revision, e.what());
            }
        });
        if (failed.empty()) break;
        if (attempt == kRestoreAttempts) {
            // Starting without them would silently drop these subscriptions' matches.
            m_log->error("lease_manager: failed to read {} lease(s) after {} attempts: {}",
                         failed.size(), attempt, error);
            co_return false;
        }
        m_log->warn("lease_manager: failed to read {} lease(s), retrying: {}",
                    failed.size(), error);
        to_read = std::move(failed);
        asio::steady_timer timer(co_await asio::this_coro::executor, delay);
        co_await timer.async_wait(asio::use_awaitable);
        delay *= 2;
    }

    std::size_t restored = 0;
    for (std::size_t begin = 0; begin < requests.size(); begin += kWriteChunk) {
        if (begin > 0) co_await yield_to_io();
        const std::size_t n = std::min(kWriteChunk, requests.size() - begin);
        restored += apply_restores(std::span<const restore_request>(requests).subspan(begin, n),
                                   std::span<const pending_restore>(pending).subspan(begin, n));
    }

    m_log->info("lease_manager: restored {} active lease(s)", restored);
    co_return true;
}

asio::awaitable<void> lease_manager::reconcile_once() {
    m_written_this_pass.clear();
    m_reconciling = true;
    m_pass_incomplete = false;

    // One kv_get per lease rather than only a listing of the bucket: a lease deleted by an
    // unsubscribe this instance missed (control requests are core NATS, broadcast to the fleet)
    // still has its subject in the stream as a delete marker until max_age removes it, so a key
    // listing would keep reporting it as live for up to a whole TTL. kv_get sees the marker.
    std::vector<std::string> keys;
    std::vector<uint64_t> seqs;
    keys.reserve(m_leases.size());
    seqs.reserve(m_leases.size());
    for (const auto& [key, lease] : m_leases) {
        keys.push_back(key);
        seqs.push_back(lease.write_seq);
    }
    const std::size_t tracked = keys.size();

    // The listing adds the keys this instance doesn't track: leases whose subscribe request it
    // missed (disconnected, or still starting up) and delete markers.
    auto listed_result = co_await list_lease_keys();
    auto& [listed, listed_status] = listed_result;
    if (listed_status.failed()) {
        m_pass_incomplete = true;
        m_log->warn("lease_manager: failed to list leases, checking only known ones: {}",
                    listed_status.error());
    } else {
        std::unordered_set<std::string_view> known(keys.begin(), keys.end());
        std::unordered_map<std::string, uint64_t> still_rejected;
        std::vector<std::string> unknown;
        for (auto& key : listed) {
            if (auto it = m_rejected.find(key); it != m_rejected.end()) still_rejected.insert(*it);
            if (!known.contains(key) && usable_lease_key(key)) unknown.push_back(std::move(key));
        }
        m_rejected = std::move(still_rejected);
        for (auto& key : unknown) {
            keys.push_back(std::move(key));
            seqs.push_back(0);
        }
    }

    // Whether this instance wrote or deleted lease i after the pass started. Checked after every
    // await: a reply requested before that no longer describes the lease, so leave it to the next
    // pass rather than act on a stale answer (unsubscribe handles the in-memory side itself).
    auto overtaken = [&](std::size_t i) {
        if (m_written_this_pass.contains(keys[i])) return true;
        auto it = m_leases.find(keys[i]);
        return i < tracked ? it == m_leases.end() || it->second.write_seq != seqs[i]
                           : it != m_leases.end();
    };

    std::vector<std::size_t> expired;  // indexes into keys/seqs: answered "not found"
    std::vector<std::size_t> missing;  // likewise: live in KV but not held by this instance
    std::vector<restore_request> requests;  // for missing[i]
    std::vector<pending_restore> pending;
    co_await get_leases(keys, [&](std::size_t i, nats_asio::kv_entry& entry,
                                  const nats_asio::status& status) {
        const std::string& key = keys[i];
        if (overtaken(i)) return;

        if (!status.failed()) {
            uint64_t subscription_id = 0;
            std::string client_id;
            parse_lease_key(key, subscription_id, client_id);
            if (i < tracked) {
                const auto created = entry.created == std::chrono::system_clock::time_point{}
                    ? std::chrono::system_clock::now() : entry.created;
                auto& lease = m_leases.find(key)->second;
                lease.expiry = created + std::chrono::seconds(m_ttl_seconds);
                lease.in_kv = true;
                // Tracked but not held: this instance's own write failed, so it dropped the
                // subscription, but another instance's write of the same lease succeeded.
                if (m_sub_mgr.holds_lease(subscription_id, client_id)) return;
            }
            auto rejected = m_rejected.find(key);
            if (rejected != m_rejected.end() && rejected->second == entry.revision) return;
            try {
                auto request = parse_record(key, entry);
                if (!request) return;
                requests.push_back(std::move(*request));
                pending.push_back({key, entry.revision, entry.created});
                missing.push_back(i);
            } catch (const std::exception& e) {
                reject(key, entry.revision, e.what());
            }
            return;
        }
        if (status.code() != nats_asio::error_code::key_not_found) {
            m_pass_incomplete = true;
            m_log->warn("lease_manager: failed to reconcile lease '{}': {}",
                        key, status.error());
            return;
        }

        if (i < tracked) expired.push_back(i);
    });

    // Drop the expired leases in chunks (subscription_manager::remove_lease_batch() - see
    // kWriteChunk's own comment), yielding between them. Each is re-checked first: a lease can be
    // renewed (or unsubscribed) after its "not found" reply was handled above, while later
    // replies or an earlier chunk were awaited.
    for (std::size_t begin = 0; begin < expired.size(); begin += kWriteChunk) {
        if (begin > 0) co_await yield_to_io();
        const std::size_t end = std::min(begin + kWriteChunk, expired.size());
        std::vector<lease_ref> chunk;
        chunk.reserve(end - begin);
        for (std::size_t j = begin; j < end; ++j) {
            const std::size_t i = expired[j];
            if (overtaken(i)) continue;
            uint64_t subscription_id = 0;
            std::string client_id;
            if (parse_lease_key(keys[i], subscription_id, client_id)) {
                m_log->info("lease_manager: lease expired/deleted for subscription {}, "
                            "client '{}'", subscription_id, client_id);
                chunk.push_back({subscription_id, std::move(client_id)});
            }
            m_leases.erase(keys[i]);
        }
        if (!chunk.empty()) m_sub_mgr.remove_lease_batch(chunk);
    }

    // Load the missing ones the same way, with the same re-check.
    std::size_t loaded = 0;
    for (std::size_t begin = 0; begin < missing.size(); begin += kWriteChunk) {
        if (begin > 0) co_await yield_to_io();
        const std::size_t end = std::min(begin + kWriteChunk, missing.size());
        std::vector<restore_request> chunk;
        std::vector<pending_restore> chunk_pending;
        for (std::size_t j = begin; j < end; ++j) {
            if (overtaken(missing[j])) continue;
            chunk.push_back(std::move(requests[j]));
            chunk_pending.push_back(std::move(pending[j]));
        }
        if (!chunk.empty()) loaded += apply_restores(chunk, chunk_pending);
    }
    if (loaded > 0) {
        m_log->info("lease_manager: loaded {} lease(s) whose subscribe request this instance "
                    "had missed", loaded);
    }

    m_reconciling = false;
    m_written_this_pass.clear();
}

asio::awaitable<void> lease_manager::yield_to_io() {
    co_await asio::post(co_await asio::this_coro::executor, asio::use_awaitable);
}

asio::awaitable<void> lease_manager::cleanup_loop() {
    const std::chrono::milliseconds interval = std::chrono::seconds(m_check_interval_seconds);
    auto retry_delay = m_reconcile_retry_delay;
    auto wait = interval;
    while (!m_stopping.load(std::memory_order_acquire)) {
        if (!m_reconcile_requested) {
            m_cleanup_timer->expires_after(wait);
            std::error_code ec;
            co_await m_cleanup_timer->async_wait(
                asio::redirect_error(asio::use_awaitable, ec));
            if (m_stopping.load(std::memory_order_acquire)) co_return;
            if (ec && ec != asio::error::operation_aborted) {
                m_log->warn("lease_manager: cleanup timer failed: {}", ec.message());
                continue;
            }
        }
        m_reconcile_requested = false;

        // Nothing can be read while disconnected; reconnecting requests a pass.
        if (!m_conn->is_connected()) {
            wait = interval;
            continue;
        }
        co_await reconcile_once();
        if (m_pass_incomplete) {
            wait = std::min(retry_delay, interval);
            retry_delay = std::min(retry_delay * 2, interval);
        } else {
            wait = interval;
            retry_delay = m_reconcile_retry_delay;
        }
    }
}

void lease_manager::reconcile_soon() {
    m_reconcile_requested = true;
    if (m_cleanup_timer) m_cleanup_timer->cancel(); // wakes cleanup_loop()
}

void lease_manager::stop() {
    if (m_stopping.exchange(true, std::memory_order_acq_rel)) return;
    if (m_cleanup_timer) m_cleanup_timer->cancel();
}

asio::awaitable<bool> lease_manager::start() {
    if (!co_await ensure_bucket()) co_return false;
    if (!co_await restore_leases()) co_return false;

    m_stopping.store(false, std::memory_order_release);
    m_cleanup_timer = std::make_unique<asio::steady_timer>(m_ioc);
    asio::co_spawn(m_ioc, cleanup_loop(), asio::detached);
    m_log->info("lease_manager: reconciling KV bucket '{}' every {}s",
                m_bucket, m_check_interval_seconds);
    co_return true;
}

} // namespace sidecar

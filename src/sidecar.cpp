#include "sidecar.hpp"
#include "jetstream_replicas.hpp"
#include "match_timing.hpp"
#include <nlohmann/json.hpp>
#include <asio/detached.hpp>
#include <asio/redirect_error.hpp>
#include <asio/use_awaitable.hpp>
#include <algorithm>
#include <charconv>
#include <fmt/format.h>
#include <string_view>
#include <utility>

namespace sidecar {

namespace {

// {"error": prefix + what}. The message can quote the client's own bytes, and dump() throws on
// invalid UTF-8 by default - from inside a catch block, so the client got no reply at all.
std::string error_reply(std::string_view prefix, std::string_view what) {
    return nlohmann::json({{"error", std::string(prefix) + std::string(what)}})
        .dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
}

bool too_large(const nats_asio::status& s) {
    return s.failed() && (s.code() == nats_asio::error_code::message_too_large ||
                          s.code() == nats_asio::error_code::payload_too_large);
}

} // namespace

sidecar_engine::sidecar_engine(asio::io_context& ioc, const config& cfg,
                               std::shared_ptr<spdlog::logger> log,
                               std::shared_ptr<const nats_link_status> nats_link)
    : m_ioc(ioc), m_cfg(cfg), m_log(std::move(log)), m_nats_link(std::move(nats_link)),
      m_sub_mgr(cfg.attributes, cfg.output_prefix, m_log, cfg.engine, cfg.output_updates_prefix),
      m_schema(cfg.attributes)
{
    // Calibrates on first use, with a 20 ms busy-wait. Left to the first stats report, that ran on
    // the I/O thread with traffic flowing: nothing was published meanwhile, and matches past the
    // publish limits were dropped.
    (void)cycles_per_microsecond();
}

asio::awaitable<void> sidecar_engine::start(nats_asio::iconnection_sptr conn) {
    m_conn = std::move(conn);
    m_shutting_down.store(false, std::memory_order_relaxed);

    // Provision/validate the lease bucket, start reconciliation, and restore
    // persisted subscriptions before accepting any input data.
    m_lease_mgr = std::make_unique<lease_manager>(
        m_ioc, m_conn, m_sub_mgr, m_cfg.lease_bucket,
        m_cfg.lease_ttl_seconds, m_cfg.lease_check_interval_seconds, m_log,
        m_cfg.jetstream_replicas);

    if (!co_await m_lease_mgr->start()) {
        m_log->error("Lease manager failed to start; refusing unsafe startup");
        m_ioc.stop();
        co_return;
    }

    // Provision/validate the subscription-id registry bucket - shared by
    // every instance in a fleet, replacing client-supplied subscribe-request
    // ids (see subscription_registry.hpp).
    m_registry = std::make_unique<subscription_registry>(
        m_conn, m_cfg.registry_bucket, m_log, m_cfg.jetstream_replicas);
    if (!co_await m_registry->ensure_bucket()) {
        m_log->error("Subscription registry failed to start; refusing unsafe startup");
        m_ioc.stop();
        co_return;
    }

    auto conns = m_cfg.effective_connections();

    // Provision every JetStream stream before subscribing to anything -
    // fail startup outright on a real config mismatch rather than partially
    // starting. Each js message now carries its own js_sub (see
    // worker_pool::queued_message), so - unlike before this connection list
    // existed - worker_pool no longer needs any subscription handle at
    // construction time; only ordering constraint left is that every stream
    // is provisioned before we start accepting control-plane traffic below.
    for (const auto& c : conns) {
        if (!c.jetstream()) continue;
        if (!co_await ensure_input_stream(c)) {
            m_log->error("Failed to provision input stream '{}' (connection '{}'); "
                        "refusing unsafe startup", c.stream, c.name);
            m_ioc.stop();
            co_return;
        }
    }

    // Durable JetStream output (opt-in - see config::output_stream_enabled's own comment). Any
    // deployment that doesn't set this issues zero new NATS traffic here.
    if (m_cfg.output_stream_enabled) {
        if (!co_await ensure_output_stream()) {
            m_log->error("Failed to provision output stream '{}'; refusing unsafe startup",
                        m_cfg.output_stream_name);
            m_ioc.stop();
            co_return;
        }
    }

    m_worker_pool = std::make_unique<worker_pool>(
        m_ioc, m_cfg, m_schema, m_sub_mgr, m_conn, m_log);
    m_worker_pool->start();

    for (const auto& c : conns) {
        if (c.jetstream()) {
            auto js_sub = co_await subscribe_to_inputs_jetstream(c);
            if (!js_sub) co_return;  // already logged + m_ioc.stop() inside
            m_input_js_subs.push_back(std::move(js_sub));
        } else {
            if (!co_await subscribe_to_inputs(c)) co_return;
        }
    }

    // Subscribe to subscription control subject (request/reply)
    auto sub_ctrl_result = co_await m_conn->subscribe(
        m_cfg.subscribe_subject,
        [this](auto subject, auto reply_to, auto payload) -> asio::awaitable<void> {
            std::string subject_copy(subject);
            std::optional<std::string> reply_copy;
            if (reply_to) reply_copy = std::string(*reply_to);
            std::vector<char> payload_copy(payload.begin(), payload.end());
            asio::co_spawn(
                m_ioc,
                on_subscribe_request(std::move(subject_copy), std::move(reply_copy),
                                     std::move(payload_copy)),
                asio::detached);
            co_return;
        }
    );
    auto& [sub_ctrl, sub_ctrl_status] = sub_ctrl_result;

    if (sub_ctrl_status.failed()) {
        m_log->error("Failed to subscribe to control subject '{}': {}",
                    m_cfg.subscribe_subject, sub_ctrl_status.error());
        m_ioc.stop();
        co_return;
    }
    m_subscribe_sub = std::move(sub_ctrl);
    m_log->info("Listening for subscription requests on '{}'", m_cfg.subscribe_subject);

    // Subscribe to unsubscribe control subject
    auto unsub_ctrl_result = co_await m_conn->subscribe(
        m_cfg.unsubscribe_subject,
        [this](auto subject, auto reply_to, auto payload) -> asio::awaitable<void> {
            std::string subject_copy(subject);
            std::optional<std::string> reply_copy;
            if (reply_to) reply_copy = std::string(*reply_to);
            std::vector<char> payload_copy(payload.begin(), payload.end());
            asio::co_spawn(
                m_ioc,
                on_unsubscribe_request(std::move(subject_copy), std::move(reply_copy),
                                       std::move(payload_copy)),
                asio::detached);
            co_return;
        }
    );
    auto& [unsub_ctrl, unsub_ctrl_status] = unsub_ctrl_result;

    if (unsub_ctrl_status.failed()) {
        m_log->error("Failed to subscribe to unsubscribe subject '{}': {}",
                    m_cfg.unsubscribe_subject, unsub_ctrl_status.error());
        m_ioc.stop();
        co_return;
    }
    m_unsubscribe_sub = std::move(unsub_ctrl);
    m_log->info("Listening for unsubscribe requests on '{}'", m_cfg.unsubscribe_subject);

    // Requests broadcast between reading the leases above and these two subscriptions were missed.
    m_lease_mgr->reconcile_soon();

    // Subscribe to on-demand stats-request subject (request/reply)
    auto stats_ctrl_result = co_await m_conn->subscribe(
        m_cfg.stats_request_subject,
        [this](auto subject, auto reply_to, auto payload) -> asio::awaitable<void> {
            std::string subject_copy(subject);
            std::optional<std::string> reply_copy;
            if (reply_to) reply_copy = std::string(*reply_to);
            std::vector<char> payload_copy(payload.begin(), payload.end());
            asio::co_spawn(
                m_ioc,
                on_stats_request(std::move(subject_copy), std::move(reply_copy),
                                 std::move(payload_copy)),
                asio::detached);
            co_return;
        }
    );
    auto& [stats_ctrl, stats_ctrl_status] = stats_ctrl_result;

    if (stats_ctrl_status.failed()) {
        m_log->error("Failed to subscribe to stats-request subject '{}': {}",
                    m_cfg.stats_request_subject, stats_ctrl_status.error());
        m_ioc.stop();
        co_return;
    }
    m_stats_request_sub = std::move(stats_ctrl);
    m_log->info("Listening for stats requests on '{}'", m_cfg.stats_request_subject);

    // Subscribe to on-demand subscription-listing subject (request/reply)
    auto list_subs_ctrl_result = co_await m_conn->subscribe(
        m_cfg.list_subscriptions_subject,
        [this](auto subject, auto reply_to, auto payload) -> asio::awaitable<void> {
            std::string subject_copy(subject);
            std::optional<std::string> reply_copy;
            if (reply_to) reply_copy = std::string(*reply_to);
            std::vector<char> payload_copy(payload.begin(), payload.end());
            asio::co_spawn(
                m_ioc,
                on_list_subscriptions_request(std::move(subject_copy), std::move(reply_copy),
                                              std::move(payload_copy)),
                asio::detached);
            co_return;
        }
    );
    auto& [list_subs_ctrl, list_subs_ctrl_status] = list_subs_ctrl_result;

    if (list_subs_ctrl_status.failed()) {
        m_log->error("Failed to subscribe to list-subscriptions subject '{}': {}",
                    m_cfg.list_subscriptions_subject, list_subs_ctrl_status.error());
        m_ioc.stop();
        co_return;
    }
    m_list_subscriptions_sub = std::move(list_subs_ctrl);
    m_log->info("Listening for subscription-listing requests on '{}'",
               m_cfg.list_subscriptions_subject);

    // Start stats reporting
    m_stats_timer = std::make_unique<asio::steady_timer>(m_ioc);
    asio::co_spawn(m_ioc, stats_loop(), asio::detached);

    m_log->info("Sidecar engine started (format={}, {} attributes, output={}.<ID>)",
               static_cast<int>(m_cfg.format), m_cfg.attributes.size(), m_cfg.output_prefix);
}

void sidecar_engine::on_connected() {
    if (m_lease_mgr) m_lease_mgr->reconcile_soon();
}

void sidecar_engine::stop_intake() {
    if (m_worker_pool) m_worker_pool->prepare_drain();
    m_shutting_down.store(true, std::memory_order_relaxed);
    for (auto& sub : m_data_subs) { if (sub) sub->cancel(); }
    for (auto& js_sub : m_input_js_subs) { if (js_sub) js_sub->stop(); }
    if (m_subscribe_sub) m_subscribe_sub->cancel();
    if (m_unsubscribe_sub) m_unsubscribe_sub->cancel();
    // The stats and list-subscriptions request handlers too: the io_context is restarted after
    // this to drain publications, and a request answered then would report a stopped worker pool.
    if (m_stats_request_sub) m_stats_request_sub->cancel();
    if (m_list_subscriptions_sub) m_list_subscriptions_sub->cancel();
    if (m_lease_mgr) m_lease_mgr->stop();
    if (m_stats_timer) m_stats_timer->cancel();
}

void sidecar_engine::stop_workers() {
    stop_intake();
    if (m_worker_pool) m_worker_pool->stop();
}

asio::awaitable<bool> sidecar_engine::drain_workers(std::chrono::milliseconds timeout) {
    if (!m_worker_pool) co_return true;
    const auto dropped_before = m_worker_pool->get_stats().publish_tasks_dropped;
    const bool drained = co_await m_worker_pool->drain(timeout);
    const auto dropped = m_worker_pool->get_stats().publish_tasks_dropped - dropped_before;
    if (dropped != 0) {
        m_log->warn("Dropped the matches of {} queued message(s) while shutting down", dropped);
    }
    co_return drained;
}

asio::awaitable<bool> sidecar_engine::wait_for_publications(
    std::chrono::milliseconds timeout) {
    if (!m_worker_pool) co_return true;
    co_return co_await m_worker_pool->wait_for_publications(timeout);
}

asio::awaitable<bool> sidecar_engine::subscribe_to_inputs(input_connection conn) {
    // Subscribe to every subject of this one core-mode connection - all
    // share this engine's one on_data_message() callback and one
    // subscription_manager, so messages from any connection (js or core)
    // are matched against the same tree.
    nats_asio::subscribe_options data_opts;
    if (!conn.queue_group.empty()) {
        data_opts.queue_group = conn.queue_group;
    }

    for (const auto& subject : conn.subjects) {
        auto data_sub_result = co_await m_conn->subscribe(
            subject,
            [this, columnar = conn.columnar](auto sub, auto reply_to, auto payload) {
                return on_data_message(sub, reply_to, payload, columnar);
            },
            data_opts
        );
        auto& [data_sub, data_status] = data_sub_result;

        if (data_status.failed()) {
            m_log->error("Failed to subscribe to input subject '{}' (connection '{}'): {}",
                        subject, conn.name, data_status.error());
            m_ioc.stop();
            co_return false;
        }
        m_data_subs.push_back(std::move(data_sub));
        m_log->info("Subscribed to input subject '{}' (connection '{}')", subject, conn.name);
    }
    co_return true;
}

asio::awaitable<void> sidecar_engine::on_data_message(
    std::string_view /*subject*/,
    std::optional<std::string_view> /*reply_to*/,
    std::span<const char> payload,
    bool columnar)
{
    m_messages_received++;

    // Skip empty payloads
    if (payload.empty()) co_return;

    if (!m_worker_pool) {
        m_log->warn("Received data before worker pool initialization; dropping payload");
        co_return;
    }

    // Copy payload and enqueue for worker processing
    std::vector<char> payload_copy(payload.begin(), payload.end());
    if (!m_worker_pool->enqueue(std::move(payload_copy), columnar)) {
        m_log->debug("Input queue full or stopping; dropped payload");
    }
}

asio::awaitable<bool> sidecar_engine::ensure_input_stream(input_connection conn) {
    constexpr auto timeout = std::chrono::seconds(5);

    const std::string info_subject = "$JS.API.STREAM.INFO." + conn.stream;
    const std::string empty_payload = "{}";
    auto info_reply_result = co_await m_conn->request(
        info_subject,
        std::span<const char>(empty_payload.data(), empty_payload.size()),
        timeout);
    auto& [info_reply, info_status] = info_reply_result;

    if (info_status.failed()) {
        m_log->error("Failed to inspect input stream '{}' (connection '{}'): {}",
                     conn.stream, conn.name, info_status.error());
        co_return false;
    }

    nlohmann::json info;
    bool missing = false;
    try {
        info = nlohmann::json::parse(
            std::string_view(info_reply.payload.data(), info_reply.payload.size()));
        missing = info.contains("error") && info["error"].value("code", 0) == 404;
    } catch (const std::exception& e) {
        m_log->error("Invalid input stream info response: {}", e.what());
        co_return false;
    }

    if (!missing) co_return validate_existing_input_stream(conn, info);
    co_return co_await create_input_stream(conn, timeout);
}

bool sidecar_engine::validate_existing_input_stream(
    const input_connection& conn, const nlohmann::json& info) const {
    if (info.contains("error") || !info.contains("config")) {
        auto description = info.contains("error")
            ? info["error"].value("description", "stream info failed")
            : std::string("missing stream config");
        m_log->error("Failed to inspect input stream '{}' (connection '{}'): {}",
                     conn.stream, conn.name, description);
        return false;
    }

    const auto& stream_cfg = info["config"];
    const auto retention = stream_cfg.value("retention", std::string{});
    const auto subjects = stream_cfg.value("subjects", std::vector<std::string>{});
    warn_on_replica_mismatch(*m_log, conn.stream, stream_cfg, m_cfg.jetstream_replicas);

    // "workqueue" retention is what makes ack-based cleanup work at all
    // (a message is removed once its one logical consumer acks it) and is
    // also what enforces exactly one consumer group on this stream - the
    // same one-durable-consumer-shared-by-N-instances design this whole
    // redesign depends on. Any other retention policy is a real mismatch,
    // not a cosmetic difference.
    if (retention != "workqueue") {
        m_log->error(
            "Input stream '{}' (connection '{}') has retention='{}', expected 'workqueue' - "
            "refusing to use a stream not configured for ack-based cleanup",
            conn.stream, conn.name, retention);
        return false;
    }

    for (const auto& subject : conn.subjects) {
        if (std::find(subjects.begin(), subjects.end(), subject) == subjects.end()) {
            m_log->error(
                "Input stream '{}' (connection '{}') does not capture configured input "
                "subject '{}' (stream subjects: {})",
                conn.stream, conn.name, subject, subjects.empty() ? "<none>" : subjects.front());
            return false;
        }
    }

    m_log->info("Validated JetStream input stream '{}' (connection '{}', {} subject(s), "
               "retention=workqueue)", conn.stream, conn.name, conn.subjects.size());
    return true;
}

asio::awaitable<bool> sidecar_engine::create_input_stream(
    const input_connection& conn, std::chrono::milliseconds timeout) {
    nlohmann::json stream_config = {
        {"name", conn.stream},
        {"subjects", conn.subjects},
        {"retention", "workqueue"},
        {"storage", conn.stream_storage},
        {"max_msgs", -1},
        {"max_bytes", -1},
        {"max_age", 0},
        {"max_msg_size", -1},
        {"discard", "old"},
        {"num_replicas", m_cfg.jetstream_replicas}
    };
    std::string payload_str = stream_config.dump();
    auto create_reply_result = co_await m_conn->request(
        "$JS.API.STREAM.CREATE." + conn.stream,
        std::span<const char>(payload_str.data(), payload_str.size()), timeout);
    auto& [create_reply, create_status] = create_reply_result;
    if (create_status.failed()) {
        m_log->error("Failed to create input stream '{}' (connection '{}'): {}",
                     conn.stream, conn.name, create_status.error());
        co_return false;
    }

    try {
        auto response = nlohmann::json::parse(
            std::string_view(create_reply.payload.data(), create_reply.payload.size()));
        if (response.contains("error")) {
            m_log->error("Failed to create input stream '{}' (connection '{}'): {}",
                        conn.stream, conn.name,
                        response["error"].value("description", "unknown error"));
            co_return false;
        }
    } catch (const std::exception& e) {
        m_log->error("Invalid input stream creation response: {}", e.what());
        co_return false;
    }

    m_log->info("Created JetStream input stream '{}' (connection '{}', {} subject(s), "
               "retention=workqueue)", conn.stream, conn.name, conn.subjects.size());
    co_return true;
}

asio::awaitable<bool> sidecar_engine::ensure_output_stream() {
    constexpr auto timeout = std::chrono::seconds(5);

    const std::string info_subject = "$JS.API.STREAM.INFO." + m_cfg.output_stream_name;
    const std::string empty_payload = "{}";
    auto info_reply_result2 = co_await m_conn->request(
        info_subject,
        std::span<const char>(empty_payload.data(), empty_payload.size()),
        timeout);
    auto& [info_reply, info_status] = info_reply_result2;

    if (info_status.failed()) {
        m_log->error("Failed to inspect output stream '{}': {}",
                     m_cfg.output_stream_name, info_status.error());
        co_return false;
    }

    nlohmann::json info;
    bool missing = false;
    try {
        info = nlohmann::json::parse(
            std::string_view(info_reply.payload.data(), info_reply.payload.size()));
        missing = info.contains("error") && info["error"].value("code", 0) == 404;
    } catch (const std::exception& e) {
        m_log->error("Invalid output stream info response: {}", e.what());
        co_return false;
    }

    if (!missing) co_return validate_existing_output_stream(info);
    co_return co_await create_output_stream(timeout);
}

bool sidecar_engine::validate_existing_output_stream(const nlohmann::json& info) const {
    if (info.contains("error") || !info.contains("config")) {
        auto description = info.contains("error")
            ? info["error"].value("description", "stream info failed")
            : std::string("missing stream config");
        m_log->error("Failed to inspect output stream '{}': {}",
                     m_cfg.output_stream_name, description);
        return false;
    }

    const auto& stream_cfg = info["config"];
    const auto retention = stream_cfg.value("retention", std::string{});
    const auto subjects = stream_cfg.value("subjects", std::vector<std::string>{});
    warn_on_replica_mismatch(*m_log, m_cfg.output_stream_name, stream_cfg,
                             m_cfg.jetstream_replicas);
    const std::string expected_subject = m_cfg.output_updates_prefix + ".>";

    // "limits" retention, NOT "workqueue" - deliberately different from the input stream. The
    // output stream has an unbounded number of independent per-client durable consumers, each
    // replaying the same messages on its own schedule; "workqueue" retention deletes a message
    // once ANY one consumer acks it, which would silently break catch-up for every other client
    // still behind. "limits" (age/byte-bound, ack-independent) is the only correct choice here -
    // see config::output_stream_max_age_seconds/output_stream_max_bytes's own comments.
    if (retention != "limits") {
        m_log->error(
            "Output stream '{}' has retention='{}', expected 'limits' - refusing to use a "
            "stream that would delete messages on ack (breaking catch-up for other consumers)",
            m_cfg.output_stream_name, retention);
        return false;
    }

    if (std::find(subjects.begin(), subjects.end(), expected_subject) == subjects.end()) {
        m_log->error(
            "Output stream '{}' does not capture expected subject '{}' (stream subjects: {})",
            m_cfg.output_stream_name, expected_subject,
            subjects.empty() ? "<none>" : subjects.front());
        return false;
    }

    m_log->info("Validated JetStream output stream '{}' (subject '{}', retention=limits)",
               m_cfg.output_stream_name, expected_subject);
    return true;
}

asio::awaitable<bool> sidecar_engine::create_output_stream(std::chrono::milliseconds timeout) {
    nlohmann::json stream_config = {
        {"name", m_cfg.output_stream_name},
        {"subjects", std::vector<std::string>{m_cfg.output_updates_prefix + ".>"}},
        {"retention", "limits"},
        {"storage", m_cfg.output_stream_storage},
        {"max_msgs", -1},
        {"max_bytes", static_cast<int64_t>(m_cfg.output_stream_max_bytes)},
        {"max_age", static_cast<int64_t>(m_cfg.output_stream_max_age_seconds) * 1'000'000'000LL},
        {"max_msg_size", -1},
        {"discard", "old"},
        {"num_replicas", m_cfg.jetstream_replicas}
    };
    std::string payload_str = stream_config.dump();
    auto create_reply_result2 = co_await m_conn->request(
        "$JS.API.STREAM.CREATE." + m_cfg.output_stream_name,
        std::span<const char>(payload_str.data(), payload_str.size()), timeout);
    auto& [create_reply, create_status] = create_reply_result2;
    if (create_status.failed()) {
        m_log->error("Failed to create output stream '{}': {}",
                     m_cfg.output_stream_name, create_status.error());
        co_return false;
    }

    try {
        auto response = nlohmann::json::parse(
            std::string_view(create_reply.payload.data(), create_reply.payload.size()));
        if (response.contains("error")) {
            m_log->error("Failed to create output stream '{}': {}",
                        m_cfg.output_stream_name,
                        response["error"].value("description", "unknown error"));
            co_return false;
        }
    } catch (const std::exception& e) {
        m_log->error("Invalid output stream creation response: {}", e.what());
        co_return false;
    }

    m_log->info("Created JetStream output stream '{}' (subject '{}.>' , retention=limits, "
               "max_age={}s, max_bytes={})",
               m_cfg.output_stream_name, m_cfg.output_updates_prefix,
               m_cfg.output_stream_max_age_seconds, m_cfg.output_stream_max_bytes);
    co_return true;
}

asio::awaitable<nats_asio::ijs_subscription_sptr> sidecar_engine::subscribe_to_inputs_jetstream(
    input_connection conn) {
    nats_asio::js_consumer_config js_cfg;
    js_cfg.stream = conn.stream;
    js_cfg.durable_name = conn.consumer_durable_name;
    // deliver_subject is required (validated in finalize_and_validate_config)
    // and must never be left unset - see config.hpp's comment on why an
    // auto-generated inbox would silently break multi-instance sharing.
    js_cfg.deliver_subject = conn.consumer_deliver_subject;
    if (!conn.consumer_deliver_group.empty()) {
        js_cfg.deliver_group = conn.consumer_deliver_group;
    }
    js_cfg.ack = nats_asio::js_ack_policy::explicit_;
    js_cfg.ack_wait = std::chrono::seconds(conn.consumer_ack_wait_seconds);
    js_cfg.max_ack_pending = conn.consumer_max_ack_pending;

    // js_sub is captured by value once available below (see the second
    // co_await this triggers via nats_asio's own retry/reconnect internals)
    // so every callback for this connection resolves ack/nak/term against
    // this connection's own subscription, never a shared/ambiguous one.
    auto self_sub = std::make_shared<nats_asio::ijs_subscription_sptr>();
    auto js_sub_result = co_await m_conn->js_subscribe(
        js_cfg,
        [this, self_sub, columnar = conn.columnar](
            nats_asio::ijs_subscription& /*sub*/, const nats_asio::js_message& msg) {
            return on_js_data_message(*self_sub, msg, columnar);
        });
    auto& [js_sub, js_status] = js_sub_result;

    if (js_status.failed()) {
        m_log->error(
            "Failed to subscribe to JetStream input (connection='{}', stream='{}', "
            "durable='{}', deliver_subject='{}'): {}",
            conn.name, conn.stream, conn.consumer_durable_name,
            conn.consumer_deliver_subject, js_status.error());
        m_ioc.stop();
        co_return nullptr;
    }
    *self_sub = js_sub;
    m_log->info(
        "Subscribed to JetStream input stream '{}' (connection='{}', durable='{}', "
        "deliver_subject='{}', deliver_group='{}', max_ack_pending={}, ack_wait={}s)",
        conn.stream, conn.name, conn.consumer_durable_name, conn.consumer_deliver_subject,
        conn.consumer_deliver_group.empty() ? "<none>" : conn.consumer_deliver_group,
        conn.consumer_max_ack_pending, conn.consumer_ack_wait_seconds);
    co_return js_sub;
}

asio::awaitable<void> sidecar_engine::on_js_data_message(
    nats_asio::ijs_subscription_sptr js_sub, const nats_asio::js_message& msg, bool columnar)
{
    m_messages_received++;

    if (msg.msg.payload.empty()) {
        // A real delivered message with nothing to process - ack now
        // rather than leave it to redeliver forever for no reason.
        if (js_sub) {
            auto s = co_await js_sub->ack(msg);
            if (s.failed()) {
                m_log->warn("Failed to ack empty JetStream input message: {}", s.error());
            }
        }
        co_return;
    }

    if (!m_worker_pool) {
        // Startup-ordering edge case that shouldn't occur in practice (the
        // JetStream subscribe only starts once worker_pool has been
        // constructed) - leave unacked rather than lose it; ack_wait will
        // trigger redelivery once the pool is actually ready.
        m_log->warn("Received JetStream data before worker pool initialization; "
                    "message will redeliver");
        co_return;
    }

    // Copy the payload and the owned js_message (plus this connection's own
    // js_sub) for worker processing. ack/nak/term happen later, from
    // worker_pool's own resolution logic, once match+publish has actually
    // completed - not here.
    if (!m_worker_pool->enqueue(msg.msg.payload, msg, js_sub, columnar)) {
        // Backpressure at worker_pool's own queue limit - leave unacked,
        // same "let ack_wait redeliver" rule worker_loop's own
        // publish-inflight backpressure path follows.
        m_log->debug("Input queue full or stopping; JetStream message will redeliver");
    }
}

asio::awaitable<void> sidecar_engine::on_subscribe_request(
    std::string /*subject*/,
    std::optional<std::string> reply_to,
    std::vector<char> payload)
{
    if (!reply_to) {
        m_log->warn("Subscribe request without reply_to - ignoring");
        co_return;
    }

    // Parse request: JSON { "expression": "...", "client_id": "..." }
    std::string reply_subject(*reply_to);
    std::string reply_str;

    try {
        auto req = nlohmann::json::parse(
            std::string_view(payload.data(), payload.size()));

        std::string expression = req.at("expression").get<std::string>();
        std::string client_id = req.at("client_id").get<std::string>();

        // Every instance in a fleet must converge on the same subscription
        // id/output topic for a given expression, since data messages are
        // load-balanced across instances behind a shared queue group. If
        // this instance already knows the expression, the local fast path
        // (subscribe()) is enough - no coordination needed. Otherwise the
        // id must come from the shared subscription_registry (NATS-KV
        // backed, atomic), never invented locally: every instance/request
        // for a brand-new expression converges on the same id by
        // construction, regardless of order, with no client coordination
        // required. See subscription_registry.hpp for the full design.
        uint64_t sub_id;
        if (m_sub_mgr.find_by_expression(expression)) {
            sub_id = m_sub_mgr.subscribe(expression, client_id);
        } else {
            // Validate BEFORE resolve_id(): the registry is permanent (deny_delete) and its
            // kv_create is irreversible, so an expression the engine would reject must never
            // reach it - otherwise every typo'd/junk expression permanently consumes a registry
            // entry and id. Throws matching_engine_error -> "Invalid expression" reply below.
            m_sub_mgr.validate_expression(expression);
            auto id_result = co_await m_registry->resolve_id(expression);
            auto& [id, reg_status] = id_result;
            if (reg_status.failed()) {
                throw std::runtime_error(
                    "failed to resolve subscription id: " + reg_status.error());
            }
            if (!m_sub_mgr.restore(id, expression, client_id)) {
                // Should be unreachable: the registry never hands out the
                // same id for two different expressions (see
                // subscription_registry::resolve_id's collision guard), so
                // this local restore() can only fail here on a real bug.
                throw std::runtime_error(
                    "registry-resolved id " + std::to_string(id) +
                    " conflicts with local subscription state");
            }
            sub_id = id;
        }
        if (!co_await m_lease_mgr->persist_lease(sub_id, expression, client_id)) {
            // Not if it is held anyway: this was a renewal, or the same client's overlapping
            // request (a retry, say) wrote the lease or is about to.
            if (!m_lease_mgr->lease_held_or_pending(sub_id, client_id)) {
                m_sub_mgr.remove_lease(sub_id, client_id);
            }
            throw std::runtime_error("failed to create or refresh lease");
        }

        std::string lease_key = lease_manager::make_lease_key(sub_id, client_id);

        nlohmann::json reply = {
            {"id", sub_id},
            {"topic", m_cfg.output_prefix + "." + std::to_string(sub_id)},
            {"lease_bucket", m_cfg.lease_bucket},
            {"lease_key", lease_key},
            {"lease_ttl_seconds", m_cfg.lease_ttl_seconds}
        };
        // Durable JetStream output (opt-in - see config::output_stream_enabled's own comment).
        // updates_topic is where matches sourced from a `mode: js` input connection get
        // published (see worker_pool.cpp's routing logic) - flush-sourced matches keep going to
        // `topic` above regardless. output_stream_durable_name is a hash of lease_key, NOT
        // lease_key itself: lease_key's "<id>.<client_id>" shape is safe as a KV key (dots are
        // fine there) but NOT as a JetStream consumer name (must be a single subject token, no
        // '.') - found by the end-to-end verification for this feature actually trying to create
        // one, not assumed safe. subscription_registry::registry_key() already exists for exactly
        // this "turn an arbitrary string into a NATS-name-safe token" need (originally built for
        // expression hashing) - reused here rather than inventing a second hashing scheme. Still
        // deterministic and reconnect-stable, since it's a pure function of lease_key.
        if (m_cfg.output_stream_enabled) {
            reply["updates_topic"] = m_cfg.output_updates_prefix + "." + std::to_string(sub_id);
            reply["output_stream"] = m_cfg.output_stream_name;
            reply["output_stream_durable_name"] = subscription_registry::registry_key(lease_key);
        }
        reply_str = reply.dump();

    } catch (const matching_engine_error& e) {
        reply_str = error_reply("Invalid expression: ", e.what());
    } catch (const std::exception& e) {
        reply_str = error_reply("Bad request: ", e.what());
    }

    auto s = co_await m_conn->publish(
        reply_subject,
        std::span<const char>(reply_str.data(), reply_str.size()),
        std::nullopt);

    if (s.failed()) {
        m_log->error("Failed to reply to subscribe request: {}", s.error());
    }
}

asio::awaitable<void> sidecar_engine::on_unsubscribe_request(
    std::string /*subject*/,
    std::optional<std::string> reply_to,
    std::vector<char> payload)
{
    std::string reply_subject;
    if (reply_to) reply_subject = std::string(*reply_to);

    std::string reply_str;
    try {
        auto req = nlohmann::json::parse(
            std::string_view(payload.data(), payload.size()));

        uint64_t sub_id = req.at("id").get<uint64_t>();
        std::string client_id = req.at("client_id").get<std::string>();

        auto deleted = co_await m_lease_mgr->delete_lease(sub_id, client_id);
        if (deleted == lease_delete_result::failed) {
            throw std::runtime_error("failed to delete lease");
        }

        // superseded: a subscribe for this same lease went out after the delete while it was in
        // flight, so KV holds the lease again - the later request wins and the subscription
        // stays (removed=false).
        // not_found also reports removed=true: it means the subscription is
        // already gone (e.g. lease_manager's reconciliation loop expired it
        // concurrently), which is the outcome the caller asked for.
        bool fully_removed = false;
        if (deleted == lease_delete_result::deleted) {
            fully_removed = m_sub_mgr.remove_lease(sub_id, client_id) != lease_removal::still_active;
        }

        reply_str = nlohmann::json({{"id", sub_id}, {"removed", fully_removed}}).dump();

    } catch (const std::exception& e) {
        reply_str = error_reply("Bad request: ", e.what());
    }

    if (!reply_subject.empty()) {
        co_await m_conn->publish(
            reply_subject,
            std::span<const char>(reply_str.data(), reply_str.size()),
            std::nullopt);
    }
}

asio::awaitable<void> sidecar_engine::stats_loop() {
    while (!m_shutting_down.load(std::memory_order_relaxed)) {
        m_stats_timer->expires_after(std::chrono::seconds(m_cfg.stats_interval_seconds));
        std::error_code ec;
        co_await m_stats_timer->async_wait(asio::redirect_error(asio::use_awaitable, ec));
        if (m_shutting_down.load(std::memory_order_relaxed) ||
            ec == asio::error::operation_aborted) {
            co_return;
        }
        if (ec) {
            m_log->debug("stats loop timer error: {}", ec.message());
            co_return;
        }

        auto ws = m_worker_pool ? m_worker_pool->get_stats() : worker_pool::stats{};
        double avg_fanout_us = ws.fanout_time_count > 0
            ? (double(ws.fanout_time_ns_total) / double(ws.fanout_time_count)) / 1000.0
            : 0.0;
        double avg_match_us = ws.match_time_count > 0
            ? (double(ws.match_time_cycles_total) / cycles_per_microsecond()) / double(ws.match_time_count)
            : 0.0;

        // "text" is the default, unchanged behavior; "json"/"both" additionally (or only) emit
        // build_stats_json() under a distinct "stats_json:" prefix - never "stats:" - so it can
        // never collide with a "stats:"-matching grep, matching set_log_level()'s own silent-
        // fallback-to-default convention for an unrecognized value (main.cpp) rather than
        // throwing on a typo.
        std::optional<nats_link_status::snapshot> nats;
        if (m_nats_link) nats = m_nats_link->get();
        if (m_cfg.stats_format != "json") {
            m_log->info("stats: received={} processed={} matched={} published={} "
                        "match_failures={} publish_failures={} input_dropped={} "
                        "publish_tasks_dropped={} subscriptions={} queue_depth={} "
                        "queue_bytes={} publish_inflight={} avg_fanout_us={:.2f} "
                        "avg_match_us={:.2f}{}",
                       m_messages_received.load(),
                       ws.processed,
                       ws.matched,
                       ws.published,
                       ws.match_failures,
                       ws.publish_failures,
                       ws.input_dropped,
                       ws.publish_tasks_dropped,
                       m_sub_mgr.active_count(),
                       ws.queue_depth,
                       ws.queue_bytes,
                       ws.publish_inflight,
                       avg_fanout_us,
                       avg_match_us,
                       nats ? to_text_fields(*nats) : std::string());
        }
        if (m_cfg.stats_format == "json" || m_cfg.stats_format == "both") {
            m_log->info("stats_json: {}", build_stats_json(
                m_messages_received.load(), ws, m_sub_mgr.active_count(),
                avg_fanout_us, avg_match_us, nats ? &*nats : nullptr));
        }
    }
}

std::string sidecar_engine::current_stats_json() const {
    auto ws = m_worker_pool ? m_worker_pool->get_stats() : worker_pool::stats{};
    double avg_fanout_us = ws.fanout_time_count > 0
        ? (double(ws.fanout_time_ns_total) / double(ws.fanout_time_count)) / 1000.0
        : 0.0;
    double avg_match_us = ws.match_time_count > 0
        ? (double(ws.match_time_cycles_total) / cycles_per_microsecond()) / double(ws.match_time_count)
        : 0.0;
    std::optional<nats_link_status::snapshot> nats;
    if (m_nats_link) nats = m_nats_link->get();
    return build_stats_json(
        m_messages_received.load(), ws, m_sub_mgr.active_count(),
        avg_fanout_us, avg_match_us, nats ? &*nats : nullptr);
}

asio::awaitable<void> sidecar_engine::on_stats_request(
    std::string /*subject*/,
    std::optional<std::string> reply_to,
    std::vector<char> /*payload*/)
{
    if (!reply_to) {
        m_log->warn("Stats request without reply_to - ignoring");
        co_return;
    }

    std::string reply_str = current_stats_json();
    auto s = co_await m_conn->publish(
        *reply_to,
        std::span<const char>(reply_str.data(), reply_str.size()),
        std::nullopt);

    if (s.failed()) {
        m_log->error("Failed to reply to stats request: {}", s.error());
    }
}

asio::awaitable<void> sidecar_engine::on_list_subscriptions_request(
    std::string /*subject*/,
    std::optional<std::string> reply_to,
    std::vector<char> payload)
{
    if (!reply_to) {
        m_log->warn("List-subscriptions request without reply_to - ignoring");
        co_return;
    }

    // Bounds the work per request. The reply also has to fit the server's max_payload, which the
    // loop below sees to.
    constexpr std::size_t kDefaultLimit = 500;
    constexpr std::size_t kMaxLimit = 5000;

    std::vector<subscription_summary> matching;
    std::size_t offset = 0;
    std::size_t count = 0;
    auto build_page = [&] {
        nlohmann::json subs = nlohmann::json::array();
        for (std::size_t i = offset; i < offset + count; ++i) {
            const auto& s = matching[i];
            subs.push_back({
                {"id", s.id},
                {"expression", s.expression},
                {"lease_holder_count", s.lease_holder_count}
            });
        }
        return nlohmann::json({
            {"subscriptions", std::move(subs)},
            {"total_matching", matching.size()},
            {"offset", offset},
            {"returned", count}
        }).dump();
    };

    std::string reply_str;
    try {
        std::optional<std::string> client_id_filter;
        std::size_t limit = kDefaultLimit;

        // Request body is entirely optional - an empty payload means "list everything, first
        // page", matching on_stats_request's own "no body required" contract.
        if (!payload.empty()) {
            auto req = nlohmann::json::parse(std::string_view(payload.data(), payload.size()));
            if (req.contains("client_id")) client_id_filter = req.at("client_id").get<std::string>();
            if (req.contains("offset")) offset = req.at("offset").get<std::size_t>();
            if (req.contains("limit")) limit = std::min(req.at("limit").get<std::size_t>(), kMaxLimit);
        }

        matching = m_sub_mgr.list_subscriptions(client_id_filter);
        if (offset < matching.size()) count = std::min(limit, matching.size() - offset);
        reply_str = build_page();
    } catch (const std::exception& e) {
        count = 0;
        reply_str = error_reply("Bad request: ", e.what());
    }

    auto s = co_await m_conn->publish(
        *reply_to, std::span<const char>(reply_str.data(), reply_str.size()), std::nullopt);
    // Expressions vary from bytes to kilobytes, so a page can exceed max_payload: return a shorter
    // one. The client sees offset + returned < total_matching and asks for the rest.
    while (too_large(s) && count > 0) {
        if (count > 1) {
            count /= 2;
            reply_str = build_page();
        } else {
            reply_str = error_reply("", fmt::format(
                "subscription {} (at offset {}) is too large to list", matching[offset].id, offset));
            count = 0;
        }
        s = co_await m_conn->publish(
            *reply_to, std::span<const char>(reply_str.data(), reply_str.size()), std::nullopt);
    }

    if (s.failed()) {
        m_log->error("Failed to reply to list-subscriptions request: {}", s.error());
    }
}

} // namespace sidecar

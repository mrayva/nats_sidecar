#pragma once

#include "config.hpp"
#include "event_bridge.hpp"
#include "match_timing.hpp"
#include "subscription_manager.hpp"
#include "subscription_registry.hpp"
#include "lease_manager.hpp"
#include "worker_pool.hpp"
#include <nats_asio/nats_asio.hpp>
#include <asio/awaitable.hpp>
#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>
#include <nlohmann/json_fwd.hpp>
#include <spdlog/spdlog.h>
#include <atomic>
#include <memory>
#include <string>
#include <vector>

namespace sidecar {

struct sidecar_engine_test_access;

class sidecar_engine {
public:
    // `nats_link`, if given, is the NATS connection state reported with the stats (main.cpp
    // feeds it from the connection callbacks).
    sidecar_engine(asio::io_context& ioc, const config& cfg,
                   std::shared_ptr<spdlog::logger> log,
                   std::shared_ptr<const nats_link_status> nats_link = nullptr);

    // Called once the NATS connection is established.
    // Sets up subscriptions (input + control) and starts the lease manager.
    asio::awaitable<void> start(nats_asio::iconnection_sptr conn);

    // Called every time the NATS connection is established, the first time included (before
    // start()). Subscribe requests broadcast while it was down were missed: look for their leases.
    void on_connected();

    // Graceful shutdown: stop_intake() (no new input or requests), then drain_workers() and
    // wait_for_publications() on the running io_context. drain_workers() lets the workers finish
    // the queue while the I/O thread publishes (see worker_pool::drain()); false on timeout.
    // One of drain_workers() and stop_workers() must follow stop_intake().
    void stop_intake();
    asio::awaitable<bool> drain_workers(std::chrono::milliseconds timeout);

    // stop_intake() plus an immediate worker_pool::stop(), which blocks the calling thread.
    void stop_workers();

    // Wait until every accepted output publication task has completed.
    asio::awaitable<bool> wait_for_publications(std::chrono::milliseconds timeout);

    // The stats JSON, shared by stats_loop(), on_stats_request() and the HTTP /stats route
    // (health_server) so all report the exact same fields/derivation (avg_fanout_us/avg_match_us
    // included). Call on the I/O thread.
    std::string current_stats_json() const;

private:
    friend struct sidecar_engine_test_access;

    // Subscribes to every subject of one core-mode connection, wiring each
    // to on_data_message(). Returns false (having already logged and
    // stopped the ioc) on the first subscription failure. Takes conn by
    // value (not const&): as a coroutine parameter it lives in the
    // coroutine frame across suspension points, so it must not depend on
    // the caller's own object outliving the whole call - see conns in
    // start()'s loop and the equivalent test-access shims.
    asio::awaitable<bool> subscribe_to_inputs(input_connection conn);

    // Callback: incoming data message on the input subject. columnar mirrors
    // the originating connection's own input_connection::columnar flag,
    // captured per-connection at subscribe time (a process can mix columnar
    // and non-columnar connections).
    asio::awaitable<void> on_data_message(
        std::string_view subject,
        std::optional<std::string_view> reply_to,
        std::span<const char> payload,
        bool columnar);

    // Durable JetStream consumer input path (loss-proof alternative to
    // subscribe_to_inputs()'s plain queue-group subscribe - selected per
    // connection by input_connection::jetstream()). Provisions/validates
    // the JetStream stream backing conn.stream, following
    // lease_manager::ensure_bucket()'s exact idiom (nats_asio has no
    // dedicated stream-creation API): hand-rolled $JS.API.STREAM.INFO/CREATE
    // request/reply, fail startup outright on a real config mismatch, no
    // auto-repair.
    // conn by value here too, same coroutine-frame-lifetime reasoning as
    // subscribe_to_inputs() above.
    asio::awaitable<bool> ensure_input_stream(input_connection conn);
    bool validate_existing_input_stream(const input_connection& conn, const nlohmann::json& info) const;
    asio::awaitable<bool> create_input_stream(const input_connection& conn, std::chrono::milliseconds timeout);

    // Durable JetStream OUTPUT stream (opt-in via config::output_stream_enabled) - same
    // INFO-then-create-or-validate idiom as ensure_input_stream() above, with one deliberate
    // difference: retention "limits", not "workqueue" (see validate_existing_output_stream()'s
    // own comment for why). Captures config::output_updates_prefix + ".>" only - the always-on
    // core/flush channel (config::output_prefix) is never captured by this stream. Called from
    // start() only when output_stream_enabled is true; every other deployment sees zero new NATS
    // traffic from this at all.
    asio::awaitable<bool> ensure_output_stream();
    bool validate_existing_output_stream(const nlohmann::json& info) const;
    asio::awaitable<bool> create_output_stream(std::chrono::milliseconds timeout);

    // Subscribes via a durable JetStream push consumer instead of a plain
    // queue-group subscribe. Returns the new subscription on success
    // (nullptr on failure, having already logged and stopped the ioc).
    // conn by value, same reasoning as subscribe_to_inputs() above.
    asio::awaitable<nats_asio::ijs_subscription_sptr> subscribe_to_inputs_jetstream(input_connection conn);

    // Callback: incoming JetStream data message. Owned (not zero-copy),
    // because ack/nak/term happen well after this callback returns - inside
    // worker_pool's own resolution logic, once match+publish has actually
    // completed - and js_message_view's zero-copy guarantee doesn't survive
    // that long. js_sub is this specific connection's own subscription
    // handle (captured per-connection at subscribe time), passed through to
    // worker_pool so ack/nak/term resolve against the right consumer.
    // columnar mirrors this connection's own input_connection::columnar flag.
    asio::awaitable<void> on_js_data_message(
        nats_asio::ijs_subscription_sptr js_sub, const nats_asio::js_message& msg, bool columnar);

    // Callback: subscription request from a client (request/reply pattern)
    asio::awaitable<void> on_subscribe_request(
        std::string subject,
        std::optional<std::string> reply_to,
        std::vector<char> payload);

    // Callback: unsubscribe request from a client
    asio::awaitable<void> on_unsubscribe_request(
        std::string subject,
        std::optional<std::string> reply_to,
        std::vector<char> payload);

    // Periodic stats logging
    asio::awaitable<void> stats_loop();


    // Callback: on-demand stats request (request/reply pattern, mirroring
    // on_subscribe_request/on_unsubscribe_request above). No request body is
    // expected - replies immediately with current_stats_json().
    asio::awaitable<void> on_stats_request(
        std::string subject,
        std::optional<std::string> reply_to,
        std::vector<char> payload);

    // Callback: on-demand subscription-listing request (request/reply pattern, mirroring
    // on_stats_request above). Request body is optional JSON
    // {"client_id": "...", "offset": N, "limit": M} - all fields optional, see the README's own
    // "List subscriptions" section for the full contract.
    asio::awaitable<void> on_list_subscriptions_request(
        std::string subject,
        std::optional<std::string> reply_to,
        std::vector<char> payload);

    asio::io_context& m_ioc;
    config m_cfg;
    std::shared_ptr<spdlog::logger> m_log;
    std::shared_ptr<const nats_link_status> m_nats_link;

    nats_asio::iconnection_sptr m_conn;
    std::vector<nats_asio::isubscription_sptr> m_data_subs;
    // One entry per js-mode connection (in cfg.effective_connections() order
    // restricted to js-mode entries) - empty when no connection uses js mode.
    std::vector<nats_asio::ijs_subscription_sptr> m_input_js_subs;
    nats_asio::isubscription_sptr m_subscribe_sub;
    nats_asio::isubscription_sptr m_unsubscribe_sub;
    nats_asio::isubscription_sptr m_stats_request_sub;
    nats_asio::isubscription_sptr m_list_subscriptions_sub;
    subscription_manager m_sub_mgr;
    attribute_schema m_schema;
    std::unique_ptr<lease_manager> m_lease_mgr;
    std::unique_ptr<subscription_registry> m_registry;
    std::unique_ptr<worker_pool> m_worker_pool;
    std::unique_ptr<asio::steady_timer> m_stats_timer;

    // Only m_messages_received is tracked here (at enqueue time).
    // All other stats come from worker_pool::get_stats().
    std::atomic<uint64_t> m_messages_received{0};
    std::atomic<bool> m_shutting_down{false};
};

} // namespace sidecar

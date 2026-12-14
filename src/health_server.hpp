#pragma once

#include "nats_link_status.hpp"

#include <asio/awaitable.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <spdlog/spdlog.h>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace sidecar {

// An HTTP endpoint for orchestrator health checks (config health_port, off by default). It does
// not depend on NATS, so it answers exactly when NATS can't:
//
//   GET /healthz  200 while connected to NATS, and while a disconnect (or the wait for the first
//                 connection) has lasted at most `disconnect_grace`; 503 after that. The body is
//                 {"status":"ok"|"unavailable","nats":{...}} (nats_link_status's JSON).
//   GET /stats    200 with the stats JSON (the same as a sidecar.stats reply).
//   GET /metrics  200 with the same stats in the Prometheus text format (prometheus_metrics.hpp).
//
// HEAD works on all three; anything else is 404 / 405. One request per connection
// (Connection: close), served on the I/O thread.

inline constexpr std::string_view json_content_type = "application/json";
inline constexpr std::string_view prometheus_content_type =
    "text/plain; version=0.0.4; charset=utf-8";

struct http_response {
    int status = 200;
    std::string body;
    std::string allow;  // the Allow header, for 405
    std::string content_type{json_content_type};
};

struct health_settings {
    std::chrono::milliseconds disconnect_grace{std::chrono::seconds(10)};
};

// Whether the sidecar counts as healthy: connected, or not yet disconnected for longer than the
// grace period. `uptime` stands in for the disconnect's age before the first connection.
bool is_healthy(const nats_link_status::snapshot& link, std::chrono::milliseconds uptime,
                const health_settings& settings);

// Routes one request. Pure, so the routing and health rules are testable without sockets.
http_response route_health_request(std::string_view method, std::string_view target,
                                   const nats_link_status::snapshot& link,
                                   std::chrono::milliseconds uptime,
                                   const health_settings& settings,
                                   const std::function<std::string()>& stats_json);

class health_server : public std::enable_shared_from_this<health_server> {
public:
    // Binds at once, so a port that is taken fails startup (std::system_error). Port 0 picks a
    // free one (see port()).
    health_server(asio::io_context& ioc, const std::string& address, uint16_t port,
                  health_settings settings, std::shared_ptr<const nats_link_status> link,
                  std::function<std::string()> stats_json,
                  std::shared_ptr<spdlog::logger> log);

    void start();
    void stop();
    uint16_t port() const { return m_port; }

private:
    asio::awaitable<void> accept_loop();
    asio::awaitable<void> serve(asio::ip::tcp::socket socket);

    asio::io_context& m_ioc;
    asio::ip::tcp::acceptor m_acceptor;
    uint16_t m_port = 0;
    health_settings m_settings;
    std::shared_ptr<const nats_link_status> m_link;
    std::function<std::string()> m_stats_json;
    std::shared_ptr<spdlog::logger> m_log;
    std::chrono::steady_clock::time_point m_started = std::chrono::steady_clock::now();
};

} // namespace sidecar

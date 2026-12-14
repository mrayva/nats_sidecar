#include "health_server.hpp"
#include "prometheus_metrics.hpp"

#include <asio/as_tuple.hpp>
#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/read_until.hpp>
#include <asio/steady_timer.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>
#include <fmt/format.h>
#include <nlohmann/json.hpp>

namespace sidecar {

namespace {

// A request line and headers longer than this are refused; a health probe sends a few hundred
// bytes.
constexpr std::size_t max_request_bytes = 8192;
// A client that hasn't sent its request (or read the response) by then is dropped.
constexpr auto request_timeout = std::chrono::seconds(5);

std::string_view reason_phrase(int status) {
    switch (status) {
        case 200: return "OK";
        case 400: return "Bad Request";
        case 404: return "Not Found";
        case 405: return "Method Not Allowed";
        case 503: return "Service Unavailable";
        default:  return "Error";
    }
}

std::string json_error(std::string_view message) {
    return nlohmann::json{{"error", message}}.dump();
}

std::string serialize(const http_response& r, bool head) {
    std::string out = fmt::format(
        "HTTP/1.1 {} {}\r\n"
        "Content-Type: {}\r\n"
        "Content-Length: {}\r\n"
        "Cache-Control: no-store\r\n"
        "Connection: close\r\n",
        r.status, reason_phrase(r.status), r.content_type, r.body.size());
    if (!r.allow.empty()) out += fmt::format("Allow: {}\r\n", r.allow);
    out += "\r\n";
    if (!head) out += r.body;
    return out;
}

} // namespace

bool is_healthy(const nats_link_status::snapshot& link, std::chrono::milliseconds uptime,
                const health_settings& settings) {
    if (link.connected) return true;
    // Disconnected since state_age_s; never connected yet: since startup.
    const double down_s = link.state_age_s.value_or(
        std::chrono::duration<double>(uptime).count());
    return down_s <= std::chrono::duration<double>(settings.disconnect_grace).count();
}

http_response route_health_request(std::string_view method, std::string_view target,
                                   const nats_link_status::snapshot& link,
                                   std::chrono::milliseconds uptime,
                                   const health_settings& settings,
                                   const std::function<std::string()>& stats_json) {
    const auto path = target.substr(0, target.find('?'));
    if (path != "/healthz" && path != "/stats" && path != "/metrics") {
        return {404, json_error("not found; try /healthz, /stats or /metrics"), {}};
    }
    if (method != "GET" && method != "HEAD") {
        return {405, json_error("method not allowed"), "GET, HEAD"};
    }
    if (path == "/stats") {
        return {200, stats_json(), {}};
    }
    if (path == "/metrics") {
        return {200, render_prometheus_metrics(nlohmann::json::parse(stats_json())), {},
                std::string(prometheus_content_type)};
    }
    const bool healthy = is_healthy(link, uptime, settings);
    nlohmann::json body = {
        {"status", healthy ? "ok" : "unavailable"},
        {"nats", to_json(link)},
    };
    return {healthy ? 200 : 503, body.dump(), {}};
}

health_server::health_server(asio::io_context& ioc, const std::string& address, uint16_t port,
                             health_settings settings,
                             std::shared_ptr<const nats_link_status> link,
                             std::function<std::string()> stats_json,
                             std::shared_ptr<spdlog::logger> log)
    : m_ioc(ioc), m_acceptor(ioc), m_settings(settings), m_link(std::move(link)),
      m_stats_json(std::move(stats_json)), m_log(std::move(log)) {
    const asio::ip::tcp::endpoint endpoint(asio::ip::make_address(address), port);
    m_acceptor.open(endpoint.protocol());
    m_acceptor.set_option(asio::ip::tcp::acceptor::reuse_address(true));
    m_acceptor.bind(endpoint);
    m_acceptor.listen();
    m_port = m_acceptor.local_endpoint().port();
}

void health_server::start() {
    asio::co_spawn(m_ioc, [self = shared_from_this()] { return self->accept_loop(); },
                   asio::detached);
}

void health_server::stop() {
    asio::error_code ignored;
    m_acceptor.close(ignored);
}

asio::awaitable<void> health_server::accept_loop() {
    while (m_acceptor.is_open()) {
        auto accepted = co_await m_acceptor.async_accept(asio::as_tuple(asio::use_awaitable));
        auto& [ec, socket] = accepted;
        if (ec) {
            if (ec == asio::error::operation_aborted || !m_acceptor.is_open()) co_return;
            m_log->debug("health endpoint: accept failed: {}", ec.message());
            continue;
        }
        asio::co_spawn(
            m_ioc,
            [self = shared_from_this(), s = std::move(socket)]() mutable {
                return self->serve(std::move(s));
            },
            asio::detached);
    }
}

asio::awaitable<void> health_server::serve(asio::ip::tcp::socket socket) {
    // Closing the socket when the deadline passes fails whichever read or write is pending.
    asio::steady_timer deadline(m_ioc);
    deadline.expires_after(request_timeout);
    deadline.async_wait([&socket](const asio::error_code& ec) {
        if (!ec) {
            asio::error_code ignored;
            socket.close(ignored);
        }
    });

    std::string request;
    auto read = co_await asio::async_read_until(
        socket, asio::dynamic_buffer(request, max_request_bytes), "\r\n\r\n",
        asio::as_tuple(asio::use_awaitable));
    auto& [read_ec, header_bytes] = read;

    http_response response;
    bool head = false;
    if (read_ec == asio::error::not_found) {
        response = {400, json_error("request too large"), {}};
    } else if (read_ec) {
        deadline.cancel();
        co_return;  // the client went away, or the deadline passed
    } else {
        // "METHOD SP TARGET SP HTTP/x.y"
        const std::string_view line(request.data(), request.find("\r\n"));
        const auto first = line.find(' ');
        const auto second = first == std::string_view::npos ? first : line.find(' ', first + 1);
        if (second == std::string_view::npos || !line.substr(second + 1).starts_with("HTTP/")) {
            response = {400, json_error("malformed request line"), {}};
        } else {
            const auto method = line.substr(0, first);
            const auto target = line.substr(first + 1, second - first - 1);
            head = method == "HEAD";
            const auto now = std::chrono::steady_clock::now();
            response = route_health_request(
                method, target, m_link ? m_link->get(now) : nats_link_status::snapshot{},
                std::chrono::duration_cast<std::chrono::milliseconds>(now - m_started),
                m_settings, m_stats_json);
        }
    }

    const auto wire = serialize(response, head);
    (void)co_await asio::async_write(socket, asio::buffer(wire),
                                     asio::as_tuple(asio::use_awaitable));
    deadline.cancel();
    asio::error_code ignored;
    socket.shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
    socket.close(ignored);
}

} // namespace sidecar

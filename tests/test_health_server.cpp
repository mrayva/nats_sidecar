#include "health_server.hpp"

#include <asio/connect.hpp>
#include <asio/read.hpp>
#include <asio/write.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <thread>

using namespace std::chrono_literals;
using sidecar::health_settings;
using sidecar::nats_link_status;

namespace {

const nats_link_status::clock::time_point t0{};
const health_settings ten_seconds{10s};

std::string fake_stats() { return R"({"received":7,"nats":{"connected":true}})"; }

nats_link_status::snapshot connected_snapshot() {
    nats_link_status link;
    link.connected("127.0.0.1:4222", t0);
    return link.get(t0 + 1s);
}

nats_link_status::snapshot disconnected_for(std::chrono::milliseconds down) {
    nats_link_status link;
    link.connected("127.0.0.1:4222", t0);
    link.disconnected(t0 + 1s);
    return link.get(t0 + 1s + down);
}

} // namespace

TEST(health_server, healthy_while_connected_or_within_the_grace_period) {
    EXPECT_TRUE(sidecar::is_healthy(connected_snapshot(), 1h, ten_seconds));
    EXPECT_TRUE(sidecar::is_healthy(disconnected_for(3s), 1h, ten_seconds));
    EXPECT_TRUE(sidecar::is_healthy(disconnected_for(10s), 1h, ten_seconds));
    EXPECT_FALSE(sidecar::is_healthy(disconnected_for(10001ms), 1h, ten_seconds));
    // Never connected: the time since startup counts as the disconnect.
    EXPECT_TRUE(sidecar::is_healthy(nats_link_status::snapshot{}, 5s, ten_seconds));
    EXPECT_FALSE(sidecar::is_healthy(nats_link_status::snapshot{}, 11s, ten_seconds));
    // A grace period of 0: unhealthy the moment NATS is gone.
    EXPECT_FALSE(sidecar::is_healthy(disconnected_for(1ms), 1h, health_settings{0s}));
}

TEST(health_server, routes_healthz_and_stats) {
    auto ok = sidecar::route_health_request("GET", "/healthz", connected_snapshot(), 1h,
                                            ten_seconds, fake_stats);
    EXPECT_EQ(ok.status, 200);
    auto ok_body = nlohmann::json::parse(ok.body);
    EXPECT_EQ(ok_body.at("status"), "ok");
    EXPECT_TRUE(ok_body.at("nats").at("connected").get<bool>());
    EXPECT_EQ(ok_body.at("nats").at("server"), "127.0.0.1:4222");

    auto down = sidecar::route_health_request("GET", "/healthz?verbose=1", disconnected_for(30s),
                                              1h, ten_seconds, fake_stats);
    EXPECT_EQ(down.status, 503);
    auto down_body = nlohmann::json::parse(down.body);
    EXPECT_EQ(down_body.at("status"), "unavailable");
    EXPECT_FALSE(down_body.at("nats").at("connected").get<bool>());

    auto stats = sidecar::route_health_request("HEAD", "/stats", connected_snapshot(), 1h,
                                               ten_seconds, fake_stats);
    EXPECT_EQ(stats.status, 200);
    EXPECT_EQ(stats.body, fake_stats());

    auto metrics = sidecar::route_health_request("GET", "/metrics", connected_snapshot(), 1h,
                                                 ten_seconds, fake_stats);
    EXPECT_EQ(metrics.status, 200);
    EXPECT_EQ(metrics.content_type, sidecar::prometheus_content_type);
    EXPECT_NE(metrics.body.find("\nnats_sidecar_messages_received_total 7\n"), std::string::npos)
        << metrics.body;
    EXPECT_NE(metrics.body.find("\nnats_sidecar_nats_connected 1\n"), std::string::npos)
        << metrics.body;
    EXPECT_EQ(ok.content_type, sidecar::json_content_type);

    EXPECT_EQ(sidecar::route_health_request("GET", "/", connected_snapshot(), 1h, ten_seconds,
                                            fake_stats).status, 404);
    auto post = sidecar::route_health_request("POST", "/healthz", connected_snapshot(), 1h,
                                              ten_seconds, fake_stats);
    EXPECT_EQ(post.status, 405);
    EXPECT_EQ(post.allow, "GET, HEAD");
}

namespace {

// Sends `request` to 127.0.0.1:`port` and returns everything the server sent until it closed.
std::string http_exchange(uint16_t port, const std::string& request) {
    asio::io_context ioc;
    asio::ip::tcp::socket socket(ioc);
    socket.connect({asio::ip::make_address("127.0.0.1"), port});
    asio::write(socket, asio::buffer(request));
    std::string response;
    asio::error_code ec;
    asio::read(socket, asio::dynamic_buffer(response), ec);
    return response;
}

struct running_server {
    asio::io_context ioc;
    std::shared_ptr<nats_link_status> link = std::make_shared<nats_link_status>();
    std::shared_ptr<sidecar::health_server> server;
    std::thread thread;

    explicit running_server(health_settings settings) {
        server = std::make_shared<sidecar::health_server>(
            ioc, "127.0.0.1", 0, settings, link, fake_stats, spdlog::default_logger());
        server->start();
        thread = std::thread([this] { ioc.run(); });
    }
    ~running_server() {
        asio::post(ioc, [this] { server->stop(); });
        thread.join();
    }
};

} // namespace

TEST(health_server, serves_http_over_a_socket) {
    running_server s(health_settings{0s});
    s.link->connected("127.0.0.1:4222");

    auto ok = http_exchange(s.server->port(), "GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n");
    ASSERT_TRUE(ok.starts_with("HTTP/1.1 200 OK\r\n")) << ok;
    EXPECT_NE(ok.find("Content-Type: application/json\r\n"), std::string::npos) << ok;
    EXPECT_NE(ok.find("Connection: close\r\n"), std::string::npos) << ok;
    EXPECT_NE(ok.find(R"("status":"ok")"), std::string::npos) << ok;

    auto stats = http_exchange(s.server->port(), "GET /stats HTTP/1.0\r\n\r\n");
    EXPECT_TRUE(stats.ends_with("\r\n\r\n" + fake_stats())) << stats;

    auto metrics = http_exchange(s.server->port(), "GET /metrics HTTP/1.1\r\n\r\n");
    EXPECT_TRUE(metrics.starts_with("HTTP/1.1 200 OK\r\n")) << metrics;
    EXPECT_NE(metrics.find("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"),
              std::string::npos) << metrics;
    EXPECT_NE(metrics.find("\nnats_sidecar_messages_received_total 7\n"), std::string::npos)
        << metrics;

    // HEAD: the headers, Content-Length included, but no body.
    auto head = http_exchange(s.server->port(), "HEAD /stats HTTP/1.1\r\n\r\n");
    EXPECT_NE(head.find(fmt::format("Content-Length: {}\r\n", fake_stats().size())),
              std::string::npos) << head;
    EXPECT_TRUE(head.ends_with("\r\n\r\n")) << head;

    s.link->disconnected();
    auto down = http_exchange(s.server->port(), "GET /healthz HTTP/1.1\r\n\r\n");
    EXPECT_TRUE(down.starts_with("HTTP/1.1 503 Service Unavailable\r\n")) << down;

    auto bad = http_exchange(s.server->port(), "nonsense\r\n\r\n");
    EXPECT_TRUE(bad.starts_with("HTTP/1.1 400 ")) << bad;

    auto huge = http_exchange(s.server->port(),
                              "GET /healthz HTTP/1.1\r\nX: " + std::string(10000, 'a') + "\r\n\r\n");
    EXPECT_TRUE(huge.starts_with("HTTP/1.1 400 ")) << huge;
}

// A client that connects and sends nothing is dropped after the request timeout, and doesn't
// hold up anyone else meanwhile.
TEST(health_server, a_silent_client_does_not_block_others) {
    running_server s(ten_seconds);
    s.link->connected("127.0.0.1:4222");

    asio::io_context ioc;
    asio::ip::tcp::socket silent(ioc);
    silent.connect({asio::ip::make_address("127.0.0.1"), s.server->port()});

    auto ok = http_exchange(s.server->port(), "GET /healthz HTTP/1.1\r\n\r\n");
    EXPECT_TRUE(ok.starts_with("HTTP/1.1 200 OK\r\n")) << ok;

    const auto start = std::chrono::steady_clock::now();
    std::string ignored;
    asio::error_code ec;
    asio::read(silent, asio::dynamic_buffer(ignored), ec);
    EXPECT_TRUE(ec == asio::error::eof || ec == asio::error::connection_reset) << ec.message();
    EXPECT_LT(std::chrono::steady_clock::now() - start, 8s);
}

TEST(health_server, a_taken_port_fails_construction) {
    running_server s(ten_seconds);
    asio::io_context ioc;
    EXPECT_THROW(sidecar::health_server(ioc, "127.0.0.1", s.server->port(), ten_seconds, nullptr,
                                        fake_stats, spdlog::default_logger()),
                 std::system_error);
}

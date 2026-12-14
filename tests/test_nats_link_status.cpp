#include "nats_link_status.hpp"
#include "worker_pool.hpp"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

using namespace std::chrono_literals;
using sidecar::nats_link_status;

namespace {
const nats_link_status::clock::time_point t0{};
}

TEST(nats_link_status, starts_out_never_connected) {
    nats_link_status link;
    auto s = link.get(t0);
    EXPECT_FALSE(s.connected);
    EXPECT_EQ(s.server, "");
    EXPECT_EQ(s.connects, 0u);
    EXPECT_EQ(s.reconnects, 0u);
    EXPECT_FALSE(s.state_age_s.has_value());
    EXPECT_FALSE(s.last_error_age_s.has_value());

    auto j = sidecar::to_json(s);
    EXPECT_TRUE(j.at("last_error").is_null());
    EXPECT_TRUE(j.at("last_error_age_s").is_null());
    EXPECT_TRUE(j.at("state_age_s").is_null());
    EXPECT_EQ(sidecar::to_text_fields(s),
              " nats_connected=false nats_server=- nats_reconnects=0 nats_errors=0");
}

// The sequence a credentials rejection on the first server followed by a failover produces.
TEST(nats_link_status, tracks_connects_failovers_and_errors) {
    nats_link_status link;
    link.error("connecting to a:4222 failed: server rejected the connection: "
               "'Authorization Violation'", t0);
    link.connected("b:4222", t0 + 1s);
    auto s = link.get(t0 + 3s);
    EXPECT_TRUE(s.connected);
    EXPECT_EQ(s.server, "b:4222");
    EXPECT_EQ(s.connects, 1u);
    EXPECT_EQ(s.reconnects, 0u);
    EXPECT_EQ(s.errors, 1u);
    EXPECT_NE(s.last_error.find("Authorization Violation"), std::string::npos);
    EXPECT_DOUBLE_EQ(*s.last_error_age_s, 3.0);
    EXPECT_DOUBLE_EQ(*s.state_age_s, 2.0);

    link.error("server b:4222 entered lame duck mode and will close this connection shortly",
               t0 + 10s);
    link.disconnected(t0 + 11s);
    s = link.get(t0 + 11500ms);
    EXPECT_FALSE(s.connected);
    EXPECT_EQ(s.server, "b:4222") << "the last server is kept while disconnected";
    EXPECT_EQ(s.disconnects, 1u);
    EXPECT_DOUBLE_EQ(*s.state_age_s, 0.5);

    link.connected("c:4222", t0 + 12s);
    s = link.get(t0 + 12s);
    EXPECT_TRUE(s.connected);
    EXPECT_EQ(s.server, "c:4222");
    EXPECT_EQ(s.connects, 2u);
    EXPECT_EQ(s.reconnects, 1u);
    EXPECT_EQ(s.errors, 2u);
    EXPECT_NE(s.last_error.find("lame duck"), std::string::npos);
    EXPECT_EQ(sidecar::to_text_fields(s),
              " nats_connected=true nats_server=c:4222 nats_reconnects=1 nats_errors=2");
}

TEST(nats_link_status, appears_as_the_nats_object_of_the_stats_json) {
    nats_link_status link;
    link.connected("127.0.0.1:4222", t0);
    link.error("boom", t0 + 1s);
    const auto s = link.get(t0 + 2s);

    sidecar::worker_pool::stats ws;
    auto with = nlohmann::json::parse(sidecar::build_stats_json(1, ws, 0, 0.0, 0.0, &s));
    const auto& n = with.at("nats");
    EXPECT_TRUE(n.at("connected").get<bool>());
    EXPECT_EQ(n.at("server").get<std::string>(), "127.0.0.1:4222");
    EXPECT_EQ(n.at("connects").get<uint64_t>(), 1u);
    EXPECT_EQ(n.at("reconnects").get<uint64_t>(), 0u);
    EXPECT_EQ(n.at("disconnects").get<uint64_t>(), 0u);
    EXPECT_EQ(n.at("errors").get<uint64_t>(), 1u);
    EXPECT_EQ(n.at("last_error").get<std::string>(), "boom");
    EXPECT_DOUBLE_EQ(n.at("last_error_age_s").get<double>(), 1.0);
    EXPECT_DOUBLE_EQ(n.at("state_age_s").get<double>(), 2.0);
    EXPECT_EQ(with.at("received").get<uint64_t>(), 1u);

    auto without = nlohmann::json::parse(sidecar::build_stats_json(1, ws, 0, 0.0, 0.0));
    EXPECT_FALSE(without.contains("nats"));
}

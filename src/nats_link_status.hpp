#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include <nlohmann/json.hpp>

namespace sidecar {

// The state of the sidecar's NATS connection, fed by nats_asio's connected / disconnected / error
// callbacks (main.cpp) and reported with the stats (the "nats" object of the stats JSON, nats_*
// fields of the text line). Lets monitoring tell a healthy sidecar from one that is stuck on a
// server rejecting its credentials, keeps switching servers, or has lost NATS altogether - none
// of which the message counters show.
//
// Callbacks and stats readers both run on the I/O thread today; the mutex keeps that from being a
// requirement. The state changes only on connection events, rarely.
class nats_link_status {
public:
    using clock = std::chrono::steady_clock;

    struct snapshot {
        bool connected = false;
        std::string server;   // the current server, or the last one while disconnected
        uint64_t connects = 0;    // successful connections, the first one included
        uint64_t reconnects = 0;  // connects after the first
        uint64_t disconnects = 0;
        uint64_t errors = 0;      // error callbacks: failed attempts, rejections, lame duck, ...
        std::string last_error;
        std::optional<double> last_error_age_s;  // unset: no error yet
        std::optional<double> state_age_s;       // since the last connect / disconnect
    };

    void connected(std::string_view server, clock::time_point now = clock::now());
    void disconnected(clock::time_point now = clock::now());
    void error(std::string_view message, clock::time_point now = clock::now());

    snapshot get(clock::time_point now = clock::now()) const;

private:
    mutable std::mutex m_mutex;
    bool m_connected = false;
    std::string m_server;
    uint64_t m_connects = 0;
    uint64_t m_disconnects = 0;
    uint64_t m_errors = 0;
    std::string m_last_error;
    std::optional<clock::time_point> m_last_error_at;
    std::optional<clock::time_point> m_state_since;
};

// {"connected":..,"server":..,"connects":..,"reconnects":..,"disconnects":..,"errors":..,
//  "last_error":..|null,"last_error_age_s":..|null,"state_age_s":..|null}
nlohmann::json to_json(const nats_link_status::snapshot& s);

// " nats_connected=.. nats_server=.. nats_reconnects=.. nats_errors=.." for the text stats line.
std::string to_text_fields(const nats_link_status::snapshot& s);

} // namespace sidecar

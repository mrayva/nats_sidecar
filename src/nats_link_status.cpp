#include "nats_link_status.hpp"

#include <fmt/format.h>

namespace sidecar {

namespace {

double seconds_between(nats_link_status::clock::time_point from,
                       nats_link_status::clock::time_point to) {
    return std::chrono::duration<double>(to - from).count();
}

} // namespace

void nats_link_status::connected(std::string_view server, clock::time_point now) {
    std::lock_guard lock(m_mutex);
    m_connected = true;
    m_server = server;
    ++m_connects;
    m_state_since = now;
}

void nats_link_status::disconnected(clock::time_point now) {
    std::lock_guard lock(m_mutex);
    m_connected = false;
    ++m_disconnects;
    m_state_since = now;
}

void nats_link_status::error(std::string_view message, clock::time_point now) {
    std::lock_guard lock(m_mutex);
    ++m_errors;
    m_last_error = message;
    m_last_error_at = now;
}

nats_link_status::snapshot nats_link_status::get(clock::time_point now) const {
    std::lock_guard lock(m_mutex);
    snapshot s;
    s.connected = m_connected;
    s.server = m_server;
    s.connects = m_connects;
    s.reconnects = m_connects > 0 ? m_connects - 1 : 0;
    s.disconnects = m_disconnects;
    s.errors = m_errors;
    s.last_error = m_last_error;
    if (m_last_error_at) s.last_error_age_s = seconds_between(*m_last_error_at, now);
    if (m_state_since) s.state_age_s = seconds_between(*m_state_since, now);
    return s;
}

nlohmann::json to_json(const nats_link_status::snapshot& s) {
    nlohmann::json j = {
        {"connected", s.connected},
        {"server", s.server},
        {"connects", s.connects},
        {"reconnects", s.reconnects},
        {"disconnects", s.disconnects},
        {"errors", s.errors},
    };
    j["last_error"] = s.last_error_age_s ? nlohmann::json(s.last_error) : nlohmann::json(nullptr);
    j["last_error_age_s"] =
        s.last_error_age_s ? nlohmann::json(*s.last_error_age_s) : nlohmann::json(nullptr);
    j["state_age_s"] = s.state_age_s ? nlohmann::json(*s.state_age_s) : nlohmann::json(nullptr);
    return j;
}

std::string to_text_fields(const nats_link_status::snapshot& s) {
    return fmt::format(" nats_connected={} nats_server={} nats_reconnects={} nats_errors={}",
                       s.connected, s.server.empty() ? "-" : s.server, s.reconnects, s.errors);
}

} // namespace sidecar

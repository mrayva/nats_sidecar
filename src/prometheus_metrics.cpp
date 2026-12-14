#include "prometheus_metrics.hpp"

#include <fmt/format.h>
#include <nlohmann/json.hpp>

#include <span>
#include <string_view>

namespace sidecar {

namespace {

struct metric_def {
    std::string_view field;   // in the stats JSON (or its "nats" object)
    std::string_view name;    // without the nats_sidecar_ prefix
    std::string_view type;    // counter | gauge
    std::string_view help;
};

constexpr metric_def stats_metrics[] = {
    {"received", "messages_received_total", "counter", "Input messages received"},
    {"processed", "messages_processed_total", "counter", "Input messages processed by the workers"},
    {"matched", "matches_total", "counter", "Subscription matches"},
    {"published", "messages_published_total", "counter", "Matched messages published"},
    {"match_failures", "match_failures_total", "counter", "Messages that failed to decode or match"},
    {"publish_failures", "publish_failures_total", "counter", "Publications that failed"},
    {"input_dropped", "input_dropped_total", "counter",
     "Input messages dropped because the input queue was full"},
    {"publish_tasks_dropped", "publish_tasks_dropped_total", "counter",
     "Publication tasks dropped under publish backpressure"},
    {"subscriptions", "subscriptions", "gauge", "Active subscriptions"},
    {"queue_depth", "input_queue_messages", "gauge", "Messages waiting in the input queue"},
    {"queue_bytes", "input_queue_bytes", "gauge", "Bytes waiting in the input queue"},
    {"publish_inflight", "publish_inflight", "gauge", "Publication tasks in flight"},
    {"avg_fanout_us", "avg_fanout_microseconds", "gauge",
     "Average time to prepare one message's publications"},
    {"avg_match_us", "avg_match_microseconds", "gauge", "Average match time per message"},
};

constexpr metric_def nats_metrics[] = {
    {"connected", "nats_connected", "gauge", "1 while connected to a NATS server"},
    {"connects", "nats_connects_total", "counter", "Successful NATS connections"},
    {"reconnects", "nats_reconnects_total", "counter",
     "NATS connections after the first one"},
    {"disconnects", "nats_disconnects_total", "counter", "NATS connections lost"},
    {"errors", "nats_errors_total", "counter",
     "NATS connection errors (failed or rejected attempts, lost connections, lame duck notices)"},
    {"last_error_age_s", "nats_last_error_age_seconds", "gauge",
     "Seconds since the last NATS connection error"},
    {"state_age_s", "nats_state_age_seconds", "gauge",
     "Seconds since the last NATS connect or disconnect"},
};

// A label value: backslash, double quote and newline escaped.
std::string escape_label(std::string_view value) {
    std::string out;
    out.reserve(value.size());
    for (char c : value) {
        switch (c) {
            case '\\': out += "\\\\"; break;
            case '"':  out += "\\\""; break;
            case '\n': out += "\\n"; break;
            default:   out += c;
        }
    }
    return out;
}

void append_metric(std::string& out, const metric_def& m, const nlohmann::json& value) {
    double number;
    if (value.is_boolean()) {
        number = value.get<bool>() ? 1.0 : 0.0;
    } else if (value.is_number()) {
        number = value.get<double>();
    } else {
        return;  // null (e.g. no error yet) or not a number: left out
    }
    out += fmt::format("# HELP nats_sidecar_{} {}\n# TYPE nats_sidecar_{} {}\nnats_sidecar_{} {}\n",
                       m.name, m.help, m.name, m.type, m.name, number);
}

void append_all(std::string& out, const nlohmann::json& source,
                std::span<const metric_def> defs) {
    for (const auto& m : defs) {
        auto it = source.find(std::string(m.field));
        if (it != source.end()) append_metric(out, m, *it);
    }
}

} // namespace

std::string render_prometheus_metrics(const nlohmann::json& stats) {
    std::string out;
    append_all(out, stats, stats_metrics);
    auto nats = stats.find("nats");
    if (nats != stats.end() && nats->is_object()) {
        append_all(out, *nats, nats_metrics);
        auto server = nats->find("server");
        if (server != nats->end() && server->is_string() && !server->get<std::string>().empty()) {
            out += fmt::format(
                "# HELP nats_sidecar_nats_server_info The NATS server the sidecar is (or was last) "
                "connected to\n# TYPE nats_sidecar_nats_server_info gauge\n"
                "nats_sidecar_nats_server_info{{server=\"{}\"}} 1\n",
                escape_label(server->get<std::string>()));
        }
    }
    return out;
}

} // namespace sidecar

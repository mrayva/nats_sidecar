#pragma once

#include <nlohmann/json_fwd.hpp>

#include <string>

namespace sidecar {

// Renders the stats JSON (build_stats_json(), with its "nats" object when present) in the
// Prometheus text exposition format (version 0.0.4), for the health endpoint's GET /metrics.
// Every metric is prefixed nats_sidecar_; counters end in _total. Fields missing from `stats`
// are left out, so this stays in step with whatever the stats carry.
std::string render_prometheus_metrics(const nlohmann::json& stats);

} // namespace sidecar

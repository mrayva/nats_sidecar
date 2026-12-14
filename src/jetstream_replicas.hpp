#pragma once

// The replica count of the sidecar's own JetStream assets (lease and registry buckets, input
// and output streams): config key jetstream_replicas, --jetstream-replicas. 1 keeps each on a
// single server, which a JetStream cluster then cannot lose without losing the asset; 3 (or 5)
// lets it survive one (or two) servers going down.

#include <cstdint>
#include <string_view>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

namespace sidecar {

// Validation of an existing bucket or stream: its replica count is left alone. Changing it
// moves data between servers - an operator's decision, not one to make silently at startup -
// and a different count changes nothing about how the sidecar behaves, so unlike a subject or
// TTL mismatch it is no reason to refuse to start. Warn, with the command that changes it.
inline void warn_on_replica_mismatch(spdlog::logger& log, std::string_view stream_name,
                                     const nlohmann::json& stream_config, uint32_t configured) {
    const auto actual = stream_config.value("num_replicas", int64_t{1});
    if (actual != static_cast<int64_t>(configured)) {
        log.warn("JetStream stream '{}' has {} replica(s) but jetstream_replicas is {}; leaving "
                 "it as is (to change it: nats stream edit {} --replicas {})",
                 stream_name, actual, configured, stream_name, configured);
    }
}

} // namespace sidecar

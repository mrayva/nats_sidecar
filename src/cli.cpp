#include "cli.hpp"
#include <asio/ip/address.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace sidecar {

cxxopts::Options build_cli_options() {
    cxxopts::Options options("nats_sidecar",
        "Content-based filtering sidecar for NATS");

    options.add_options()
        ("c,config", "Path to YAML config file", cxxopts::value<std::string>())
        ("a,address", "NATS server address", cxxopts::value<std::string>())
        ("server", "NATS server HOST[:PORT] to connect to and fail over between (repeatable; replaces --address/--port)", cxxopts::value<std::vector<std::string>>())
        ("p,port", "NATS server port", cxxopts::value<uint16_t>())
        ("i,input-subject", "Input NATS subject (repeatable for multiple inputs; "
                             "replaces any config-file input_subjects entirely if given)",
                             cxxopts::value<std::vector<std::string>>())
        ("f,format", "Binary format (msgpack|cbor|flexbuffers|zera|ion|bson|beve|arrow)", cxxopts::value<std::string>())
        ("output-format", "Republish format for matched rows, decoupled from --format "
                           "(msgpack|cbor|flexbuffers|zera|ion|bson|beve) - required when "
                           "--format=arrow (arrow is read-only), must equal --format otherwise",
                           cxxopts::value<std::string>())
        ("engine", "Matching engine (atree|betree|pstree)", cxxopts::value<std::string>())
        ("output-prefix", "Output subject prefix", cxxopts::value<std::string>())
        ("queue-group", "Input queue group for load balancing", cxxopts::value<std::string>())
        ("input-columnar", "Treat input as pg_zerialize-style columnar batches (see README) - "
                            "not supported with format=bson")
        ("input-stream", "JetStream stream name for input; enables the durable-consumer "
                          "(loss-proof) input mode instead of plain queue-group subscribe",
                          cxxopts::value<std::string>())
        ("consumer-durable-name", "Durable JetStream consumer name, shared across every "
                                   "instance (required with --input-stream)",
                                   cxxopts::value<std::string>())
        ("consumer-deliver-subject", "Fixed push-delivery subject shared by every instance "
                                      "(required with --input-stream - never leave unset)",
                                      cxxopts::value<std::string>())
        ("consumer-deliver-group", "Queue group on the deliver subject, for load "
                                    "distribution across instances (JetStream analog of "
                                    "--queue-group)", cxxopts::value<std::string>())
        ("consumer-max-ack-pending", "Max unacked messages in flight to this consumer "
                                      "(flow control)", cxxopts::value<uint64_t>())
        ("consumer-ack-wait", "Ack wait timeout in seconds before redelivery",
                               cxxopts::value<uint32_t>())
        ("input-stream-storage", "JetStream input stream storage backend: file (default, "
                                  "real durability) or memory (throughput-isolation only, "
                                  "loses everything on nats-server restart)",
                                  cxxopts::value<std::string>())
        ("subscribe-subject", "Subscription request subject", cxxopts::value<std::string>())
        ("unsubscribe-subject", "Unsubscription request subject", cxxopts::value<std::string>())
        ("stats-request-subject", "On-demand stats request subject", cxxopts::value<std::string>())
        ("list-subscriptions-subject", "On-demand subscription-listing request subject", cxxopts::value<std::string>())
        ("lease-bucket", "NATS KV lease bucket name", cxxopts::value<std::string>())
        ("lease-ttl", "Lease TTL in seconds", cxxopts::value<uint32_t>())
        ("lease-check-interval", "Lease reconciliation interval in seconds", cxxopts::value<uint32_t>())
        ("jetstream-replicas", "Replicas (1-5) for the JetStream buckets and streams the sidecar creates", cxxopts::value<uint32_t>())
        ("registry-bucket", "NATS KV subscription-id registry bucket name", cxxopts::value<std::string>())
        ("attr", "Attribute as name:type (repeatable)", cxxopts::value<std::vector<std::string>>())
        ("workers", "Worker thread count (0 = auto)", cxxopts::value<unsigned int>())
        ("pin-io-core", "CPU core to pin the io_context thread to (unset = unpinned)", cxxopts::value<unsigned int>())
        ("input-queue-max-messages", "Maximum queued input messages", cxxopts::value<std::size_t>())
        ("input-queue-max-bytes", "Maximum queued input bytes", cxxopts::value<std::size_t>())
        ("publish-max-inflight", "Maximum in-flight publication tasks", cxxopts::value<std::size_t>())
        ("publish-backpressure-timeout-ms", "NATS publish backpressure timeout", cxxopts::value<uint32_t>())
        ("publish-chunk-bytes", "Max bytes buffered before flushing a partial publish write", cxxopts::value<std::size_t>())
        ("publish-max-inflight-bytes", "Max aggregate bytes reserved across all in-flight publish tasks", cxxopts::value<std::size_t>())
        ("output-stream-enabled", "Enable durable JetStream output for js-mode-input-sourced matches", cxxopts::value<bool>())
        ("output-updates-prefix", "Subject prefix for the durable/updates output channel (default: <output-prefix>.updates)", cxxopts::value<std::string>())
        ("output-stream-name", "JetStream stream name backing the durable output channel", cxxopts::value<std::string>())
        ("output-stream-storage", "Durable output stream storage (file|memory)", cxxopts::value<std::string>())
        ("output-stream-max-age", "Durable output stream max age in seconds", cxxopts::value<uint32_t>())
        ("output-stream-max-bytes", "Durable output stream max bytes", cxxopts::value<uint64_t>())
        ("tls-cert", "TLS certificate path", cxxopts::value<std::string>())
        ("tls-key", "TLS key path", cxxopts::value<std::string>())
        ("tls-ca", "TLS CA certificate path", cxxopts::value<std::string>())
        ("stats-interval", "Stats log interval in seconds", cxxopts::value<int>())
        ("log-level", "Log level (debug|info|warn|error)", cxxopts::value<std::string>())
        ("stats-format", "Stats log format (text|json|both)", cxxopts::value<std::string>())
        ("health-port", "HTTP health endpoint port (/healthz, /stats); 0 = off", cxxopts::value<int>())
        ("health-address", "HTTP health endpoint address (default 0.0.0.0)", cxxopts::value<std::string>())
        ("health-disconnect-grace", "Seconds NATS may be disconnected before /healthz reports 503", cxxopts::value<int>())
        ("generate-schema", "Infer attributes from a sample binary file", cxxopts::value<std::string>())
        ("v,verbose", "Enable debug logging")
        ("h,help", "Print help");

    return options;
}

std::optional<std::string> apply_cli_overrides(config& cfg, const cxxopts::ParseResult& result) {
    // Single-value input overrides only make sense against the legacy
    // single-connection shape - reject them outright when the config file
    // already defines a 'connections' list, since there's no way to know
    // which named connection a bare flag like --input-stream should target.
    static constexpr const char* legacy_input_flags[] = {
        "input-subject", "queue-group", "input-columnar", "input-stream", "input-stream-storage",
        "consumer-durable-name", "consumer-deliver-subject", "consumer-deliver-group",
        "consumer-max-ack-pending", "consumer-ack-wait"
    };
    if (!cfg.connections.empty()) {
        for (const auto* flag : legacy_input_flags) {
            if (result.count(flag)) {
                return fmt::format(
                    "--{} cannot be used together with a config file 'connections' list "
                    "(ambiguous which connection it targets) - edit the config file instead",
                    flag);
            }
        }
    }

    if (result.count("address"))              cfg.nats_address = result["address"].as<std::string>();
    if (result.count("port"))                 cfg.nats_port = result["port"].as<uint16_t>();
    if (result.count("server"))               cfg.nats_servers = result["server"].as<std::vector<std::string>>();
    if (result.count("input-subject"))        cfg.input_subjects = result["input-subject"].as<std::vector<std::string>>();
    if (result.count("output-prefix"))        cfg.output_prefix = result["output-prefix"].as<std::string>();
    if (result.count("queue-group"))          cfg.input_queue_group = result["queue-group"].as<std::string>();
    if (result.count("input-columnar"))       cfg.input_columnar = true;
    if (result.count("input-stream"))              cfg.input_stream = result["input-stream"].as<std::string>();
    if (result.count("input-stream-storage"))      cfg.input_stream_storage = result["input-stream-storage"].as<std::string>();
    if (result.count("consumer-durable-name"))     cfg.consumer_durable_name = result["consumer-durable-name"].as<std::string>();
    if (result.count("consumer-deliver-subject"))  cfg.consumer_deliver_subject = result["consumer-deliver-subject"].as<std::string>();
    if (result.count("consumer-deliver-group"))    cfg.consumer_deliver_group = result["consumer-deliver-group"].as<std::string>();
    if (result.count("consumer-max-ack-pending"))  cfg.consumer_max_ack_pending = result["consumer-max-ack-pending"].as<uint64_t>();
    if (result.count("consumer-ack-wait"))         cfg.consumer_ack_wait_seconds = result["consumer-ack-wait"].as<uint32_t>();
    if (result.count("subscribe-subject"))    cfg.subscribe_subject = result["subscribe-subject"].as<std::string>();
    if (result.count("unsubscribe-subject"))  cfg.unsubscribe_subject = result["unsubscribe-subject"].as<std::string>();
    if (result.count("stats-request-subject")) cfg.stats_request_subject = result["stats-request-subject"].as<std::string>();
    if (result.count("list-subscriptions-subject")) cfg.list_subscriptions_subject = result["list-subscriptions-subject"].as<std::string>();
    if (result.count("lease-bucket"))         cfg.lease_bucket = result["lease-bucket"].as<std::string>();
    if (result.count("lease-ttl"))            cfg.lease_ttl_seconds = result["lease-ttl"].as<uint32_t>();
    if (result.count("lease-check-interval")) cfg.lease_check_interval_seconds = result["lease-check-interval"].as<uint32_t>();
    if (result.count("jetstream-replicas"))   cfg.jetstream_replicas = result["jetstream-replicas"].as<uint32_t>();
    if (result.count("registry-bucket"))      cfg.registry_bucket = result["registry-bucket"].as<std::string>();
    if (result.count("workers"))              cfg.worker_threads = result["workers"].as<unsigned int>();
    if (result.count("pin-io-core"))          cfg.pin_io_core = result["pin-io-core"].as<unsigned int>();
    if (result.count("input-queue-max-messages")) cfg.input_queue_max_messages = result["input-queue-max-messages"].as<std::size_t>();
    if (result.count("input-queue-max-bytes")) cfg.input_queue_max_bytes = result["input-queue-max-bytes"].as<std::size_t>();
    if (result.count("publish-max-inflight")) cfg.publish_max_inflight = result["publish-max-inflight"].as<std::size_t>();
    if (result.count("publish-backpressure-timeout-ms")) cfg.publish_backpressure_timeout_ms = result["publish-backpressure-timeout-ms"].as<uint32_t>();
    if (result.count("publish-chunk-bytes")) cfg.publish_chunk_bytes = result["publish-chunk-bytes"].as<std::size_t>();
    if (result.count("publish-max-inflight-bytes")) cfg.publish_max_inflight_bytes = result["publish-max-inflight-bytes"].as<std::size_t>();
    if (result.count("output-stream-enabled")) cfg.output_stream_enabled = result["output-stream-enabled"].as<bool>();
    if (result.count("output-updates-prefix")) cfg.output_updates_prefix = result["output-updates-prefix"].as<std::string>();
    if (result.count("output-stream-name"))    cfg.output_stream_name = result["output-stream-name"].as<std::string>();
    if (result.count("output-stream-storage")) cfg.output_stream_storage = result["output-stream-storage"].as<std::string>();
    if (result.count("output-stream-max-age")) cfg.output_stream_max_age_seconds = result["output-stream-max-age"].as<uint32_t>();
    if (result.count("output-stream-max-bytes")) cfg.output_stream_max_bytes = result["output-stream-max-bytes"].as<uint64_t>();
    if (result.count("tls-cert"))             cfg.tls_cert = result["tls-cert"].as<std::string>();
    if (result.count("tls-key"))              cfg.tls_key = result["tls-key"].as<std::string>();
    if (result.count("tls-ca"))               cfg.tls_ca = result["tls-ca"].as<std::string>();
    if (result.count("stats-interval"))       cfg.stats_interval_seconds = result["stats-interval"].as<int>();
    if (result.count("log-level"))            cfg.log_level = result["log-level"].as<std::string>();
    if (result.count("stats-format"))         cfg.stats_format = result["stats-format"].as<std::string>();
    if (result.count("health-port"))          cfg.health_port = result["health-port"].as<int>();
    if (result.count("health-address"))       cfg.health_address = result["health-address"].as<std::string>();
    if (result.count("health-disconnect-grace"))
        cfg.health_disconnect_grace_seconds = result["health-disconnect-grace"].as<int>();
    if (result.count("verbose"))              cfg.log_level = "debug";

    if (result.count("format")) {
        auto fmt_opt = parse_format(result["format"].as<std::string>());
        if (!fmt_opt) {
            return fmt::format("Invalid format: {}", result["format"].as<std::string>());
        }
        cfg.format = *fmt_opt;
    }

    if (result.count("output-format")) {
        auto fmt_opt = parse_format(result["output-format"].as<std::string>());
        if (!fmt_opt) {
            return fmt::format("Invalid output-format: {}", result["output-format"].as<std::string>());
        }
        cfg.output_format = *fmt_opt;
    }

    if (result.count("engine")) {
        auto eng_opt = parse_engine_type(result["engine"].as<std::string>());
        if (!eng_opt) {
            return fmt::format("Invalid engine: {}", result["engine"].as<std::string>());
        }
        cfg.engine = *eng_opt;
    }

    // Parse --attr name:type pairs (appended to any YAML-defined attributes)
    if (result.count("attr")) {
        for (const auto& raw : result["attr"].as<std::vector<std::string>>()) {
            auto colon = raw.find(':');
            if (colon == std::string::npos) {
                return fmt::format("Invalid --attr '{}': expected name:type", raw);
            }
            auto name = raw.substr(0, colon);
            auto type_str = raw.substr(colon + 1);
            auto type = parse_attribute_type(type_str);
            if (!type) {
                return fmt::format("Invalid attribute type '{}' in --attr '{}'", type_str, raw);
            }
            cfg.attributes.push_back({std::move(name), *type});
        }
    }

    return std::nullopt;
}

namespace {

// For error messages only - parse_format() is the authoritative string<->enum
// mapping used everywhere else; this just needs to name a value back to the
// user, not round-trip.
const char* binary_format_name(binary_format f) {
    switch (f) {
        case binary_format::msgpack:     return "msgpack";
        case binary_format::cbor:        return "cbor";
        case binary_format::flexbuffers: return "flexbuffers";
        case binary_format::zera:        return "zera";
        case binary_format::ion:         return "ion";
        case binary_format::bson:        return "bson";
        case binary_format::beve:        return "beve";
        case binary_format::arrow:       return "arrow";
    }
    return "?";
}

std::vector<std::string_view> subject_tokens(std::string_view subject) {
    std::vector<std::string_view> tokens;
    for (std::size_t start = 0;;) {
        const auto dot = subject.find('.', start);
        tokens.push_back(subject.substr(start, dot - start));
        if (dot == std::string_view::npos) return tokens;
        start = dot + 1;
    }
}

// Whether something can be published to `prefix` + ".<id>": no wildcards, whitespace or empty tokens.
bool publishable_prefix(std::string_view prefix) {
    if (prefix.find_first_of(" \t\r\n") != std::string_view::npos) return false;
    for (auto token : subject_tokens(prefix)) {
        if (token.empty() || token == "*" || token == ">") return false;
    }
    return true;
}

// Whether the subscription subject `input` receives "<prefix>.<id>" for some numeric id.
bool input_receives_output(std::string_view input, std::string_view prefix) {
    const auto in = subject_tokens(input);
    const auto out = subject_tokens(prefix); // the id token follows these
    for (std::size_t i = 0; i < in.size(); ++i) {
        if (in[i] == ">") return i <= out.size();
        if (i > out.size()) return false;
        if (in[i] == "*") continue;
        if (i < out.size() ? in[i] != out[i]
                           : in[i].empty() ||
                             in[i].find_first_not_of("0123456789") != std::string_view::npos) {
            return false;
        }
    }
    return in.size() == out.size() + 1;
}

} // namespace

std::optional<std::string> finalize_and_validate_config(config& cfg) {
    auto conns = cfg.effective_connections();

    std::size_t total_subjects = 0;
    for (const auto& c : conns) total_subjects += c.subjects.size();

    // Default output_prefix to the single input subject if still empty and
    // unambiguous; with more than one input subject total there's no sane
    // default.
    if (cfg.output_prefix.empty() && total_subjects == 1) {
        for (const auto& c : conns) {
            if (!c.subjects.empty()) { cfg.output_prefix = c.subjects.front(); break; }
        }
    }

    if (conns.empty() || total_subjects == 0) {
        return "at least one input subject is required (via config file's "
               "'connections'/'input_subjects', or --input-subject)";
    }
    if (cfg.output_prefix.empty()) {
        std::vector<std::string> all_subjects;
        for (const auto& c : conns) {
            all_subjects.insert(all_subjects.end(), c.subjects.begin(), c.subjects.end());
        }
        return fmt::format(
            "output_prefix is required when more than one input subject is configured "
            "(got {} input subjects: {}) - there is no unambiguous default to pick among them",
            total_subjects, fmt::join(all_subjects, ", "));
    }
    // Default output_updates_prefix from the now-resolved output_prefix - same "compute once at
    // startup, never re-derived" treatment output_prefix itself gets above. Harmless to compute
    // even when output_stream_enabled is false (config.hpp's own comment: only read when true).
    if (cfg.output_updates_prefix.empty()) {
        cfg.output_updates_prefix = cfg.output_prefix + ".updates";
    }

    // Output must be publishable, and must not come back as input: a matched message would be
    // matched and republished again without end.
    std::vector<std::pair<const char*, std::string>> outputs{{"output_prefix", cfg.output_prefix}};
    if (cfg.output_stream_enabled) {
        outputs.emplace_back("output_updates_prefix", cfg.output_updates_prefix);
    }
    for (const auto& [setting, prefix] : outputs) {
        if (!publishable_prefix(prefix)) {
            return fmt::format(
                "{} '{}' is not a subject that can be published to (no wildcards, spaces or empty "
                "tokens); it defaults to the input subject, so set it explicitly when that is a "
                "wildcard", setting, prefix);
        }
        for (const auto& c : conns) {
            for (const auto& subject : c.subjects) {
                if (input_receives_output(subject, prefix)) {
                    return fmt::format(
                        "connection '{}': input subject '{}' also receives the output subjects "
                        "'{}.<id>' ({}), so matched messages would be processed again in a loop - "
                        "use an output prefix outside the input subjects",
                        c.name, subject, prefix, setting);
                }
            }
        }
    }

    if (cfg.attributes.empty()) {
        return "At least one attribute is required (via config file or --attr)";
    }
    // decimal_scale is required (config.hpp's own attribute_type comment) whenever type ==
    // decimal - the ONE canonical scale every value reaching this attribute gets rescaled to
    // (see pstree/pst_dynamic.hpp's AttrSchema::decimalScale) - and meaningless, so rejected,
    // for every other type. Engine compatibility (decimal is pstree-only) is deliberately NOT
    // validated here - matching_engine.cpp's own build_atree()/build_betree() already reject it
    // lazily, at engine-construction time, the same pattern this project already uses for the
    // REVERSE restriction (string_list/integer_list rejected for pstree, not validated here
    // either) - not a startup-time check for consistency with that existing precedent.
    std::unordered_set<std::string_view> attribute_names;
    for (const auto& attr : cfg.attributes) {
        if (!attribute_names.insert(attr.name).second) {
            return fmt::format("attribute '{}' is defined more than once (--attr adds to the config "
                               "file's attributes, it doesn't replace them)", attr.name);
        }
        if (attr.type == attribute_type::decimal && !attr.decimal_scale) {
            return fmt::format(
                "attribute '{}': decimal_scale is required for type 'decimal' "
                "(not currently settable via --attr - use a config file)", attr.name);
        }
        if (attr.type != attribute_type::decimal && attr.decimal_scale) {
            return fmt::format(
                "attribute '{}': decimal_scale is only meaningful for type 'decimal'", attr.name);
        }
    }
    if (cfg.lease_ttl_seconds == 0 || cfg.lease_check_interval_seconds == 0 ||
        cfg.input_queue_max_messages == 0 ||
        cfg.input_queue_max_bytes == 0 || cfg.publish_max_inflight == 0 ||
        cfg.publish_backpressure_timeout_ms == 0 || cfg.publish_chunk_bytes == 0 ||
        cfg.publish_max_inflight_bytes == 0) {
        return "Lease TTL and all queue/publication limits must be greater than zero";
    }
    if (cfg.stats_interval_seconds < 1) {
        return fmt::format("stats_interval_seconds must be at least 1 (got {})",
                           cfg.stats_interval_seconds);
    }
    if (cfg.health_port < 0 || cfg.health_port > 65535) {
        return fmt::format("health_port must be between 0 (off) and 65535 (got {})",
                           cfg.health_port);
    }
    if (cfg.health_port != 0) {
        asio::error_code ec;
        (void)asio::ip::make_address(cfg.health_address, ec);
        if (ec) {
            return fmt::format("health_address '{}' is not an IP address", cfg.health_address);
        }
    }
    if (cfg.health_disconnect_grace_seconds < 0) {
        return fmt::format("health_disconnect_grace_seconds must not be negative (got {})",
                           cfg.health_disconnect_grace_seconds);
    }
    if (cfg.jetstream_replicas < 1 || cfg.jetstream_replicas > 5) {
        // JetStream's own limit: a stream has 1 to 5 replicas.
        return fmt::format("jetstream_replicas must be between 1 and 5 (got {})",
                           cfg.jetstream_replicas);
    }
    if (cfg.output_stream_enabled &&
        (cfg.output_stream_max_age_seconds == 0 || cfg.output_stream_max_bytes == 0)) {
        return "output_stream_max_age_seconds and output_stream_max_bytes must be greater than "
               "zero when output_stream_enabled is true";
    }

    // Per-connection JetStream durable-consumer validation:
    // consumer_durable_name and consumer_deliver_subject are both required,
    // not defaulted. In particular, an unset deliver_subject would make
    // nats_asio generate a random per-connection inbox - each instance would
    // silently rebind the shared durable consumer to a different target,
    // breaking multi-instance load distribution without any error. Fail
    // loudly here instead.
    for (const auto& c : conns) {
        if (!c.jetstream()) continue;
        if (c.consumer_durable_name.empty()) {
            return fmt::format("connection '{}': consumer_durable_name is required in js mode", c.name);
        }
        if (c.consumer_deliver_subject.empty()) {
            return fmt::format(
                "connection '{}': consumer_deliver_subject is required in js mode "
                "(it must be a fixed value shared by every instance - never left "
                "unset, which would silently break multi-instance load distribution)",
                c.name);
        }
        if (c.consumer_max_ack_pending == 0) {
            return fmt::format("connection '{}': consumer_max_ack_pending must be greater than zero", c.name);
        }
        if (c.consumer_ack_wait_seconds == 0) {
            return fmt::format("connection '{}': consumer_ack_wait_seconds must be greater than zero", c.name);
        }
        if (c.stream_storage != "file" && c.stream_storage != "memory") {
            return fmt::format("connection '{}': stream_storage must be 'file' or 'memory'", c.name);
        }
    }

    // Columnar batching materializes a root-level array internally
    // (zerialize::expand_columnar) - BSON's wire format cannot round-trip a
    // root-level array (a document and an array are byte-identical on the
    // wire; only a *parent* element's header records which one a value is,
    // and the root has no parent), so this combination is rejected outright
    // rather than silently misinterpreting BSON columnar traffic.
    for (const auto& c : conns) {
        if (c.columnar && cfg.format == binary_format::bson) {
            return fmt::format(
                "connection '{}': columnar batching is not supported with format=bson", c.name);
        }
    }

    // Arrow is read-only and columnar-only (see binary_format::arrow's and
    // config::output_format's own comments): it has no row-mode reader at
    // all (event_bridge.cpp rejects it outright there) and no single-row
    // encoder (a one-row RecordBatch is almost all fixed overhead, the same
    // reason pg_arrow's own rows_to_arrow() has no per-row counterpart) -
    // every connection must be columnar, and output_format must resolve to a
    // different, non-arrow format. Checked as "any non-columnar connection"
    // rather than "no columnar connection", the inverse of the bson check
    // above, since format is process-wide but columnar is per-connection.
    if (cfg.format == binary_format::arrow) {
        for (const auto& c : conns) {
            if (!c.columnar) {
                return fmt::format(
                    "connection '{}': format=arrow requires every connection to set "
                    "columnar: true (Arrow has no row-mode reader)", c.name);
            }
        }
        // Unset output_format defaults to msgpack rather than erroring - format=arrow is
        // now config::format's own default, so a zero-config columnar deployment needs a
        // concrete republish encoder without being forced to state one explicitly.
        if (!cfg.output_format) {
            cfg.output_format = binary_format::msgpack;
        }
        if (*cfg.output_format == binary_format::arrow) {
            return "output_format cannot be arrow (Arrow is read-only - has no encoder)";
        }
    } else if (cfg.output_format && *cfg.output_format != cfg.format) {
        // v1 scope: cross-format translation among the non-arrow formats
        // isn't built yet - see config::output_format's own comment.
        return fmt::format(
            "output_format ({}) must equal format ({}) unless format=arrow "
            "(cross-format translation among non-arrow formats is not yet supported)",
            binary_format_name(*cfg.output_format), binary_format_name(cfg.format));
    }

    // Cross-connection uniqueness: a collision in any of these would either
    // silently merge two unrelated durable consumers onto the same stream,
    // or double-enqueue the same message into matching.
    std::unordered_map<std::string, std::string> seen_streams, seen_durables, seen_delivers;
    std::unordered_map<std::string, std::string> seen_subjects;
    for (const auto& c : conns) {
        if (c.jetstream()) {
            if (!c.stream.empty()) {
                auto [it, inserted] = seen_streams.emplace(c.stream, c.name);
                if (!inserted) {
                    return fmt::format("connections '{}' and '{}' both use stream '{}'",
                                        it->second, c.name, c.stream);
                }
            }
            {
                auto [it, inserted] = seen_durables.emplace(c.consumer_durable_name, c.name);
                if (!inserted) {
                    return fmt::format(
                        "connections '{}' and '{}' both use consumer_durable_name '{}'",
                        it->second, c.name, c.consumer_durable_name);
                }
            }
            {
                auto [it, inserted] = seen_delivers.emplace(c.consumer_deliver_subject, c.name);
                if (!inserted) {
                    return fmt::format(
                        "connections '{}' and '{}' both use consumer_deliver_subject '{}'",
                        it->second, c.name, c.consumer_deliver_subject);
                }
            }
        }
        for (const auto& subject : c.subjects) {
            auto [it, inserted] = seen_subjects.emplace(subject, c.name);
            if (!inserted) {
                return fmt::format("connections '{}' and '{}' both subscribe to subject '{}'",
                                    it->second, c.name, subject);
            }
        }
    }

    return std::nullopt;
}

unsigned int effective_worker_count(const config& cfg) {
    unsigned int workers = cfg.worker_threads > 0
        ? cfg.worker_threads
        : std::thread::hardware_concurrency();
    return workers == 0 ? 1 : workers;
}

} // namespace sidecar

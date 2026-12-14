#pragma once

#include <string>
#include <vector>
#include <cstdint>
#include <optional>

namespace sidecar {

// Matches atree::AttributeType, plus `decimal` - pstree-only (native DECIMAL32/64/128/256
// support backed by pstree::Int256, see matching_engine.hpp's event_sink::with_decimal and
// pstree/pst_dynamic.hpp's ValueType::kDecimal); a-tree/be-tree have no native decimal
// representation and reject it, the same lazy-per-expression pattern already used for
// pstree rejecting string_list/integer_list, not new startup-time validation.
enum class attribute_type {
    boolean,
    integer,
    float_val,
    string,
    string_list,
    integer_list,
    decimal
};

struct attribute_def {
    std::string name;
    attribute_type type;
    // Required (validated in finalize_and_validate_config) when type == decimal, rejected if
    // set for any other type. The ONE canonical scale every value reaching this attribute -
    // event or subscription literal - gets rescaled to before it becomes a pstree::Value; see
    // pstree/pst_dynamic.hpp's AttrSchema::decimalScale for why this lives once per attribute
    // rather than once per value.
    std::optional<std::int32_t> decimal_scale;
};

// Supported binary serialization formats. `arrow` is read-only: valid as a
// connection's input `format`, never valid as `config::output_format` - see
// that field's own comment for why (Arrow has no sensible single-row
// encoder), and finalize_and_validate_config() for the rejection.
enum class binary_format {
    msgpack,
    cbor,
    flexbuffers,
    zera,
    ion,
    bson,
    beve,
    arrow
};

// Boolean-expression matching engine backing subscription_manager.
enum class engine_type {
    atree,
    betree,
    pstree
};

// One independent input source: a named group of subjects, feeding either a
// plain core-NATS queue-group subscribe ("core") or a durable JetStream
// consumer ("js", the default - the loss-proof mode). A process can run any
// number of these simultaneously, each choosing its own mode/subjects, all
// funneling into the same shared matching tree and output_prefix (see
// config::output_prefix) - "connections" is purely an input-side concept,
// not a separate NATS TCP connection or a separate output namespace.
struct input_connection {
    // Required, non-empty, unique among connections. Used in logs and to
    // scope stream/durable/deliver_subject collision checks.
    std::string name;

    // "js" (default) or "core".
    std::string mode = "js";

    std::vector<std::string> subjects;

    // core mode only: optional load-balancing group.
    std::string queue_group;

    // Treat every message on this connection as a pg_zerialize-style
    // columnar batch ({"col1":[v,v,...],"col2":[v,v,...]}, one message = N
    // rows) instead of a single scalar-attribute row - see
    // event_bridge.hpp's deserialize_and_match_columnar(). Orthogonal to
    // mode (js/core). Not supported when config::format is
    // binary_format::bson (rejected at startup - see
    // finalize_and_validate_config()).
    bool columnar = false;

    // js mode only - same semantics as the legacy flat fields below.
    // consumer_durable_name and consumer_deliver_subject are both required;
    // deliver_subject in particular must be an explicit, fixed value shared
    // by every instance, never left to auto-generate (nats_asio generates a
    // random per-connection inbox if unset, which would silently break
    // multi-instance load distribution rather than error out).
    std::string stream;
    std::string consumer_durable_name;
    std::string consumer_deliver_subject;
    std::string consumer_deliver_group;   // JetStream analog of queue_group
    uint64_t consumer_max_ack_pending = 1000;
    uint32_t consumer_ack_wait_seconds = 30;
    // "file" (default, real durability) or "memory" (throughput-isolation
    // tool only - loses everything on nats-server restart/crash).
    std::string stream_storage = "file";

    bool jetstream() const { return mode == "js"; }
};

struct config {
    // NATS connection
    std::string nats_address = "127.0.0.1";
    uint16_t nats_port = 4222;
    // NATS cluster members to connect to and fail over between ("host[:port]",
    // "nats://host:port", ...). When non-empty it replaces nats_address/nats_port. Either way,
    // further cluster members the server advertises are discovered and used for failover too.
    std::vector<std::string> nats_servers;
    std::string tls_cert;
    std::string tls_key;
    std::string tls_ca;

    // Multiple independent input connections (mixed js/core mode), the
    // current, preferred way to configure input. When non-empty,
    // effective_connections() below returns this list verbatim and every
    // legacy flat field below is ignored (load_config() rejects a config
    // file that sets both, to avoid ambiguous merge semantics).
    std::vector<input_connection> connections;

    // --- Legacy single-connection fields (deprecated but still functional) ---
    // Only ever consumed via effective_connections() below, never read
    // directly by sidecar_engine/worker_pool - kept for config-file/CLI
    // back-compat with the pre-multi-connection single-input-source shape.
    std::vector<std::string> input_subjects;
    std::string input_queue_group;  // optional load-balancing across sidecars
    bool input_columnar = false;    // see input_connection::columnar
    std::string input_stream;
    std::string consumer_durable_name;
    std::string consumer_deliver_subject;
    std::string consumer_deliver_group;   // JetStream analog of input_queue_group
    uint64_t consumer_max_ack_pending = 1000;
    uint32_t consumer_ack_wait_seconds = 30;
    std::string input_stream_storage = "file";

    // Defaults to arrow - the production shape (columnar batches straight
    // from pg_arrow's rows_to_arrow()). This REQUIRES every connection to
    // set columnar: true (see finalize_and_validate_config()); a plain
    // row-mode deployment must set format explicitly to one of the other 7
    // values instead.
    binary_format format = binary_format::arrow;

    // Republish format for matched rows, decoupled from the input `format`
    // above. Unset defaults to msgpack when format == binary_format::arrow
    // (Arrow has no sensible single-row encoder - a one-row RecordBatch is
    // almost all fixed overhead, the same reason pg_arrow's own
    // rows_to_arrow() has no single-row counterpart - so *some* concrete
    // encoder must be picked, and msgpack is it unless overridden). For
    // every other input format, unset instead means "same as `format`" -
    // zero behavior change for every config that doesn't set this. Either
    // way, process-wide, not per-connection, matching `format` itself.
    //
    // For non-arrow formats, if set at all it must equal `format` - full
    // cross-format translation among the non-arrow formats is deliberately
    // not built yet (see finalize_and_validate_config()). Only meaningful
    // for columnar connections - row mode has no re-encode step to decouple
    // (see event_bridge.cpp's row-mode dispatch, which rejects
    // binary_format::arrow outright).
    std::optional<binary_format> output_format;

    // Output - matched messages published to <output_prefix>.<BE-ID>,
    // shared by every input connection (a client's boolean expression
    // matches a message regardless of which connection it arrived on).
    // Defaults to the single input subject if there is exactly one across
    // all connections; must be set explicitly otherwise, since there is no
    // unambiguous default to pick among them.
    std::string output_prefix;

    // Subscription management - clients send requests here
    std::string subscribe_subject = "sidecar.subscribe";
    std::string unsubscribe_subject = "sidecar.unsubscribe";

    // On-demand stats query (request/reply) - complements the periodic
    // stats_interval_seconds log line with an ask-anytime alternative. Reply
    // is the same JSON build_stats_json() produces for "stats_json:".
    std::string stats_request_subject = "sidecar.stats";

    // On-demand subscription listing (request/reply) - the one control-plane gap stats_request_
    // subject doesn't cover (active_count() is a count, not a list). Reply is
    // {id, expression, lease_holder_count} per active subscription (deliberately not the raw
    // lease-holder client ids - see sidecar.cpp's on_list_subscriptions_request() for why),
    // optionally filtered to one client_id, paginated via offset/limit - see the README's own
    // "List subscriptions" section for the full request/response shape.
    std::string list_subscriptions_subject = "sidecar.list_subscriptions";

    // Soft-state leases via NATS KV
    std::string lease_bucket = "sidecar-leases";
    uint32_t lease_ttl_seconds = 3600;
    uint32_t lease_check_interval_seconds = 60;

    // Subscription-id registry via NATS KV (subscription_registry) - the
    // authoritative expression -> id mapping shared by every sidecar
    // instance, replacing client-supplied subscribe-request ids. Entries are
    // permanent (no TTL), so there is no check-interval field to go with it.
    std::string registry_bucket = "sidecar-subscriptions";

    // JetStream replicas for every bucket and stream the sidecar creates (lease and registry
    // buckets, input and output streams); see jetstream_replicas.hpp. 1 suits a single server;
    // in a JetStream cluster, 3 lets the sidecar's state survive losing a server. Applies only
    // when creating them: an existing one keeps its count (a warning names the difference).
    uint32_t jetstream_replicas = 1;

    // Boolean-expression attribute schema
    std::vector<attribute_def> attributes;

    // Matching engine backing subscription_manager - pstree is the fastest
    // of the three at essentially every tested workload shape (see
    // README.md's pstree performance investigation), and the default here.
    engine_type engine = engine_type::pstree;

    // Operational
    int stats_interval_seconds = 10;
    std::string log_level = "info";
    // "text" (default, unchanged) | "json" | "both" - see sidecar_engine::stats_loop() and
    // build_stats_json() (worker_pool.hpp). The JSON line uses a distinct "stats_json:" prefix
    // (never "stats:") so it can't collide with any existing `grep 'stats:'`-based tooling.
    std::string stats_format = "text";

    // HTTP health endpoint (health_server.hpp): GET /healthz and /stats. 0 = off. Listens on
    // health_address - all interfaces by default, since an orchestrator probes from outside.
    // /healthz turns 503 once NATS has been disconnected (or not yet connected) for longer than
    // health_disconnect_grace_seconds.
    int health_port = 0;
    std::string health_address = "0.0.0.0";
    int health_disconnect_grace_seconds = 10;

    // Worker threads for parallel message processing (0 = hardware_concurrency)
    unsigned int worker_threads = 0;

    // CPU core to pin the io_context thread (NATS I/O + publish coroutines,
    // see main.cpp's single-threaded ioc) to, via pthread_setaffinity_np -
    // std::nullopt (default) leaves it unpinned, floating like any other
    // thread. Experimental knob for isolating whether worker threads
    // preempting the io thread (rather than server-side delivery rate) is
    // what causes it to fall behind under load - see the nats-server
    // slow-consumer investigation this was added for.
    std::optional<unsigned int> pin_io_core;

    // Bounded input queue. Newest messages are dropped when either limit is hit.
    std::size_t input_queue_max_messages = 10000;
    std::size_t input_queue_max_bytes = 64ULL * 1024 * 1024;

    // Bounded detached publication work and NATS write backpressure timeout.
    std::size_t publish_max_inflight = 1024;
    uint32_t publish_backpressure_timeout_ms = 5000;

    // Max bytes worker_pool accumulates before flushing a partial publish
    // wire buffer (see worker_pool.cpp's publish coroutine) - bounds peak
    // PER-TASK memory to this regardless of how many subscriptions a
    // message's rows collectively match (a real bug found 2026-08-29: an
    // unbounded combined buffer, one full payload copy per match, hit 3GB+
    // RSS per instance under a high-fan-out workload).
    std::size_t publish_chunk_bytes = 4ULL * 1024 * 1024;

    // Max AGGREGATE bytes reserved across every currently in-flight publish
    // task at once (an upfront estimate per task, released when it
    // completes) - publish_max_inflight alone only bounds task *count*, and
    // publish_chunk_bytes alone only bounds one task's own buffer, so up to
    // publish_max_inflight * publish_chunk_bytes could still accumulate
    // (observed climbing toward multiple GB/instance, a real near-miss found
    // 2026-08-29 right after the chunking fix above). Same
    // "count AND bytes" pattern input_queue_max_messages/
    // input_queue_max_bytes already use.
    std::size_t publish_max_inflight_bytes = 64ULL * 1024 * 1024;

    // Durable JetStream output, for matched rows that arrived via a `mode: js` input connection
    // (see input_connection::jetstream()) - source-routed alongside the always-on core/flush
    // output above, NOT a replacement for it and NOT implied by input js-mode alone (a deployment
    // may already use js-mode input purely for ingestion durability, unrelated to this feature -
    // the two stay decoupled). Off by default: zero behavior change, zero new NATS/JetStream
    // traffic, for any deployment that doesn't opt in. See worker_pool.cpp's routing logic
    // (queued_message::js_msg already tells it which input connection a row came from) and
    // sidecar.cpp's ensure_output_stream() for how this gets provisioned.
    bool output_stream_enabled = false;

    // Subject prefix for the durable/updates channel, parallel to output_prefix (which keeps its
    // existing meaning: the always-on core/flush channel). Empty (the default) means
    // "<output_prefix>.updates", computed once at startup by finalize_and_validate_config() -
    // only meaningful, and only read, when output_stream_enabled is true.
    std::string output_updates_prefix;

    std::string output_stream_name = "sidecar-output";
    // "file" (default, real durability) or "memory" (throughput-isolation tool only - loses
    // everything on nats-server restart/crash) - same convention as input_connection::
    // stream_storage.
    std::string output_stream_storage = "file";
    // Bounded catch-up window (age) and hard safety cap (bytes) - deliberately `retention:
    // "limits"` (age/byte-bound, ack-independent), NOT `"workqueue"` like the input stream: the
    // output-updates stream has an unbounded number of independent per-client consumers each
    // replaying the same messages on their own schedule, and workqueue retention deletes a
    // message once ANY one of them acks it - which would silently break catch-up for every other
    // client still behind. See ensure_output_stream()'s own comment in sidecar.cpp.
    uint32_t output_stream_max_age_seconds = 3600;
    uint64_t output_stream_max_bytes = 1ULL * 1024 * 1024 * 1024;

    // Returns `connections` verbatim if non-empty; otherwise synthesizes
    // exactly one connection (name "default", mode "js" if input_stream is
    // set else "core") from the legacy flat fields above, reproducing the
    // pre-multi-connection single-input-source behavior exactly. This is
    // the only place the legacy flat fields should be read after config
    // construction - sidecar_engine, worker_pool, and cli.cpp's validation
    // all call this instead of touching the flat fields directly.
    std::vector<input_connection> effective_connections() const;
};

// Parse config from YAML file. Throws on error.
config load_config(const std::string& path);

// Parse binary_format from string. Returns nullopt if invalid.
std::optional<binary_format> parse_format(const std::string& s);

// Parse engine_type from string ("atree" | "betree"). Returns nullopt if invalid.
std::optional<engine_type> parse_engine_type(const std::string& s);

// Parse attribute_type from string. Returns nullopt if invalid.
std::optional<attribute_type> parse_attribute_type(const std::string& s);

} // namespace sidecar

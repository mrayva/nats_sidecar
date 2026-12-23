#include "cli.hpp"
#include "config.hpp"
#include "health_server.hpp"
#include "schema_generator.hpp"
#include "sidecar.hpp"
#include "tls_config.hpp"
#include <nats_asio/nats_asio.hpp>
#include <asio/io_context.hpp>
#include <asio/signal_set.hpp>
#include <asio/detached.hpp>
#include <asio/use_awaitable.hpp>
#include <cxxopts.hpp>
#include <fmt/ranges.h>
#include <spdlog/spdlog.h>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <cstring>
#include <exception>
#include <iostream>
#include <memory>
#include <pthread.h>
#include <sched.h>

namespace {

// Schema generation mode — no config or NATS required.
int run_generate_schema(const cxxopts::ParseResult& result) {
    auto path = result["generate-schema"].as<std::string>();
    std::string fmt_str = result.count("format")
        ? result["format"].as<std::string>() : "msgpack";
    auto fmt = sidecar::parse_format(fmt_str);
    if (!fmt) {
        std::cerr << "error: invalid format '" << fmt_str << "'\n";
        return 1;
    }
    try {
        sidecar::generate_schema(path, *fmt);
    } catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << "\n";
        return 1;
    }
    return 0;
}

void set_log_level(const std::string& level) {
    if (level == "debug")      spdlog::set_level(spdlog::level::debug);
    else if (level == "warn")  spdlog::set_level(spdlog::level::warn);
    else if (level == "error") spdlog::set_level(spdlog::level::err);
    else                       spdlog::set_level(spdlog::level::info);
}

void log_startup_banner(spdlog::logger& console, const sidecar::config& cfg) {
    console.info("nats_sidecar starting");
    if (cfg.nats_servers.empty()) {
        console.info("  server: {}:{}", cfg.nats_address, cfg.nats_port);
    } else {
        console.info("  servers: {}", fmt::join(cfg.nats_servers, ", "));
    }
    console.info("  input:  {} (format={})", fmt::join(cfg.input_subjects, ", "), static_cast<int>(cfg.format));
    const char* engine_name = "betree";
    switch (cfg.engine) {
        case sidecar::engine_type::atree:  engine_name = "atree"; break;
        case sidecar::engine_type::betree: engine_name = "betree"; break;
        case sidecar::engine_type::pstree: engine_name = "pstree"; break;
    }
    console.info("  engine: {}", engine_name);
    console.info("  output: {}.<ID>", cfg.output_prefix);
    console.info("  attributes: {}", cfg.attributes.size());
    console.info("  worker threads: {}", sidecar::effective_worker_count(cfg));
    console.info("  lease bucket: {} (TTL={}s)", cfg.lease_bucket, cfg.lease_ttl_seconds);
    console.info("  JetStream replicas: {}", cfg.jetstream_replicas);
    if (cfg.health_port != 0) {
        console.info("  health endpoint: http://{}:{}/healthz (503 after {}s without NATS)",
                     cfg.health_address, cfg.health_port, cfg.health_disconnect_grace_seconds);
    }
    console.info("  input queue: {} messages / {} bytes",
                 cfg.input_queue_max_messages, cfg.input_queue_max_bytes);
    console.info("  publication tasks: {} max in-flight",
                 cfg.publish_max_inflight);
}

// Pins the calling thread (this process's main thread, which runs ioc.run()
// below) to a specific CPU core, so it can't be preempted/migrated by the
// worker_pool's own matching threads competing for the same cores. Logs and
// continues on failure (e.g. requesting a core past the machine's own
// count) rather than treating it as fatal - it's a performance experiment
// knob, not a correctness requirement.
void pin_current_thread_to_core(unsigned int core, spdlog::logger& console) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core, &cpuset);
    int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpuset), &cpuset);
    if (rc != 0) {
        console.warn("Failed to pin io_context thread to core {}: {}", core, std::strerror(rc));
    } else {
        console.info("Pinned io_context thread to core {}", core);
    }
}

// Builds the NATS connection, starts the sidecar engine once connected, runs
// the event loop, then drains publications and the connection on shutdown.
int run_engine(const sidecar::config& cfg, std::shared_ptr<spdlog::logger> console) {
    if (cfg.pin_io_core) {
        pin_current_thread_to_core(*cfg.pin_io_core, *console);
    }

    // Single-threaded io_context (NATS I/O + publish coroutines)
    asio::io_context ioc(1);

    // Graceful shutdown
    asio::signal_set signals(ioc, SIGINT, SIGTERM);
    bool shutdown_requested = false;
    signals.async_wait([&](auto, auto) {
        shutdown_requested = true;
        console->info("Shutting down...");
        ioc.stop();
    });

    // Build the sidecar engine
    // The NATS connection state, reported with the stats; fed by the callbacks below.
    auto nats_link = std::make_shared<sidecar::nats_link_status>();
    std::shared_ptr<sidecar::sidecar_engine> engine;
    try {
        engine = std::make_shared<sidecar::sidecar_engine>(ioc, cfg, console, nats_link);
    } catch (const sidecar::matching_engine_error& e) {
        console->error("Failed to initialize sidecar engine: {}", e.what());
        return 1;
    } catch (const std::exception& e) {
        console->error("Failed to initialize sidecar engine: {}", e.what());
        return 1;
    }

    // Build NATS connect config
    nats_asio::connect_config nats_cfg;
    if (cfg.nats_servers.empty()) {
        nats_cfg.address = cfg.nats_address;
        nats_cfg.port = cfg.nats_port;
    } else {
        nats_cfg.servers = cfg.nats_servers; // nats_asio fails over between these
    }

    // TLS: the options are file paths; make_ssl_config reads them. (They used to be passed to
    // nats_asio as if they were the PEM contents, so TLS could never work, and TLS was only
    // enabled when a client certificate was given.)
    std::optional<nats_asio::ssl_config> ssl_conf;
    try {
        ssl_conf = sidecar::make_ssl_config(cfg);
    } catch (const sidecar::tls_config_error& e) {
        console->error("{}", e.what());
        return 1;
    }

    // Callbacks
    auto on_connected = [engine, console, nats_link](nats_asio::iconnection& c) -> asio::awaitable<void> {
        console->info("Connected to NATS at {}", c.connected_server());
        nats_link->connected(c.connected_server());
        engine->on_connected();
        co_return;
    };

    auto on_disconnected = [console, nats_link](nats_asio::iconnection& /*c*/) -> asio::awaitable<void> {
        console->warn("Disconnected from NATS");
        nats_link->disconnected();
        co_return;
    };

    auto on_error = [console, nats_link](nats_asio::iconnection& /*c*/, std::string_view err) -> asio::awaitable<void> {
        console->error("NATS connection error: {}", err);
        nats_link->error(err);
        co_return;
    };

    // Started before connecting: it answers while NATS can't (/healthz 503 once the wait for
    // NATS outlasts the grace period).
    std::shared_ptr<sidecar::health_server> health;
    if (cfg.health_port != 0) {
        try {
            health = std::make_shared<sidecar::health_server>(
                ioc, cfg.health_address, static_cast<uint16_t>(cfg.health_port),
                sidecar::health_settings{std::chrono::seconds(cfg.health_disconnect_grace_seconds)},
                nats_link, [engine] { return engine->current_stats_json(); }, console);
        } catch (const std::system_error& e) {
            console->error("Cannot listen on {}:{} for the health endpoint: {}",
                           cfg.health_address, cfg.health_port, e.what());
            return 1;
        }
        health->start();
        console->info("Health endpoint listening on {}:{}", cfg.health_address, health->port());
    }

    auto conn = nats_asio::create_connection(
        ioc, on_connected, on_disconnected, on_error, ssl_conf);

    conn->start(nats_cfg);

    // Start engine once connected
    asio::co_spawn(ioc,
        [engine, c = conn]() mutable -> asio::awaitable<void> {
            asio::steady_timer timer(co_await asio::this_coro::executor);
            while (!c->is_connected()) {
                timer.expires_after(std::chrono::milliseconds(100));
                co_await timer.async_wait(asio::use_awaitable);
            }
            co_await engine->start(c);
        },
        [console, &ioc](std::exception_ptr error) {
            // Without this an exception would vanish, leaving a process that is up, reports
            // healthy and matches nothing.
            if (!error) return;
            try {
                std::rethrow_exception(error);
            } catch (const std::exception& e) {
                console->error("Sidecar engine failed to start: {}", e.what());
            } catch (...) {
                console->error("Sidecar engine failed to start: unknown error");
            }
            ioc.stop();
        }
    );

    // Run the event loop (single thread)
    ioc.run();
    // Only a signal is a normal way out; the engine stops the loop itself when it refuses to
    // start. Exit non-zero then, so a supervisor restarting on failure does restart it.
    const bool failed = !shutdown_requested;

    // Shutdown ordering:
    // 1. Stop taking input and requests.
    engine->stop_intake();
    if (health) health->stop();

    // 2. Let the workers finish the queue while this loop publishes: with it stopped, a deep queue
    //    would fill the publish limits and the rest of its messages would be dropped.
    // 3. Wait for every accepted publication.
    // 4. Drain NATS writes and close the connection deterministically.
    ioc.restart();
    asio::co_spawn(ioc,
        [engine, c = conn, console, &ioc]() -> asio::awaitable<void> {
            if (!co_await engine->drain_workers(std::chrono::seconds(30))) {
                console->warn("Timed out waiting for queued messages to be processed");
            }
            if (!co_await engine->wait_for_publications(std::chrono::seconds(30))) {
                console->warn("Timed out waiting for publication tasks to finish");
            }
            auto status = co_await c->drain(std::chrono::seconds(30));
            if (status.failed()) {
                console->warn("NATS connection drain failed: {}", status.error());
            }
            ioc.stop();
        },
        asio::detached
    );
    ioc.run();

    console->info("nats_sidecar stopped");
    return failed ? 1 : 0;
}

} // namespace

int main(int argc, char* argv[]) {
    auto options = sidecar::build_cli_options();
    cxxopts::ParseResult result;
    try {
        result = options.parse(argc, argv);
    } catch (const cxxopts::exceptions::exception& e) {
        std::cerr << "nats_sidecar: " << e.what() << " (see --help)" << std::endl;
        return 1;
    }

    if (result.count("help")) {
        std::cout << options.help() << std::endl;
        return 0;
    }

    if (result.count("generate-schema")) {
        return run_generate_schema(result);
    }

    auto console = spdlog::stdout_color_mt("sidecar");

    // Load config from YAML if provided, otherwise start from defaults
    sidecar::config cfg;
    if (result.count("config")) {
        try {
            cfg = sidecar::load_config(result["config"].as<std::string>());
        } catch (const std::exception& e) {
            console->error("Failed to load config: {}", e.what());
            return 1;
        }
    }

    // CLI overrides (applied on top of YAML or defaults)
    if (auto err = sidecar::apply_cli_overrides(cfg, result)) {
        console->error("{}", *err);
        return 1;
    }
    if (auto err = sidecar::finalize_and_validate_config(cfg)) {
        console->error("{}", *err);
        return 1;
    }

    set_log_level(cfg.log_level);
    log_startup_banner(*console, cfg);

    return run_engine(cfg, console);
}

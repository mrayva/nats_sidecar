// Measures lease_manager's KV costs against a real NATS server: persisting N leases, one
// reconcile pass over them (one kv_get per lease, sequential), a restart's restore_leases(), and
// the same N kv_gets issued concurrently - the ceiling for pipelining without a protocol change.
// Uses its own bucket (default "lease_bench") and deletes it at the end.
//
// usage: lease_reconcile_bench <N> [host=127.0.0.1] [port=4222] [bucket=lease_bench]

#include "lease_manager.hpp"
#include "subscription_manager.hpp"

#include <nats_asio/nats_asio.hpp>
#include <spdlog/sinks/null_sink.h>
#include <spdlog/spdlog.h>

#include <asio.hpp>
#include <chrono>
#include <cstdio>
#include <string>

namespace sidecar {
struct lease_manager_test_access {
    static asio::awaitable<void> reconcile_once(lease_manager& lm) { return lm.reconcile_once(); }
    static std::size_t tracked(const lease_manager& lm) { return lm.m_leases.size(); }
};
} // namespace sidecar

namespace {

using clock_type = std::chrono::steady_clock;

double ms_since(clock_type::time_point t0) {
    return std::chrono::duration<double, std::milli>(clock_type::now() - t0).count();
}

auto null_log() {
    return std::make_shared<spdlog::logger>("bench", std::make_shared<spdlog::sinks::null_sink_mt>());
}

std::vector<sidecar::attribute_def> attrs() { return {{"temperature", sidecar::attribute_type::float_val}}; }

asio::awaitable<void> run(asio::io_context& ioc, nats_asio::iconnection_sptr conn, std::size_t n,
                          std::string bucket) {
    asio::steady_timer t(ioc);
    while (!conn->is_connected()) {
        t.expires_after(std::chrono::milliseconds(20));
        co_await t.async_wait(asio::use_awaitable);
    }

    sidecar::subscription_manager sub_mgr(attrs(), "bench.output", null_log());
    sidecar::lease_manager lm(ioc, conn, sub_mgr, bucket, 3600, 3600, null_log());
    if (!co_await lm.start()) {
        std::printf("lease_manager start failed\n");
        co_return;
    }

    auto t0 = clock_type::now();
    for (std::size_t i = 0; i < n; ++i) {
        std::string expr = "temperature > " + std::to_string(i) + ".5";
        auto id = sub_mgr.subscribe(expr, "bench");
        if (!co_await lm.persist_lease(id, expr, "bench")) {
            std::printf("persist failed at %zu\n", i);
            co_return;
        }
    }
    double persist_ms = ms_since(t0);
    std::printf("N=%zu persist_total_ms=%.1f per_lease_us=%.1f\n", n, persist_ms, persist_ms * 1000 / n);

    for (int r = 0; r < 3; ++r) {
        t0 = clock_type::now();
        co_await sidecar::lease_manager_test_access::reconcile_once(lm);
        double ms = ms_since(t0);
        std::printf("N=%zu reconcile_pass_ms=%.1f per_lease_us=%.1f tracked=%zu\n", n, ms, ms * 1000 / n,
                    sidecar::lease_manager_test_access::tracked(lm));
    }

    // A restarted sidecar: fresh manager, restore every lease from KV.
    {
        sidecar::subscription_manager sub2(attrs(), "bench.output", null_log());
        sidecar::lease_manager lm2(ioc, conn, sub2, bucket, 3600, 3600, null_log());
        t0 = clock_type::now();
        bool ok = co_await lm2.start();
        double ms = ms_since(t0);
        std::printf("N=%zu restart_restore_ms=%.1f ok=%d restored=%zu\n", n, ms, ok ? 1 : 0, sub2.active_count());
        lm2.stop();
    }

    // Same N gets, all in flight at once.
    {
        std::vector<std::string> keys;
        for (std::size_t i = 0; i < n; ++i) keys.push_back(std::to_string(i + 1) + ".bench");
        std::size_t remaining = n, found = 0;
        asio::steady_timer done(ioc, clock_type::time_point::max());
        t0 = clock_type::now();
        for (const auto& k : keys) {
            asio::co_spawn(ioc,
                [&, k]() -> asio::awaitable<void> {
                    auto e_result = co_await conn->kv_get(bucket, k, std::chrono::seconds(30));
                    auto& [e, st] = e_result;
                    if (!st.failed()) ++found;
                    if (--remaining == 0) done.cancel();
                },
                asio::detached);
        }
        std::error_code ec;
        co_await done.async_wait(asio::redirect_error(asio::use_awaitable, ec));
        double ms = ms_since(t0);
        std::printf("N=%zu concurrent_gets_ms=%.1f per_lease_us=%.1f found=%zu\n", n, ms, ms * 1000 / n, found);
    }

    lm.stop();
    std::string del = "$JS.API.STREAM.DELETE.KV_" + bucket;
    co_await conn->request(del, std::span<const char>(), std::chrono::seconds(5));
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr, "usage: %s <N> [host] [port] [bucket]\n", argv[0]);
        return 2;
    }
    std::size_t n = std::stoul(argv[1]);
    nats_asio::connect_config cfg;
    cfg.address = argc > 2 ? argv[2] : "127.0.0.1";
    cfg.port = argc > 3 ? static_cast<uint16_t>(std::stoi(argv[3])) : 4222;
    std::string bucket = argc > 4 ? argv[4] : "lease_bench";

    asio::io_context ioc(1);
    auto noop = [](nats_asio::iconnection&) -> asio::awaitable<void> { co_return; };
    auto on_err = [](nats_asio::iconnection&, std::string_view e) -> asio::awaitable<void> {
        std::fprintf(stderr, "nats error: %.*s\n", static_cast<int>(e.size()), e.data());
        co_return;
    };
    auto conn = nats_asio::create_connection(ioc, noop, noop, on_err, std::nullopt);
    conn->start(cfg);
    asio::co_spawn(ioc, run(ioc, conn, n, bucket), [&](std::exception_ptr ep) {
        if (ep) {
            try { std::rethrow_exception(ep); } catch (const std::exception& e) { std::fprintf(stderr, "error: %s\n", e.what()); }
        }
        conn->stop();
        ioc.stop();
    });
    ioc.run();
    return 0;
}

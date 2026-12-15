// Reload-latency benchmark: how much does a bulk subscription load (or removal) stall matching?
//
// subscription_manager keeps ONE live matching engine behind a writer-priority shared mutex:
// worker threads hold a shared lock across each message's match (worker_pool.cpp's worker_loop()
// acquires it once per message, i.e. per columnar batch of rows), and every subscribe()/
// restore()/remove_lease() takes the exclusive lock for its own single insert or remove (the
// *_batch() forms for a whole chunk). A bulk load is therefore many short exclusive holds, not
// one long one - this benchmark measures what that actually costs both sides, using the real
// subscription_manager and the real engine:
//
//   - match side: per-message latency (lock wait + populate + search of every row in the batch)
//     seen by W worker threads matching continuously;
//   - writer side: per-call latency of restore()/remove_lease() - or of one restore_batch()/
//     remove_lease_batch() chunk with --write-batch - (lock wait + mutation), which is what the
//     single ASIO thread would see while doing a reload.
//
// Phases (worker latency is tagged with the phase it STARTED in):
//   base      K base subscriptions, no writer               - baseline at the small tree size
//   load      writer restore()s R more subscriptions        - the reload
//   steady    K+R subscriptions, no writer                  - baseline at the large tree size
//   remove    writer remove_lease()s the R                  - the reverse
//
// Compare `load` against BOTH `base` and `steady` (the tree grows during the load, so matching
// itself gets slower independently of any locking). The workload is deliberately realistic-
// selectivity (each subscription is pinned to one of S symbols), unlike matching_engine_bench's
// ~27%-selectivity stress workload, so a message's match takes microseconds, as in production,
// and lock effects aren't hidden under milliseconds of matching.
//
// Usage: reload_latency_bench [--engine pstree|atree|betree] [--base K] [--reload R]
//                             [--workers W] [--batch B] [--symbols S] [--phase-seconds T]
//                             [--idle-us U] [--max-writer-seconds M] [--write-batch N]
//                             [--log-stdout]
// --write-batch: apply N writes per lock hold via restore_batch()/remove_lease_batch(), yielding
// between chunks (lease_manager's kWriteChunk path). Default 1 = one restore()/remove_lease()
// per subscription.
// --idle-us: each worker spins U microseconds between messages (models workers that aren't
// saturated - real ones block on the input queue between messages). Default 0 = saturated.
// --max-writer-seconds: the load/remove phases stop after M seconds even if incomplete (the
// reported call count then shows how far the writer got) - a starved writer would otherwise
// never finish.
// --log-stdout logs through a real stdout sink like main.cpp does (subscription_manager logs one
// info line per new/removed subscription WHILE holding the exclusive lock), to include that cost;
// redirect stdout to a file or /dev/null. Default: a null sink.

#include "config.hpp"
#include "matching_engine.hpp"
#include "subscription_manager.hpp"

#include <spdlog/sinks/null_sink.h>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <thread>
#include <vector>

using sidecar::attribute_def;
using sidecar::attribute_type;
using sidecar::engine_type;
using clock_type = std::chrono::steady_clock;

namespace {

enum phase : int { kBase = 0, kLoad, kSteady, kRemove, kPhaseCount, kDone = kPhaseCount };
constexpr const char* kPhaseNames[kPhaseCount] = {"base", "load", "steady", "remove"};

struct options {
    engine_type engine = engine_type::pstree;
    std::size_t base = 10000;
    std::size_t reload = 100000;
    unsigned workers = 4;
    std::size_t batch = 100;
    std::size_t symbols = 2000;
    double phase_seconds = 3.0;
    double idle_us = 0.0;
    double max_writer_seconds = 30.0;
    std::size_t write_batch = 1;
    bool log_stdout = false;
};

std::vector<attribute_def> bench_schema() {
    return {
        {"trade_price",  attribute_type::float_val, std::nullopt},
        {"trade_volume", attribute_type::integer, std::nullopt},
        {"symbol",       attribute_type::string, std::nullopt},
        {"active",       attribute_type::boolean, std::nullopt},
    };
}

std::string symbol_name(std::size_t i) { return "S" + std::to_string(i); }

// Distinct expressions: subscription_manager dedups identical ones (a lease-only change, no tree
// mutation), which would understate the reload's real cost. The serial number in the volume
// bound makes each one unique without changing its selectivity meaningfully.
std::vector<std::string> generate_subscriptions(std::size_t count, std::size_t symbols,
                                                std::size_t serial_base, unsigned seed) {
    std::mt19937 rng(seed);
    std::uniform_int_distribution<std::size_t> sym(0, symbols - 1);
    std::uniform_real_distribution<double> price(0.0, 1000.0);
    std::uniform_int_distribution<int> kind(0, 2);
    std::vector<std::string> out;
    out.reserve(count);
    char buf[160];
    for (std::size_t i = 0; i < count; ++i) {
        const auto serial = static_cast<long long>(serial_base + i);
        switch (kind(rng)) {
            case 0:
                std::snprintf(buf, sizeof(buf), "symbol = \"%s\" and trade_volume < %lld",
                              symbol_name(sym(rng)).c_str(), 1000000 + serial);
                break;
            case 1:
                std::snprintf(buf, sizeof(buf),
                              "symbol = \"%s\" and trade_price > %.2f and trade_volume < %lld",
                              symbol_name(sym(rng)).c_str(), price(rng), 1000000 + serial);
                break;
            default:
                std::snprintf(buf, sizeof(buf),
                              "symbol = \"%s\" and active and trade_volume < %lld",
                              symbol_name(sym(rng)).c_str(), 1000000 + serial);
                break;
        }
        out.emplace_back(buf);
    }
    return out;
}

struct row {
    double price;
    std::int64_t volume;
    std::string symbol;
    bool active;
};

std::vector<row> generate_rows(std::size_t count, std::size_t symbols, unsigned seed) {
    std::mt19937 rng(seed);
    std::uniform_int_distribution<std::size_t> sym(0, symbols - 1);
    std::uniform_real_distribution<double> price(0.0, 1000.0);
    std::uniform_int_distribution<std::int64_t> volume(0, 100000);
    std::bernoulli_distribution active(0.5);
    std::vector<row> out;
    out.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        out.push_back({price(rng), volume(rng), symbol_name(sym(rng)), active(rng)});
    }
    return out;
}

void populate(sidecar::event_sink& sink, const row& r) {
    sink.with_float("trade_price", r.price);
    sink.with_integer("trade_volume", r.volume);
    sink.with_string("symbol", r.symbol);
    sink.with_boolean("active", r.active);
}

// Nanosecond samples per phase, one set per thread (merged after the run - no sharing while
// measuring).
using samples = std::array<std::vector<std::uint64_t>, kPhaseCount>;

std::uint64_t to_ns(clock_type::duration d) {
    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(d).count();
    return static_cast<std::uint64_t>(ns);
}

struct summary {
    std::size_t n = 0;
    double p50 = 0, p99 = 0, p999 = 0, max = 0, mean = 0;  // microseconds
};

summary summarize(std::vector<std::uint64_t>& v) {
    summary s;
    s.n = v.size();
    if (v.empty()) return s;
    std::sort(v.begin(), v.end());
    auto at = [&](double q) {
        const auto idx = static_cast<std::size_t>(q * static_cast<double>(v.size() - 1));
        return v[idx] / 1000.0;
    };
    double total = 0;
    for (auto x : v) total += x;
    s.p50 = at(0.50);
    s.p99 = at(0.99);
    s.p999 = at(0.999);
    s.max = v.back() / 1000.0;
    s.mean = total / static_cast<double>(v.size()) / 1000.0;
    return s;
}

void worker(const sidecar::subscription_manager& mgr, const std::vector<row>& rows,
            std::size_t batch, double idle_us, std::size_t offset,
            const std::atomic<int>& phase_now, const std::atomic<std::int64_t>& backoff_after,
            samples& out, std::uint64_t& matches) {
    std::size_t next = offset % rows.size();
    for (;;) {
        const int ph = phase_now.load(std::memory_order_acquire);
        if (ph == kDone) return;
        // Writer cap reached: stop taking the lock so a starved writer's in-flight call can
        // finish (see --max-writer-seconds).
        const auto backoff = backoff_after.load(std::memory_order_acquire);
        if (backoff != 0 && clock_type::now().time_since_epoch().count() >= backoff) {
            std::this_thread::yield();
            continue;
        }
        const auto t0 = clock_type::now();
        {
            auto tree = mgr.acquire_tree();
            const bool reuse = tree->reuses_events();
            std::unique_ptr<sidecar::event_sink> sink = tree->make_event();
            for (std::size_t i = 0; i < batch; ++i) {
                if (!reuse && i > 0) sink = tree->make_event();
                populate(*sink, rows[next]);
                matches += tree->search(*sink).size();
                if (++next == rows.size()) next = 0;
            }
        }
        const auto t1 = clock_type::now();
        out[ph].push_back(to_ns(t1 - t0));
        if (idle_us > 0) {
            const auto until = t1 + std::chrono::duration_cast<clock_type::duration>(
                                        std::chrono::duration<double, std::micro>(idle_us));
            while (clock_type::now() < until) {
            }
        }
    }
}

bool parse(int argc, char** argv, options& o) {
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        auto need = [&](const char* name) -> const char* {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "%s needs a value\n", name);
                return nullptr;
            }
            return argv[++i];
        };
        const char* v = nullptr;
        if (a == "--log-stdout") { o.log_stdout = true; continue; }
        if (!(v = need(a.c_str()))) return false;
        if (a == "--engine") {
            const std::string e = v;
            if (e == "pstree") o.engine = engine_type::pstree;
            else if (e == "atree") o.engine = engine_type::atree;
            else if (e == "betree") o.engine = engine_type::betree;
            else { std::fprintf(stderr, "unknown engine %s\n", v); return false; }
        } else if (a == "--base") o.base = std::stoul(v);
        else if (a == "--reload") o.reload = std::stoul(v);
        else if (a == "--workers") o.workers = static_cast<unsigned>(std::stoul(v));
        else if (a == "--batch") o.batch = std::stoul(v);
        else if (a == "--symbols") o.symbols = std::stoul(v);
        else if (a == "--phase-seconds") o.phase_seconds = std::stod(v);
        else if (a == "--idle-us") o.idle_us = std::stod(v);
        else if (a == "--max-writer-seconds") o.max_writer_seconds = std::stod(v);
        else if (a == "--write-batch") o.write_batch = std::stoul(v);
        else { std::fprintf(stderr, "unknown option %s\n", a.c_str()); return false; }
    }
    return o.batch > 0 && o.symbols > 0 && o.write_batch > 0;  // workers 0: writer cost alone, no contention
}

}  // namespace

int main(int argc, char** argv) {
    options o;
    if (!parse(argc, argv, o)) return 2;

    std::shared_ptr<spdlog::logger> log;
    if (o.log_stdout) {
        log = spdlog::stdout_color_mt("sidecar");
    } else {
        log = std::make_shared<spdlog::logger>("bench", std::make_shared<spdlog::sinks::null_sink_mt>());
    }

    const auto base_exprs = generate_subscriptions(o.base, o.symbols, 0, 42);
    const auto reload_exprs = generate_subscriptions(o.reload, o.symbols, o.base, 43);
    const auto rows = generate_rows(50000, o.symbols, 7);

    sidecar::subscription_manager mgr(bench_schema(), "out", log, o.engine);
    for (std::size_t i = 0; i < base_exprs.size(); ++i) mgr.restore(i + 1, base_exprs[i], "base");

    std::atomic<int> phase_now{kBase};
    std::atomic<std::int64_t> backoff_after{0};  // steady_clock ticks; 0 = no cap active
    std::vector<samples> worker_samples(o.workers);
    std::vector<std::uint64_t> worker_matches(o.workers, 0);
    std::vector<std::thread> threads;
    for (unsigned w = 0; w < o.workers; ++w) {
        threads.emplace_back(worker, std::cref(mgr), std::cref(rows), o.batch, o.idle_us,
                             w * (rows.size() / o.workers), std::cref(phase_now), std::cref(backoff_after),
                             std::ref(worker_samples[w]), std::ref(worker_matches[w]));
    }

    std::array<double, kPhaseCount> phase_secs{};
    samples writer;
    const auto timed_phase = [&](int ph) {
        phase_now.store(ph, std::memory_order_release);
        const auto t0 = clock_type::now();
        std::this_thread::sleep_for(std::chrono::duration<double>(o.phase_seconds));
        phase_secs[ph] = std::chrono::duration<double>(clock_type::now() - t0).count();
    };

    timed_phase(kBase);

    // The single writer (the ASIO thread's role in the real sidecar), capped at
    // max_writer_seconds per phase. call(begin, end) applies items [begin, end) in one call;
    // returns how many items completed.
    const auto writer_phase = [&](int ph, std::size_t count, auto&& call) {
        phase_now.store(ph, std::memory_order_release);
        const auto t0 = clock_type::now();
        const auto deadline = t0 + std::chrono::duration_cast<clock_type::duration>(
                                       std::chrono::duration<double>(o.max_writer_seconds));
        backoff_after.store(deadline.time_since_epoch().count(), std::memory_order_release);
        std::size_t done = 0;
        while (done < count) {
            const auto c0 = clock_type::now();
            if (c0 >= deadline) break;
            const std::size_t end = std::min(done + o.write_batch, count);
            call(done, end);
            writer[ph].push_back(to_ns(clock_type::now() - c0));
            done = end;
            // lease_manager yields to the I/O loop between chunks; let waiting workers in.
            if (o.write_batch > 1) std::this_thread::yield();
        }
        backoff_after.store(0, std::memory_order_release);
        phase_secs[ph] = std::chrono::duration<double>(clock_type::now() - t0).count();
        return done;
    };

    std::vector<sidecar::restore_request> restores;
    std::vector<sidecar::lease_ref> removals;
    restores.reserve(reload_exprs.size());
    removals.reserve(reload_exprs.size());
    for (std::size_t i = 0; i < reload_exprs.size(); ++i) {
        restores.push_back({o.base + i + 1, reload_exprs[i], "reload"});
        removals.push_back({o.base + i + 1, "reload"});
    }
    const std::size_t loaded = writer_phase(kLoad, restores.size(), [&](std::size_t b, std::size_t e) {
        if (o.write_batch == 1) {
            mgr.restore(restores[b].subscription_id, restores[b].expression, restores[b].client_id);
        } else {
            mgr.restore_batch(std::span<const sidecar::restore_request>(restores).subspan(b, e - b));
        }
    });
    timed_phase(kSteady);
    const std::size_t removed = writer_phase(kRemove, loaded, [&](std::size_t b, std::size_t e) {
        if (o.write_batch == 1) {
            mgr.remove_lease(removals[b].subscription_id, removals[b].client_id);
        } else {
            mgr.remove_lease_batch(std::span<const sidecar::lease_ref>(removals).subspan(b, e - b));
        }
    });

    phase_now.store(kDone, std::memory_order_release);
    for (auto& t : threads) t.join();

    std::uint64_t matches = 0;
    std::size_t messages = 0;
    std::array<std::vector<std::uint64_t>, kPhaseCount> merged;
    for (unsigned w = 0; w < o.workers; ++w) {
        matches += worker_matches[w];
        for (int p = 0; p < kPhaseCount; ++p) {
            merged[p].insert(merged[p].end(), worker_samples[w][p].begin(), worker_samples[w][p].end());
            messages += worker_samples[w][p].size();
        }
    }

    const char* engine = o.engine == engine_type::pstree ? "pstree"
                       : o.engine == engine_type::atree  ? "atree" : "betree";
    // With --log-stdout, stdout carries the log lines (redirect it); results go to stderr.
    std::FILE* outf = o.log_stdout ? stderr : stdout;
    std::fprintf(outf,
                 "engine=%s base=%zu reload=%zu workers=%u batch=%zu write_batch=%zu symbols=%zu log=%s "
                 "hw_threads=%u avg_matches_per_row=%.2f\n",
                 engine, o.base, o.reload, o.workers, o.batch, o.write_batch, o.symbols,
                 o.log_stdout ? "stdout" : "null", std::thread::hardware_concurrency(),
                 messages ? static_cast<double>(matches) / static_cast<double>(messages * o.batch) : 0.0);

    auto emit = [&](const char* label, const summary& s, double secs) {
        std::fprintf(outf, "  %-8s %10zu %9.1f %9.1f %9.1f %10.1f %10.1f %12.0f\n", label, s.n,
                     s.mean, s.p50, s.p99, s.p999, s.max,
                     secs > 0 ? static_cast<double>(s.n) / secs : 0.0);
    };

    std::fprintf(outf, "match latency per message (%zu rows; lock wait + match), microseconds:\n",
                 o.batch);
    std::fprintf(outf, "  %-8s %10s %9s %9s %9s %10s %10s %12s\n", "phase", "messages", "mean",
                 "p50", "p99", "p99.9", "max", "msgs/s");
    for (int p = 0; p < kPhaseCount; ++p) {
        auto s = summarize(merged[p]);
        emit(kPhaseNames[p], s, phase_secs[p]);
    }
    std::fprintf(outf, "writer latency per call (%zu write(s) each; lock wait + mutation), "
                       "microseconds:\n", o.write_batch);
    std::fprintf(outf, "  %-8s %10s %9s %9s %9s %10s %10s %12s\n", "phase", "calls", "mean",
                 "p50", "p99", "p99.9", "max", "calls/s");
    for (int p : {kLoad, kRemove}) {
        auto s = summarize(writer[p]);
        emit(kPhaseNames[p], s, phase_secs[p]);
    }
    std::fprintf(outf, "writer: loaded %zu of %zu in %.2f s, removed %zu of %zu in %.2f s%s\n",
                 loaded, reload_exprs.size(), phase_secs[kLoad], removed, loaded,
                 phase_secs[kRemove],
                 loaded < reload_exprs.size() || removed < loaded
                     ? "  (INCOMPLETE: writer hit --max-writer-seconds)" : "");
    return 0;
}

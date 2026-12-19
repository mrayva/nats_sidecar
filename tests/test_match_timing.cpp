#include "match_timing.hpp"
#include "event_bridge.hpp"
#include "matching_engine.hpp"
#include <gtest/gtest.h>
#include <thread>
#include <vector>

// Sanity checks on the low-level RDTSC/calibration primitives themselves -
// not the full worker_pool pipeline (that's covered end-to-end by the
// pipeline benchmark's own perf-cross-check, done manually, not as an
// automated test).

TEST(match_timing, read_cycles_is_monotonically_increasing) {
    const std::uint64_t a = sidecar::read_cycles();
    // A tiny bit of real work between reads - back-to-back calls with
    // nothing between them can tie on some platforms' clock resolution.
    volatile int spin = 0;
    for (int i = 0; i < 1000; ++i) spin += i;
    const std::uint64_t b = sidecar::read_cycles();
    EXPECT_GT(b, a);
}

TEST(match_timing, cycles_per_microsecond_is_a_plausible_positive_ratio) {
    // Modern x86_64 CPUs run at roughly 1-5 GHz, i.e. 1000-5000 cycles per
    // microsecond. The non-x86 fallback uses steady_clock ticks directly, so
    // this ratio is close to 1 there instead - just check it's positive and
    // finite, not a specific range, to stay portable.
    const double ratio = sidecar::cycles_per_microsecond();
    EXPECT_GT(ratio, 0.0);
}

TEST(match_timing, cycles_per_microsecond_reproduces_a_known_sleep_duration) {
    const std::uint64_t start = sidecar::read_cycles();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const std::uint64_t end = sidecar::read_cycles();

    const double measured_us =
        static_cast<double>(end - start) / sidecar::cycles_per_microsecond();

    // Generous tolerance: this is a sanity check on the primitive's rough
    // accuracy, not a precise timing assertion - scheduler jitter on a
    // loaded CI box can easily add tens of milliseconds to a sleep_for.
    EXPECT_GT(measured_us, 25000.0);
    EXPECT_LT(measured_us, 500000.0);
}

TEST(match_timing, drain_match_timing_reads_and_resets) {
    // Drain any accumulation left over from other tests running on this
    // thread first, so this test's own assertions aren't polluted by them.
    sidecar::drain_match_timing();

    sidecar::record_match_cycles(100);
    sidecar::record_match_cycles(200);

    auto [cycles, count] = sidecar::drain_match_timing();
    EXPECT_EQ(cycles, 300u);
    EXPECT_EQ(count, 2u);

    auto [cycles2, count2] = sidecar::drain_match_timing();
    EXPECT_EQ(cycles2, 0u);
    EXPECT_EQ(count2, 0u);
}

// One call in kMatchTimingSampleInterval is timed: the thread's first, then every 16th. Run on a
// fresh thread so the countdown starts from its initial state.
TEST(match_timing, take_match_timing_sample_times_one_call_in_the_interval) {
    std::vector<std::size_t> timed;
    std::thread([&] {
        for (std::size_t i = 0; i < 10 * sidecar::kMatchTimingSampleInterval; ++i) {
            if (sidecar::take_match_timing_sample()) timed.push_back(i);
        }
    }).join();
    ASSERT_EQ(timed.size(), 10u);
    for (std::size_t k = 0; k < timed.size(); ++k) {
        EXPECT_EQ(timed[k], k * sidecar::kMatchTimingSampleInterval);
    }
}

// search_populated() returns every call's matches but records timing only for the sampled calls.
TEST(match_timing, search_populated_records_only_sampled_calls) {
    std::thread([] {
        auto engine = sidecar::build_matching_engine(
            sidecar::engine_type::pstree, {{"price", sidecar::attribute_type::float_val}});
        engine->insert(7, "price > 1.0");
        auto sink = engine->make_event();
        sidecar::drain_match_timing();
        const std::size_t calls = 2 * sidecar::kMatchTimingSampleInterval + 3;
        for (std::size_t i = 0; i < calls; ++i) {
            sink->with_float("price", 2.0);
            auto ids = sidecar::search_populated(*engine, *sink, nullptr);
            ASSERT_TRUE(ids.has_value());
            EXPECT_EQ(*ids, (std::vector<uint64_t>{7})) << "call " << i;
        }
        auto [cycles, count] = sidecar::drain_match_timing();
        EXPECT_EQ(count, 3u); // calls 0, 16 and 32
        EXPECT_GT(cycles, 0u);
    }).join();
}

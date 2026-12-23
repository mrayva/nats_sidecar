#include "arrow_columnar_rows.hpp"
#include "event_bridge.hpp"
#include "config.hpp"
#include "subscription_manager.hpp"
#include "recording_event_sink.hpp"
#include "pstree_event_sink.hpp"
#include <gtest/gtest.h>
#include <spdlog/spdlog.h>
#include <spdlog/sinks/null_sink.h>
#include <zerialize/zerialize.hpp>
#include <zerialize/protocols/msgpack.hpp>

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <random>
#include <thread>

// ArrowColumnarRows must satisfy zerialize's structural Reader concept for it to plug into the
// generic matching pipeline at all - checked here so a regression fails immediately with a clear
// message instead of a wall of errors deep inside match_columnar_batch/write_value.
static_assert(zerialize::Reader<sidecar::ArrowColumnarRows>,
              "ArrowColumnarRows must satisfy zerialize::Reader");

namespace {

auto make_log() {
    return std::make_shared<spdlog::logger>("test", std::make_shared<spdlog::sinks::null_sink_mt>());
}

bool contains(const std::vector<uint64_t>& ids, uint64_t id) {
    return std::find(ids.begin(), ids.end(), id) != ids.end();
}

// Serializes a schema + already-built arrays into a single-RecordBatch Arrow IPC *stream*
// (MakeStreamWriter, never NewFileWriter - no footer/magic bytes) - the exact shape pg_arrow's
// own rows_to_arrow() produces (confirmed by reading pg_arrow.cpp before writing this).
std::vector<char> build_arrow_ipc_stream(
    const std::vector<std::string>& names,
    const std::vector<std::shared_ptr<arrow::Array>>& arrays) {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    for (std::size_t i = 0; i < names.size(); ++i) {
        fields.push_back(arrow::field(names[i], arrays[i]->type(), /*nullable=*/true));
    }
    auto schema = arrow::schema(fields);
    int64_t num_rows = arrays.empty() ? 0 : arrays[0]->length();
    auto batch = arrow::RecordBatch::Make(schema, num_rows, arrays);

    auto sink = *arrow::io::BufferOutputStream::Create();
    auto writer = *arrow::ipc::MakeStreamWriter(sink, schema);
    EXPECT_TRUE(writer->WriteRecordBatch(*batch).ok());
    EXPECT_TRUE(writer->Close().ok());
    auto buffer = *sink->Finish();
    return std::vector<char>(
        reinterpret_cast<const char*>(buffer->data()),
        reinterpret_cast<const char*>(buffer->data()) + buffer->size());
}

// A schema-only IPC stream with no RecordBatch at all - the documented zero-field-schema edge
// case (ReadNext() returns a null batch even on success; see pg_arrow.cpp's own arrow_to_jsonb()
// and arrow_columnar_rows.hpp's constructor comment for the identical check).
std::vector<char> build_arrow_ipc_stream_no_batch() {
    auto schema = arrow::schema({});
    auto sink = *arrow::io::BufferOutputStream::Create();
    auto writer = *arrow::ipc::MakeStreamWriter(sink, schema);
    EXPECT_TRUE(writer->Close().ok());
    auto buffer = *sink->Finish();
    return std::vector<char>(
        reinterpret_cast<const char*>(buffer->data()),
        reinterpret_cast<const char*>(buffer->data()) + buffer->size());
}

std::shared_ptr<arrow::Array> int64_array(const std::vector<std::optional<int64_t>>& values) {
    arrow::Int64Builder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(*v).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> uint8_array(const std::vector<std::optional<uint8_t>>& values) {
    arrow::UInt8Builder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(*v).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> uint16_array(const std::vector<std::optional<uint16_t>>& values) {
    arrow::UInt16Builder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(*v).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> uint32_array(const std::vector<std::optional<uint32_t>>& values) {
    arrow::UInt32Builder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(*v).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> uint64_array(const std::vector<std::optional<uint64_t>>& values) {
    arrow::UInt64Builder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(*v).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> double_array(const std::vector<std::optional<double>>& values) {
    arrow::DoubleBuilder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(*v).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> bool_array(const std::vector<std::optional<bool>>& values) {
    arrow::BooleanBuilder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(*v).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> string_array(const std::vector<std::optional<std::string>>& values) {
    arrow::StringBuilder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(*v).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> binary_array(const std::vector<std::optional<std::string>>& values) {
    arrow::BinaryBuilder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(*v).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> decimal128_array(
    const std::vector<std::optional<std::string>>& values, int32_t precision, int32_t scale) {
    auto type = arrow::decimal128(precision, scale);
    arrow::Decimal128Builder builder(type);
    for (auto& v : values) {
        if (v) {
            auto dec = arrow::Decimal128::FromString(*v);
            EXPECT_TRUE(dec.ok());
            EXPECT_TRUE(builder.Append(*dec).ok());
        } else {
            EXPECT_TRUE(builder.AppendNull().ok());
        }
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> decimal32_array(
    const std::vector<std::optional<std::string>>& values, int32_t precision, int32_t scale) {
    auto type = arrow::decimal32(precision, scale);
    arrow::Decimal32Builder builder(type);
    for (auto& v : values) {
        if (v) {
            auto dec = arrow::Decimal32::FromString(*v);
            EXPECT_TRUE(dec.ok());
            EXPECT_TRUE(builder.Append(*dec).ok());
        } else {
            EXPECT_TRUE(builder.AppendNull().ok());
        }
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> decimal64_array(
    const std::vector<std::optional<std::string>>& values, int32_t precision, int32_t scale) {
    auto type = arrow::decimal64(precision, scale);
    arrow::Decimal64Builder builder(type);
    for (auto& v : values) {
        if (v) {
            auto dec = arrow::Decimal64::FromString(*v);
            EXPECT_TRUE(dec.ok());
            EXPECT_TRUE(builder.Append(*dec).ok());
        } else {
            EXPECT_TRUE(builder.AppendNull().ok());
        }
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> decimal256_array(
    const std::vector<std::optional<std::string>>& values, int32_t precision, int32_t scale) {
    auto type = arrow::decimal256(precision, scale);
    arrow::Decimal256Builder builder(type);
    for (auto& v : values) {
        if (v) {
            auto dec = arrow::Decimal256::FromString(*v);
            EXPECT_TRUE(dec.ok());
            EXPECT_TRUE(builder.Append(*dec).ok());
        } else {
            EXPECT_TRUE(builder.AppendNull().ok());
        }
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> half_float_array(const std::vector<std::optional<double>>& values) {
    arrow::HalfFloatBuilder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(arrow::util::Float16(*v).bits()).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::shared_ptr<arrow::Array> date32_array(const std::vector<int32_t>& values) {
    arrow::Date32Builder builder;
    for (auto v : values) EXPECT_TRUE(builder.Append(v).ok());
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

std::span<const char> as_span(const std::vector<char>& v) {
    return std::span<const char>(v.data(), v.size());
}

} // namespace

// --- ArrowColumnarRows adapter, tested directly (no matching_engine involved) ---

TEST(arrow_columnar_rows, round_trip_int64_with_nulls) {
    auto stream = build_arrow_ipc_stream({"value"}, {int64_array({42, std::nullopt, -7})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    ASSERT_EQ(rows.size(), 3u);
    ASSERT_TRUE(rows.isMap());
    ASSERT_TRUE(rows.contains("value"));

    std::vector<int64_t> seen;
    std::vector<bool> nulls;
    for (auto& row : rows) {
        auto cell = row["value"];
        nulls.push_back(cell.isNull());
        if (!cell.isNull()) {
            EXPECT_TRUE(cell.isInt());
            seen.push_back(cell.asInt64());
        }
    }
    ASSERT_EQ(seen.size(), 2u);
    EXPECT_EQ(seen[0], 42);
    EXPECT_EQ(seen[1], -7);
    ASSERT_EQ(nulls.size(), 3u);
    EXPECT_FALSE(nulls[0]);
    EXPECT_TRUE(nulls[1]);
    EXPECT_FALSE(nulls[2]);
}

TEST(arrow_columnar_rows, round_trip_double) {
    auto stream = build_arrow_ipc_stream({"price"}, {double_array({3.5, 100.0})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    std::vector<double> seen;
    for (auto& row : rows) {
        auto cell = row["price"];
        EXPECT_TRUE(cell.isFloat());
        seen.push_back(cell.asDouble());
    }
    ASSERT_EQ(seen.size(), 2u);
    EXPECT_DOUBLE_EQ(seen[0], 3.5);
    EXPECT_DOUBLE_EQ(seen[1], 100.0);
}

TEST(arrow_columnar_rows, round_trip_bool) {
    auto stream = build_arrow_ipc_stream({"flag"}, {bool_array({true, false})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    std::vector<bool> seen;
    for (auto& row : rows) {
        auto cell = row["flag"];
        EXPECT_TRUE(cell.isBool());
        seen.push_back(cell.asBool());
    }
    ASSERT_EQ(seen.size(), 2u);
    EXPECT_TRUE(seen[0]);
    EXPECT_FALSE(seen[1]);
}

TEST(arrow_columnar_rows, round_trip_string) {
    auto stream = build_arrow_ipc_stream({"symbol"}, {string_array({std::string("AAPL"), std::string("GOOG")})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    std::vector<std::string> seen;
    for (auto& row : rows) {
        auto cell = row["symbol"];
        EXPECT_TRUE(cell.isString());
        seen.push_back(std::string(cell.asStringView()));
    }
    ASSERT_EQ(seen.size(), 2u);
    EXPECT_EQ(seen[0], "AAPL");
    EXPECT_EQ(seen[1], "GOOG");
}

TEST(arrow_columnar_rows, round_trip_binary_as_string) {
    std::string raw{"\x00\x01\xff", 3};
    auto stream = build_arrow_ipc_stream({"blob"}, {binary_array({raw})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["blob"];
    EXPECT_TRUE(cell.isString());
    EXPECT_EQ(std::string(cell.asStringView()), raw);
}

namespace {
pstree::Int256 int256_from_i64(std::int64_t v) {
    pstree::Int256 r;
    std::uint64_t bits = static_cast<std::uint64_t>(v);
    std::uint64_t fill = (v < 0) ? ~std::uint64_t{0} : std::uint64_t{0};
    r.limb = {bits, fill, fill, fill};
    return r;
}
} // namespace

// Native decimal path (superseded the earlier same-session string mapping - see
// arrow_columnar_rows.hpp's own header comment for why: ordering comparisons against a
// string-typed attribute are a hard parse-time rejection in this grammar, not a merely-
// lexicographic one, so decimal32/64/128 moved onto the same native Int256 path decimal256
// needed anyway). asDecimal(targetScale) at the SAME scale as the column (no rescale needed).
TEST(arrow_columnar_rows, round_trip_decimal128_native) {
    auto stream = build_arrow_ipc_stream({"amount"}, {decimal128_array({std::string("123.45")}, 10, 2)});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["amount"];
    EXPECT_TRUE(cell.isDecimal());
    // isString()/asStringView() ALSO report true/exact-text for a decimal cell now - not the
    // primary matching path (populate_event dispatches on the attribute's declared type, always
    // reaching isDecimal()/asDecimal() directly for a decimal attribute), but the fallback
    // zerialize::write_value() needs to republish a MATCHED row containing a decimal column to a
    // non-arrow output_format at all (see arrow_columnar_rows.hpp's isString() comment).
    EXPECT_TRUE(cell.isString());
    EXPECT_EQ(cell.asStringView(), "123.45");
    EXPECT_EQ(cell.asDecimal(2), int256_from_i64(12345));
}

TEST(arrow_columnar_rows, round_trip_decimal32_native) {
    auto stream = build_arrow_ipc_stream({"amount"}, {decimal32_array({std::string("123.45")}, 9, 2)});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["amount"];
    EXPECT_TRUE(cell.isDecimal());
    EXPECT_EQ(cell.asDecimal(2), int256_from_i64(12345));
}

TEST(arrow_columnar_rows, round_trip_decimal64_native) {
    auto stream = build_arrow_ipc_stream({"amount"}, {decimal64_array({std::string("123456789.12")}, 18, 2)});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["amount"];
    EXPECT_TRUE(cell.isDecimal());
    EXPECT_EQ(cell.asDecimal(2), int256_from_i64(12345678912LL));
}

// Rescale exercised for real: column declares scale 2, we ask for scale 4 (x100) - this is the
// one place arrow::BasicDecimal256::Rescale() actually gets called in these tests, not just the
// "already at the target scale, no-op" path the tests above all take.
TEST(arrow_columnar_rows, decimal_rescale_to_wider_scale) {
    auto stream = build_arrow_ipc_stream({"amount"}, {decimal128_array({std::string("123.45")}, 10, 2)});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["amount"];
    EXPECT_EQ(cell.asDecimal(4), int256_from_i64(1234500));
}

// Negative values through the full widen+rescale pipeline - a real risk spot given Int256's own
// two's-complement sign-extension on widening (BasicDecimal256's own explicit constructors from
// 32/64/128 - confirmed against the installed Arrow headers before relying on them).
TEST(arrow_columnar_rows, decimal_negative_value_native) {
    auto stream = build_arrow_ipc_stream({"amount"}, {decimal128_array({std::string("-42.10")}, 10, 2)});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["amount"];
    EXPECT_EQ(cell.asDecimal(2), int256_from_i64(-4210));
}

// DECIMAL256 specifically - the one width that never had ANY nats_sidecar support before this
// change (not even the earlier string mapping - see arrow_columnar_rows.hpp's is_supported_type,
// which explicitly rejected it). Used directly here (no widening needed, unlike 32/64/128) to
// confirm the DECIMAL256 case of asDecimal()'s own switch, not just its widening constructors.
TEST(arrow_columnar_rows, round_trip_decimal256_native) {
    auto stream = build_arrow_ipc_stream({"amount"}, {decimal256_array({std::string("999999999999999999999.99")}, 50, 2)});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["amount"];
    EXPECT_TRUE(cell.isDecimal());
    // 999999999999999999999.99 * 100 = 99999999999999999999999 - larger than int64_t can hold,
    // so this genuinely exercises the >64-bit range only DECIMAL256 (not 32/64/128) can reach.
    auto raw = arrow::Decimal256::FromString("99999999999999999999999");
    ASSERT_TRUE(raw.ok());
    pstree::Int256 expected;
    expected.limb = raw->little_endian_array();
    EXPECT_EQ(cell.asDecimal(2), expected);
}

// Native uint8/16/32/64 - pg_arrow's own encoding of BIT(8)/BIT(16)/BIT(32)/BIT(64). isUInt(),
// asUInt64() (the full-range accessor), and asInt64() (the one populate_event's
// attribute_type::integer path actually calls) are all checked - all three widths always fit
// int64_t losslessly.
TEST(arrow_columnar_rows, round_trip_uint8_native) {
    auto stream = build_arrow_ipc_stream({"flags"}, {uint8_array({129})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["flags"];
    EXPECT_TRUE(cell.isUInt());
    EXPECT_EQ(cell.asUInt64(), 129u);
    EXPECT_EQ(cell.asInt64(), 129);
}

TEST(arrow_columnar_rows, round_trip_uint16_native) {
    auto stream = build_arrow_ipc_stream({"flags"}, {uint16_array({32768})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["flags"];
    EXPECT_TRUE(cell.isUInt());
    EXPECT_EQ(cell.asUInt64(), 32768u);
    EXPECT_EQ(cell.asInt64(), 32768);
}

TEST(arrow_columnar_rows, round_trip_uint32_native) {
    auto stream = build_arrow_ipc_stream({"flags"}, {uint32_array({4294967295u})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["flags"];
    EXPECT_TRUE(cell.isUInt());
    EXPECT_EQ(cell.asUInt64(), 4294967295u);
    EXPECT_EQ(cell.asInt64(), 4294967295LL);
}

TEST(arrow_columnar_rows, round_trip_uint64_native) {
    auto stream = build_arrow_ipc_stream({"flags"}, {uint64_array({42})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["flags"];
    EXPECT_TRUE(cell.isUInt());
    EXPECT_EQ(cell.asUInt64(), 42u);
    EXPECT_EQ(cell.asInt64(), 42);
}

// The exact boundary: INT64_MAX itself must round-trip through asInt64() with no throw.
TEST(arrow_columnar_rows, uint64_boundary_value_exact) {
    auto stream = build_arrow_ipc_stream(
        {"flags"}, {uint64_array({static_cast<uint64_t>(std::numeric_limits<int64_t>::max())})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();
    auto cell = (*it)["flags"];
    EXPECT_EQ(cell.asInt64(), std::numeric_limits<int64_t>::max());
}

// One past the boundary, and the all-ones extreme - both in uint64's upper half (only reachable
// via bit(64), since bit(8)/16/32's full range always fits int64_t). asInt64() must throw rather
// than silently wrap negative through a plain static_cast; asUInt64() itself must NOT throw and
// must return the exact value - the narrowing check belongs only at the asInt64() conversion
// point, not the raw accessor (see arrow_columnar_rows.hpp's own comment on this split).
TEST(arrow_columnar_rows, uint64_overflow_throws) {
    uint64_t one_past = static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 1;
    uint64_t all_ones = std::numeric_limits<uint64_t>::max();
    auto stream = build_arrow_ipc_stream({"flags"}, {uint64_array({one_past, all_ones})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    auto it = rows.begin();

    auto cell0 = (*it)["flags"];
    EXPECT_EQ(cell0.asUInt64(), one_past);
    EXPECT_THROW(cell0.asInt64(), std::runtime_error);

    ++it;
    auto cell1 = (*it)["flags"];
    EXPECT_EQ(cell1.asUInt64(), all_ones);
    EXPECT_THROW(cell1.asInt64(), std::runtime_error);
}

TEST(arrow_columnar_rows, round_trip_half_float_widens_losslessly) {
    // 3.5 and 100.0 both have exact float16 representations (few significant bits needed), so
    // the widen-to-double round trip is exact, not merely "close" - real values a half_float
    // Postgres/Arrow column could carry, not hand-picked to dodge rounding.
    auto stream = build_arrow_ipc_stream({"price"}, {half_float_array({3.5, std::nullopt, 100.0})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    std::vector<double> seen;
    std::vector<bool> nulls;
    for (auto& row : rows) {
        auto cell = row["price"];
        nulls.push_back(cell.isNull());
        if (!cell.isNull()) {
            EXPECT_TRUE(cell.isFloat());
            seen.push_back(cell.asDouble());
        }
    }
    ASSERT_EQ(seen.size(), 2u);
    EXPECT_DOUBLE_EQ(seen[0], 3.5);
    EXPECT_DOUBLE_EQ(seen[1], 100.0);
    ASSERT_EQ(nulls.size(), 3u);
    EXPECT_FALSE(nulls[0]);
    EXPECT_TRUE(nulls[1]);
    EXPECT_FALSE(nulls[2]);
}

TEST(arrow_columnar_rows, empty_batch_zero_rows) {
    auto stream = build_arrow_ipc_stream({"value"}, {int64_array({})});
    sidecar::ArrowColumnarRows rows(as_span(stream));
    EXPECT_EQ(rows.size(), 0u);
    EXPECT_EQ(rows.begin(), rows.end());
}

TEST(arrow_columnar_rows, null_batch_zero_field_schema) {
    auto stream = build_arrow_ipc_stream_no_batch();
    sidecar::ArrowColumnarRows rows(as_span(stream));
    EXPECT_EQ(rows.size(), 0u);
    EXPECT_TRUE(rows.mapKeys().empty());
    EXPECT_EQ(rows.begin(), rows.end());
}

TEST(arrow_columnar_rows, date32_column_throws) {
    auto stream = build_arrow_ipc_stream({"day"}, {date32_array({0, 1})});
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(stream)), std::runtime_error);
}

// --- Full pipeline: deserialize_and_match_columnar with format=arrow ---

// populate_event_planned() (the columnar fast path, reading ArrowColumnarRows cells by
// position) must push exactly what populate_event() (by-name lookup) pushes: columns in another
// order than the schema, an unknown column, nulls, a decimal rescaled to the attribute's scale,
// and a repeated column name, which carries the FIRST such column's value as operator[] does.
TEST(event_bridge_arrow, planned_population_matches_populate_event) {
    std::vector<sidecar::attribute_def> defs = {
        {"qty",    sidecar::attribute_type::integer},
        {"amount", sidecar::attribute_type::decimal, 4},
        {"price",  sidecar::attribute_type::float_val},
        {"symbol", sidecar::attribute_type::string},
    };
    sidecar::attribute_schema schema(defs);
    auto engine = sidecar::build_matching_engine(sidecar::engine_type::pstree, defs);
    auto stream = build_arrow_ipc_stream(
        {"note", "price", "amount", "symbol", "qty", "price"},
        {string_array({std::string("n0"), std::string("n1"), std::nullopt}),
         double_array({1.5, std::nullopt, 3.25}),
         decimal128_array({std::string("123.45"), std::nullopt, std::string("-0.01")}, 10, 2),
         string_array({std::string("AAPL"), std::nullopt, std::string("MSFT")}),
         int64_array({10, 20, std::nullopt}),
         double_array({100.0, 200.0, 300.0})});
    auto log = make_log();

    std::vector<std::vector<std::string>> by_name, planned;
    sidecar::ArrowColumnarRows rows_a(as_span(stream));
    for (auto&& row : rows_a) {
        sidecar_test::recording_event_sink sink;
        EXPECT_TRUE(sidecar::populate_event(sink, schema, row, log));
        by_name.push_back(sink.calls);
    }
    sidecar::ArrowColumnarRows rows_b(as_span(stream));
    const auto plan = sidecar::plan_columns(schema, *engine, rows_b);
    std::size_t slotted_calls = 0;
    for (auto&& row : rows_b) {
        sidecar_test::recording_event_sink sink;
        EXPECT_TRUE(sidecar::populate_event_planned(sink, plan, row, log));
        planned.push_back(sink.calls);
        for (const auto& [name, slot] : sink.slots) {
            EXPECT_EQ(std::optional<std::size_t>(slot), engine->attribute_slot(name)) << name;
        }
        slotted_calls += sink.slots.size();
    }
    EXPECT_GT(slotted_calls, 0u);

    ASSERT_EQ(by_name.size(), 3u);
    EXPECT_EQ(planned, by_name);
    // Not vacuous: row 0 as populate_event() has always pushed it (123.45 at scale 4 = 1234500).
    EXPECT_EQ(by_name[0], (std::vector<std::string>{
        "float price=1.5", "decimal amount=1234500:0:0:0:", "string symbol=AAPL", "int qty=10",
        "float price=1.5"}));
}

namespace {

template <typename Builder, typename T>
std::shared_ptr<arrow::Array> typed_array(const std::vector<std::optional<T>>& values) {
    Builder builder;
    for (auto& v : values) {
        if (v) EXPECT_TRUE(builder.Append(*v).ok());
        else EXPECT_TRUE(builder.AppendNull().ok());
    }
    std::shared_ptr<arrow::Array> arr;
    EXPECT_TRUE(builder.Finish(&arr).ok());
    return arr;
}

} // namespace

// Every supported Arrow column type read as every scalar attribute type: the planned path (which
// reads most cells straight from the Arrow buffers, see plan_arrow_read()) must push exactly what
// populate_event() pushes - values, NaN and null as undefined, integers widened for a float
// attribute, mismatched types as undefined, uint64 overflow, decimals as text.
TEST(event_bridge_arrow, planned_direct_reads_match_populate_event_for_every_type_pair) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const std::vector<std::pair<std::string, std::shared_ptr<arrow::Array>>> columns = {
        {"int16", typed_array<arrow::Int16Builder, int16_t>({-7, std::nullopt, 32767})},
        {"int32", typed_array<arrow::Int32Builder, int32_t>({-2147483647 - 1, 0, std::nullopt})},
        {"int64", int64_array({std::numeric_limits<int64_t>::min(), std::nullopt, 42})},
        {"uint8", uint8_array({255, std::nullopt, 0})},
        {"uint16", uint16_array({65535, 1, std::nullopt})},
        {"uint32", uint32_array({4294967295u, std::nullopt, 3})},
        {"uint64", uint64_array({std::numeric_limits<uint64_t>::max(), 5, std::nullopt})},
        {"float32", typed_array<arrow::FloatBuilder, float>({1.25f, std::nullopt, static_cast<float>(nan)})},
        {"float64", double_array({-0.5, nan, std::nullopt})},
        {"float16", half_float_array({0.5, std::nullopt, 2.0})},
        {"bool", bool_array({true, std::nullopt, false})},
        {"string", string_array({std::string("caf\xc3\xa9"), std::nullopt, std::string("")})},
        {"binary", binary_array({std::string("ab"), std::string(""), std::nullopt})},
        {"decimal", decimal128_array({std::string("123.45"), std::nullopt, std::string("-0.01")}, 10, 2)},
    };
    const std::vector<sidecar::attribute_type> types = {
        sidecar::attribute_type::integer, sidecar::attribute_type::float_val,
        sidecar::attribute_type::string, sidecar::attribute_type::boolean,
        sidecar::attribute_type::decimal,
    };
    auto log = make_log();
    std::size_t direct = 0;
    for (const auto& [col_name, array] : columns) {
        for (auto type : types) {
            std::vector<sidecar::attribute_def> defs = {{"x", type, 4}};
            sidecar::attribute_schema schema(defs);
            auto engine = sidecar::build_matching_engine(sidecar::engine_type::pstree, defs);
            auto stream = build_arrow_ipc_stream({"x"}, {array});
            const std::string label = col_name + " as type " + std::to_string(static_cast<int>(type));

            std::vector<std::vector<std::string>> by_name, planned;
            sidecar::ArrowColumnarRows rows_a(as_span(stream));
            for (auto&& row : rows_a) {
                sidecar_test::recording_event_sink sink;
                EXPECT_TRUE(sidecar::populate_event(sink, schema, row, log));
                by_name.push_back(sink.calls);
            }
            sidecar::ArrowColumnarRows rows_b(as_span(stream));
            const auto plan = sidecar::plan_columns(schema, *engine, rows_b);
            ASSERT_TRUE(plan[0].has_value()) << label;
            if (plan[0]->arrow.kind != sidecar::arrow_read::generic) ++direct;
            for (auto&& row : rows_b) {
                sidecar_test::recording_event_sink sink;
                EXPECT_TRUE(sidecar::populate_event_planned(sink, plan, row, log));
                planned.push_back(sink.calls);
            }
            ASSERT_EQ(by_name.size(), 3u) << label;
            EXPECT_EQ(planned, by_name) << label;
        }
    }
    // Most pairs really took the direct path (not everything falling back to populate_value()).
    EXPECT_GE(direct, 40u);
}

TEST(event_bridge_arrow, arrow_input_msgpack_output_matches_and_decodes) {
    std::vector<sidecar::attribute_def> defs = {{"value", sidecar::attribute_type::integer}};
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log());
    uint64_t id = mgr.subscribe("value > 10", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);

    // Row 0 (value=5) doesn't match, rows 1 and 2 (42, 100) do - same shape as the equivalent
    // zerialize-format columnar test in test_event_bridge.cpp.
    auto stream = build_arrow_ipc_stream({"value"}, {int64_array({5, 42, 100})});

    auto result = sidecar::deserialize_and_match_columnar(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log(),
        sidecar::binary_format::msgpack);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 2u);
    EXPECT_TRUE(contains((*result)[0].matched_ids, id));
    EXPECT_TRUE(contains((*result)[1].matched_ids, id));

    zerialize::MsgPack::Deserializer row0(std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>((*result)[0].payload.data()), (*result)[0].payload.size()));
    zerialize::MsgPack::Deserializer row1(std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>((*result)[1].payload.data()), (*result)[1].payload.size()));
    EXPECT_EQ(row0["value"].asInt64(), 42);
    EXPECT_EQ(row1["value"].asInt64(), 100);
}

// count_match_columnar_batch() parity against the real path, specifically for Arrow input - the
// actual format the real-pipeline benchmark this whole feature was built for uses. Confirms the
// count-only path's Arrow dispatch (count_match_columnar_batch()'s own `format == arrow` branch
// in event_bridge.cpp) agrees with deserialize_and_match_columnar()'s Arrow branch, not just the
// generic zerialize-format dispatch already covered in test_event_bridge.cpp.
TEST(event_bridge_arrow, count_match_columnar_batch_arrow_input) {
    std::vector<sidecar::attribute_def> defs = {{"value", sidecar::attribute_type::integer}};
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log(), sidecar::engine_type::pstree);
    mgr.subscribe("value > 10", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);
    ASSERT_TRUE(snap->supports_count());

    // Same row 0 (5, no match) / rows 1,2 (42, 100, match) shape as the msgpack-output test above.
    auto stream = build_arrow_ipc_stream({"value"}, {int64_array({5, 42, 100})});

    auto real = sidecar::deserialize_and_match_columnar(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log(),
        sidecar::binary_format::msgpack);
    ASSERT_TRUE(real.has_value());

    auto count = sidecar::count_match_columnar_batch(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log());
    ASSERT_TRUE(count.has_value());

    std::size_t real_total_matches = 0;
    for (auto& rm : *real) real_total_matches += rm.matched_ids.size();

    EXPECT_EQ(count->matched_row_count, real->size());
    EXPECT_EQ(count->total_match_count, real_total_matches);
}

// Regression test for a real bug found via manual end-to-end testing (not hand-picked): a
// MATCHED Arrow row containing a decimal column, republished to a non-arrow output_format, used
// to throw "write_value: unsupported source type" from zerialize::write_value() (translate.hpp)
// - decimal wasn't part of that generic Reader walk (isNull/isBool/.../isString/.../isArray) at
// all, since ArrowCellView::isDecimal()/asDecimal() are deliberately NOT part of that structural
// concept (only the primary matching path, via populate_event's `if constexpr` gate, used them).
// Fixed by having isString()/asStringView() also recognize a decimal cell, formatting it via
// Arrow's own Decimal<N>Array::FormatValue() (exact text) - see arrow_columnar_rows.hpp's
// isString() comment. Only engine: pstree accepts a decimal attribute at all (atree/betree throw
// at schema-build time), so this exercises the pstree matching path specifically.
TEST(event_bridge_arrow, arrow_input_decimal_matches_and_republishes_as_msgpack) {
    std::vector<sidecar::attribute_def> defs = {{"amount", sidecar::attribute_type::decimal, std::int32_t{2}}};
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log(), sidecar::engine_type::pstree);
    uint64_t id = mgr.subscribe("amount > 100.00", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);

    // Row 0 (50.25) doesn't match, row 1 (123.45) does.
    auto stream = build_arrow_ipc_stream(
        {"amount"}, {decimal128_array({std::string("50.25"), std::string("123.45")}, 10, 2)});

    auto result = sidecar::deserialize_and_match_columnar(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log(),
        sidecar::binary_format::msgpack);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 1u);
    EXPECT_TRUE(contains((*result)[0].matched_ids, id));

    zerialize::MsgPack::Deserializer row(std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>((*result)[0].payload.data()), (*result)[0].payload.size()));
    EXPECT_EQ(row["amount"].asStringView(), "123.45");
}

// Full-pipeline regression test for the same write_value bug class the decimal test above
// guards against: a matched row containing a uint32-backed (bit(32)) attribute, republished to a
// non-arrow output_format, exercises zerialize::write_value()'s own isUInt()/asUInt64() branch
// specifically - not just the matching path. No engine restriction here (unlike decimal) since
// this rides entirely on the existing attribute_type::integer path - default engine (atree) is
// fine.
TEST(event_bridge_arrow, arrow_input_uint32_matches_and_republishes_as_msgpack) {
    std::vector<sidecar::attribute_def> defs = {{"flags", sidecar::attribute_type::integer}};
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log());
    uint64_t id = mgr.subscribe("flags > 1000", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);

    // Row 0 (500) doesn't match, row 1 (4294967295, i.e. all-ones bit(32)) does.
    auto stream = build_arrow_ipc_stream({"flags"}, {uint32_array({500, 4294967295u})});

    auto result = sidecar::deserialize_and_match_columnar(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log(),
        sidecar::binary_format::msgpack);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 1u);
    EXPECT_TRUE(contains((*result)[0].matched_ids, id));

    zerialize::MsgPack::Deserializer row(std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>((*result)[0].payload.data()), (*result)[0].payload.size()));
    EXPECT_EQ(row["flags"].asUInt64(), 4294967295u);
}

TEST(event_bridge_arrow, arrow_input_half_float_matches_through_full_pipeline) {
    std::vector<sidecar::attribute_def> defs = {{"value", sidecar::attribute_type::float_val}};
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log());
    uint64_t id = mgr.subscribe("value > 50.0", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);

    // 25.0 doesn't match, 75.0 does - both exactly representable in float16, so the
    // widen-to-double conversion this depends on can't mask a real matching bug as a rounding
    // coincidence.
    auto stream = build_arrow_ipc_stream({"value"}, {half_float_array({25.0, 75.0})});

    auto result = sidecar::deserialize_and_match_columnar(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log(),
        sidecar::binary_format::msgpack);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 1u);
    EXPECT_TRUE(contains((*result)[0].matched_ids, id));

    zerialize::MsgPack::Deserializer row(std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>((*result)[0].payload.data()), (*result)[0].payload.size()));
    EXPECT_DOUBLE_EQ(row["value"].asDouble(), 75.0);
}

TEST(event_bridge_arrow, arrow_input_without_output_format_returns_nullopt) {
    std::vector<sidecar::attribute_def> defs = {{"value", sidecar::attribute_type::integer}};
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log());
    mgr.subscribe("value > 10", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);

    auto stream = build_arrow_ipc_stream({"value"}, {int64_array({42})});
    // output_format defaults to nullopt - reachable in practice only if
    // finalize_and_validate_config's own guard is bypassed; must still fail gracefully here.
    auto result = sidecar::deserialize_and_match_columnar(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log());
    EXPECT_FALSE(result.has_value());
}

TEST(event_bridge_arrow, arrow_as_output_format_returns_nullopt) {
    std::vector<sidecar::attribute_def> defs = {{"value", sidecar::attribute_type::integer}};
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log());
    mgr.subscribe("value > 10", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);

    auto stream = build_arrow_ipc_stream({"value"}, {int64_array({42})});
    auto result = sidecar::deserialize_and_match_columnar(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log(),
        sidecar::binary_format::arrow);
    EXPECT_FALSE(result.has_value());
}

TEST(event_bridge_arrow, arrow_input_with_date32_column_returns_nullopt) {
    std::vector<sidecar::attribute_def> defs = {{"value", sidecar::attribute_type::integer}};
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log());
    mgr.subscribe("value > 10", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);

    auto stream = build_arrow_ipc_stream({"day"}, {date32_array({0, 1})});
    auto result = sidecar::deserialize_and_match_columnar(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log(),
        sidecar::binary_format::msgpack);
    EXPECT_FALSE(result.has_value());
}

TEST(event_bridge_arrow, row_mode_rejects_arrow_format) {
    std::vector<sidecar::attribute_def> defs = {{"value", sidecar::attribute_type::integer}};
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log());
    mgr.subscribe("value > 10", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);

    auto stream = build_arrow_ipc_stream({"value"}, {int64_array({42})});
    auto result = sidecar::deserialize_and_match(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log());
    EXPECT_FALSE(result.has_value());
}

// --- Untrusted / corrupt IPC input ---
// Arrow input arrives straight off the wire. The IPC reader checks message framing and that each
// buffer lies inside the message body, but NOT the buffers' contents - a string column's offsets
// pointing past its data, or a batch claiming more rows than its columns hold, decode "fine" and
// then read out of bounds. ArrowColumnarRows must reject these up front (ValidateFull()), so the
// message is term'd as malformed instead of crashing or leaking memory into a published row.

namespace {

// Replaces the first occurrence of `from` in `bytes` with `to` (same size); false if not found.
bool patch_bytes(std::vector<char>& bytes, const std::vector<char>& from, const std::vector<char>& to) {
    auto it = std::search(bytes.begin(), bytes.end(), from.begin(), from.end());
    if (it == bytes.end()) return false;
    std::copy(to.begin(), to.end(), it);
    return true;
}

std::vector<char> le32(std::initializer_list<int32_t> values) {
    std::vector<char> out;
    for (int32_t v : values) {
        for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>((static_cast<uint32_t>(v) >> (8 * i)) & 0xff));
    }
    return out;
}

// A valid ["abcd", "efgh"] string column, then its serialized offsets buffer [0, 4, 8] patched to
// [0, 4, 0x7fffff00] - row 1's value now "spans" ~2GB past the 8-byte data buffer.
std::vector<char> string_stream_with_out_of_range_offset() {
    auto stream = build_arrow_ipc_stream(
        {"symbol"}, {string_array({std::string("abcd"), std::string("efgh")})});
    EXPECT_TRUE(patch_bytes(stream, le32({0, 4, 8}), le32({0, 4, 0x7fffff00})));
    return stream;
}

// Batch header says 1000 rows, the column holds 2.
std::vector<char> stream_with_row_count_exceeding_column_length() {
    auto values = int64_array({42, 7});
    auto schema = arrow::schema({arrow::field("value", values->type(), true)});
    auto batch = arrow::RecordBatch::Make(schema, 1000, {values});
    auto sink = *arrow::io::BufferOutputStream::Create();
    auto writer = *arrow::ipc::MakeStreamWriter(sink, schema);
    EXPECT_TRUE(writer->WriteRecordBatch(*batch).ok());
    EXPECT_TRUE(writer->Close().ok());
    auto buffer = *sink->Finish();
    return std::vector<char>(reinterpret_cast<const char*>(buffer->data()),
                             reinterpret_cast<const char*>(buffer->data()) + buffer->size());
}

std::vector<char> two_batch_stream() {
    auto first = int64_array({1, 2});
    auto second = int64_array({42});
    auto schema = arrow::schema({arrow::field("value", first->type(), true)});
    auto sink = *arrow::io::BufferOutputStream::Create();
    auto writer = *arrow::ipc::MakeStreamWriter(sink, schema);
    EXPECT_TRUE(writer->WriteRecordBatch(*arrow::RecordBatch::Make(schema, 2, {first})).ok());
    EXPECT_TRUE(writer->WriteRecordBatch(*arrow::RecordBatch::Make(schema, 1, {second})).ok());
    EXPECT_TRUE(writer->Close().ok());
    auto buffer = *sink->Finish();
    return std::vector<char>(reinterpret_cast<const char*>(buffer->data()),
                             reinterpret_cast<const char*>(buffer->data()) + buffer->size());
}

} // namespace

TEST(arrow_columnar_rows, rejects_string_offsets_past_data_buffer) {
    auto stream = string_stream_with_out_of_range_offset();
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(stream)), std::runtime_error);
}

TEST(arrow_columnar_rows, rejects_row_count_exceeding_column_length) {
    auto stream = stream_with_row_count_exceeding_column_length();
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(stream)), std::runtime_error);
}

// With no columns nothing backs the row count: a tiny message claiming 200 million rows used to
// hold a worker, and the engine's read lock, for seconds.
TEST(arrow_columnar_rows, rejects_rows_without_columns) {
    auto stream_with_rows = [](int64_t rows) {
        auto schema = arrow::schema(arrow::FieldVector{});
        auto batch = arrow::RecordBatch::Make(schema, rows, std::vector<std::shared_ptr<arrow::Array>>{});
        auto sink = *arrow::io::BufferOutputStream::Create();
        auto writer = *arrow::ipc::MakeStreamWriter(sink, schema);
        EXPECT_TRUE(writer->WriteRecordBatch(*batch).ok());
        EXPECT_TRUE(writer->Close().ok());
        auto buffer = *sink->Finish();
        return std::vector<char>(reinterpret_cast<const char*>(buffer->data()),
                                 reinterpret_cast<const char*>(buffer->data()) + buffer->size());
    };
    auto claimed = stream_with_rows(200'000'000);
    EXPECT_LT(claimed.size(), 512u);
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(claimed)), std::runtime_error);

    auto empty = stream_with_rows(0);
    EXPECT_EQ(sidecar::ArrowColumnarRows(as_span(empty)).size(), 0u);
}

TEST(arrow_columnar_rows, rejects_truncated_stream) {
    auto stream = build_arrow_ipc_stream({"value"}, {int64_array({1, 2, 3})});
    for (std::size_t cut : {stream.size() / 4, stream.size() / 2, stream.size() - 9}) {
        std::vector<char> truncated(stream.begin(), stream.begin() + static_cast<std::ptrdiff_t>(cut));
        EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(truncated)), std::runtime_error)
            << "cut at " << cut << " of " << stream.size();
    }
}

// Only one RecordBatch per message is supported (what pg_arrow produces). A second batch used to
// be silently ignored - its rows never matched or published, and the message was still acked.
TEST(arrow_columnar_rows, rejects_more_than_one_batch) {
    auto stream = two_batch_stream();
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(stream)), std::runtime_error);
}

TEST(event_bridge_arrow, corrupt_batch_is_malformed_on_both_match_paths) {
    std::vector<sidecar::attribute_def> defs = {{"symbol", sidecar::attribute_type::string}};
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log(), sidecar::engine_type::pstree);
    mgr.subscribe("symbol = \"abcd\"", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);

    auto stream = string_stream_with_out_of_range_offset();
    EXPECT_FALSE(sidecar::deserialize_and_match_columnar(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log(),
        sidecar::binary_format::msgpack).has_value());
    EXPECT_FALSE(sidecar::count_match_columnar_batch(
        *snap, schema, sidecar::binary_format::arrow, as_span(stream), make_log()).has_value());
}

// Mutation sweep: every single-byte corruption of a valid mixed-type batch must either be
// rejected or decode to something the full match path reads safely - never crash or read out of
// bounds. Most useful under the ASan build (build-asan), where an out-of-bounds read that happens
// not to segfault still fails the run.
TEST(event_bridge_arrow, every_single_byte_corruption_is_handled_safely) {
    std::vector<sidecar::attribute_def> defs = {
        {"value", sidecar::attribute_type::integer},
        {"price", sidecar::attribute_type::float_val},
        {"symbol", sidecar::attribute_type::string},
        {"flag", sidecar::attribute_type::boolean},
    };
    sidecar::attribute_schema schema(defs);
    sidecar::subscription_manager mgr(defs, "test.output", make_log(), sidecar::engine_type::pstree);
    mgr.subscribe("value > 10 and symbol = \"GOOG\"", "client-1");
    mgr.subscribe("price < 50.0 or flag", "client-1");
    mgr.subscribe("symbol is null", "client-1");
    auto snap = mgr.acquire_tree();
    ASSERT_TRUE(snap);

    const auto original = build_arrow_ipc_stream(
        {"value", "price", "symbol", "flag"},
        {int64_array({42, std::nullopt, -7}), double_array({3.5, 100.0, std::nullopt}),
         string_array({std::string("AAPL"), std::nullopt, std::string("GOOG")}),
         bool_array({true, std::nullopt, false})});
    ASSERT_TRUE(sidecar::deserialize_and_match_columnar(
        *snap, schema, sidecar::binary_format::arrow, as_span(original), make_log(),
        sidecar::binary_format::msgpack).has_value());

    std::size_t rejected = 0;
    for (std::size_t pos = 0; pos < original.size(); ++pos) {
        for (unsigned char mask : {0x01u, 0x80u, 0xffu}) {
            auto mutated = original;
            mutated[pos] = static_cast<char>(static_cast<unsigned char>(mutated[pos]) ^ mask);
            auto result = sidecar::deserialize_and_match_columnar(
                *snap, schema, sidecar::binary_format::arrow, as_span(mutated), make_log(),
                sidecar::binary_format::msgpack);
            (void)sidecar::count_match_columnar_batch(
                *snap, schema, sidecar::binary_format::arrow, as_span(mutated), make_log());
            if (!result) ++rejected;
        }
    }
    // Sanity: the sweep really exercised the rejection path, not just harmless padding bytes.
    EXPECT_GT(rejected, 0u);
}

// --- String-column validation: the cheaper equivalent of ValidateFull() ---
// arrow_detail::validate_batch_full() replaces Arrow's per-value UTF-8 check on null-free string
// columns with one whole-range check plus a character-boundary check. It must accept and reject
// exactly what ValidateFull() does.

namespace {

// A STRING array over raw (possibly invalid) offsets and bytes - no validation on construction.
std::shared_ptr<arrow::StringArray> raw_string_array(const std::vector<int32_t>& offsets,
                                                     const std::string& bytes) {
    auto off_buf = arrow::Buffer::FromVector(offsets);
    auto data_buf = arrow::Buffer::FromString(bytes);
    return std::make_shared<arrow::StringArray>(static_cast<int64_t>(offsets.size()) - 1,
                                                off_buf, data_buf);
}

std::vector<char> stream_of(const std::shared_ptr<arrow::Array>& column) {
    return build_arrow_ipc_stream({"symbol"}, {column});
}

} // namespace

TEST(arrow_columnar_rows, accepts_multibyte_utf8_strings) {
    auto stream = stream_of(string_array({std::string("caf\xc3\xa9"), std::string(""),
                                          std::string("\xe2\x82\xac" "5"), std::string("\xf0\x9f\x98\x80")}));
    sidecar::ArrowColumnarRows rows(as_span(stream));
    EXPECT_EQ(rows.size(), 4u);
}

TEST(arrow_columnar_rows, rejects_invalid_utf8_inside_a_value) {
    auto stream = stream_of(raw_string_array({0, 4, 8}, std::string("abcd" "ef\xff" "h")));
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(stream)), std::runtime_error);
}

// The whole data range "a\xc3\xa9b" is valid UTF-8, but offsets [0, 2, 4] split the 2-byte "é":
// value 0 is "a\xc3" (truncated) and value 1 is "\xa9b" (starts on a continuation byte).
TEST(arrow_columnar_rows, rejects_value_split_inside_a_multibyte_character) {
    auto column = raw_string_array({0, 2, 4}, std::string("a\xc3\xa9" "b"));
    EXPECT_FALSE(column->ValidateFull().ok());  // Arrow itself rejects it too
    auto stream = stream_of(column);
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(stream)), std::runtime_error);
}

TEST(arrow_columnar_rows, rejects_non_monotonic_string_offsets) {
    auto stream = stream_of(raw_string_array({0, 6, 3, 8}, std::string("abcdefgh")));
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(stream)), std::runtime_error);
}

TEST(arrow_columnar_rows, rejects_negative_first_string_offset) {
    auto stream = stream_of(raw_string_array({-4, 4, 8}, std::string("abcdefgh")));
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(stream)), std::runtime_error);
}

// A column with nulls keeps Arrow's own check, which ignores the bytes under a null slot.
TEST(arrow_columnar_rows, string_column_with_nulls_ignores_bytes_under_null_slot) {
    auto off_buf = arrow::Buffer::FromVector(std::vector<int32_t>{0, 2, 3, 5});
    auto data_buf = arrow::Buffer::FromString(std::string("ab\xff" "cd"));
    uint8_t validity = 0b101;  // row 1 (the 0xff byte) is null
    auto bitmap = arrow::Buffer::FromString(std::string(1, static_cast<char>(validity)));
    auto column = std::make_shared<arrow::StringArray>(3, off_buf, data_buf, bitmap, 1);
    ASSERT_TRUE(column->ValidateFull().ok());
    auto stream = stream_of(column);
    sidecar::ArrowColumnarRows rows(as_span(stream));
    EXPECT_EQ(rows.size(), 3u);

    // ...but invalid UTF-8 in a non-null value of such a column is still rejected.
    auto bad = std::make_shared<arrow::StringArray>(
        3, off_buf, arrow::Buffer::FromString(std::string("a\xff" "xcd")), bitmap, 1);
    auto bad_stream = stream_of(bad);
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(bad_stream)), std::runtime_error);
}

// Differential check: on random null-free columns - bytes drawn mostly from ASCII and UTF-8
// lead/continuation bytes, offsets mostly valid but sometimes shuffled or out of range - the fast
// check must agree with Arrow's ValidateFull() on every one.
TEST(arrow_columnar_rows, string_validation_agrees_with_arrow_validate_full) {
    std::mt19937 rng(12345);
    const unsigned char alphabet[] = {'a', 'Z', '0', 0x7f, 0xc3, 0xa9, 0xe2, 0x82, 0xac,
                                      0xf0, 0x9f, 0x98, 0x80, 0xc0, 0xed, 0xa0, 0xf5, 0xff};
    const std::vector<std::string> good = {"a", "caf\xc3\xa9", "\xe2\x82\xac", "\xf0\x9f\x98\x80", ""};
    int accepted = 0, rejected = 0;
    for (int iter = 0; iter < 20000; ++iter) {
        std::string bytes;
        std::vector<int32_t> offsets{0};
        const int n = static_cast<int>(rng() % 6);
        for (int v = 0; v < n; ++v) {
            if (rng() % 2) {
                bytes += good[rng() % good.size()];
            } else {
                for (int k = static_cast<int>(rng() % 4); k > 0; --k) {
                    bytes += static_cast<char>(alphabet[rng() % sizeof(alphabet)]);
                }
            }
            offsets.push_back(static_cast<int32_t>(bytes.size()));
        }
        switch (rng() % 8) {
            case 0:  // move one boundary by +-1
                if (n > 0) offsets[1 + rng() % n] += (rng() % 2) ? 1 : -1;
                break;
            case 1:  // start past zero
                if (n > 0 && offsets[0] < offsets[1]) offsets[0] += 1;
                break;
            case 2:  // swap two offsets
                if (n > 1) std::swap(offsets[1 + rng() % n], offsets[1 + rng() % n]);
                break;
            default:
                break;
        }
        auto column = raw_string_array(offsets, bytes);
        if (!column->Validate().ok()) continue;  // the fast check's precondition
        const bool arrow_ok = column->ValidateFull().ok();
        const bool fast_ok = sidecar::arrow_detail::validate_null_free_string_column(*column).ok();
        ASSERT_EQ(arrow_ok, fast_ok) << "iter " << iter << " bytes size " << bytes.size();
        (arrow_ok ? accepted : rejected) += 1;
    }
    // Both outcomes were exercised in volume.
    EXPECT_GT(accepted, 2000);
    EXPECT_GT(rejected, 2000);
}

// --- pstree's direct event fill ---
// With a pstree engine, populate_event_planned() writes directly-planned Arrow cells straight into
// pstree_event_sink (as_pstree()) instead of through with_*_at(). The pstree event it builds must
// be identical, pair for pair, to the one populate_event() builds by name - with one sink reused
// across rows as match_columnar_batch() does, so nulls shifting later columns to other pair
// positions (and so other value types at a position) are exercised.

namespace {

std::vector<std::pair<std::size_t, pstree::Value>> pairs_of(sidecar::event_sink& sink) {
    std::vector<std::pair<std::size_t, pstree::Value>> out;
    for (const auto& p : sink.as_pstree()->native()) out.emplace_back(p.index, p.val);
    return out;
}

} // namespace

TEST(event_bridge_arrow, pstree_direct_fill_matches_populate_event) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    std::vector<sidecar::attribute_def> defs = {
        {"i16", sidecar::attribute_type::integer, std::nullopt},
        {"u32", sidecar::attribute_type::integer, std::nullopt},
        {"i64f", sidecar::attribute_type::float_val, std::nullopt},
        {"f32", sidecar::attribute_type::float_val, std::nullopt},
        {"f64", sidecar::attribute_type::float_val, std::nullopt},
        {"str", sidecar::attribute_type::string, std::nullopt},
        {"bin", sidecar::attribute_type::string, std::nullopt},
        {"flag", sidecar::attribute_type::boolean, std::nullopt},
        {"amount", sidecar::attribute_type::decimal, 4},
        {"u64", sidecar::attribute_type::integer, std::nullopt},
        {"mismatch", sidecar::attribute_type::integer, std::nullopt},
    };
    sidecar::attribute_schema schema(defs);
    auto engine = sidecar::build_matching_engine(sidecar::engine_type::pstree, defs);
    auto stream = build_arrow_ipc_stream(
        {"str", "i16", "note", "amount", "u32", "i64f", "f32", "f64", "bin", "flag", "u64", "mismatch"},
        {string_array({std::string("AAPL"), std::nullopt, std::string("caf\xc3\xa9"), std::string("")}),
         typed_array<arrow::Int16Builder, int16_t>({-7, 3, std::nullopt, 32767}),
         string_array({std::string("x"), std::string("y"), std::string("z"), std::nullopt}),
         decimal128_array({std::string("123.45"), std::nullopt, std::string("-0.01"), std::string("1")}, 10, 2),
         uint32_array({4294967295u, std::nullopt, 3, 0}),
         int64_array({std::nullopt, -5, 1LL << 40, 0}),
         typed_array<arrow::FloatBuilder, float>({1.25f, static_cast<float>(nan), std::nullopt, -0.0f}),
         double_array({nan, 2.5, std::nullopt, 1e300}),
         binary_array({std::string("ab"), std::string(""), std::nullopt, std::string("zz")}),
         bool_array({true, std::nullopt, false, true}),
         uint64_array({std::numeric_limits<uint64_t>::max(), 5, std::nullopt, 7}),
         double_array({1.0, std::nullopt, 2.0, 3.0})});
    auto log = make_log();

    auto by_name_sink = engine->make_event();
    auto direct_sink = engine->make_event();
    ASSERT_NE(direct_sink->as_pstree(), nullptr);
    sidecar::ArrowColumnarRows rows_a(as_span(stream));
    sidecar::ArrowColumnarRows rows_b(as_span(stream));
    const auto plan = sidecar::plan_columns(schema, *engine, rows_b);
    std::size_t direct_columns = 0;
    for (const auto& c : plan) {
        if (c && c->slot && c->arrow.kind != sidecar::arrow_read::generic) ++direct_columns;
    }
    EXPECT_GE(direct_columns, 8u);

    auto it_a = rows_a.begin();
    std::size_t n = 0;
    for (auto it_b = rows_b.begin(); it_b != rows_b.end(); ++it_b, ++it_a, ++n) {
        ASSERT_TRUE(sidecar::populate_event(*by_name_sink, schema, *it_a, log));
        ASSERT_TRUE(sidecar::populate_event_planned(*direct_sink, plan, *it_b, log));
        auto expected = pairs_of(*by_name_sink);
        auto actual = pairs_of(*direct_sink);
        // populate_event() visits columns in batch order too, so even the pair order agrees.
        EXPECT_EQ(actual.size(), expected.size()) << "row " << n;
        for (std::size_t k = 0; k < std::min(actual.size(), expected.size()); ++k) {
            EXPECT_EQ(actual[k].first, expected[k].first) << "row " << n << " pair " << k;
            const bool same = actual[k].second.index() == expected[k].second.index() &&
                (actual[k].second == expected[k].second ||
                 (std::holds_alternative<double>(actual[k].second) &&
                  std::isnan(std::get<double>(actual[k].second)) &&
                  std::isnan(std::get<double>(expected[k].second))));
            EXPECT_TRUE(same) << "row " << n << " pair " << k;
        }
        by_name_sink->as_pstree()->reset();
        direct_sink->as_pstree()->reset();
    }
    EXPECT_EQ(n, 4u);
}

// fill_pstree_row() - the per-batch direct row filler match_columnar_batch() uses when every
// planned column can take the direct path - must build the same pstree event, pair for pair, as
// populate_event() does by name: every integer width, integer widened to float, both float
// widths with NaN, strings and binary (as interned ids), booleans, nulls in every column, and a
// column whose type never fits its attribute (left out entirely). One sink is reused across rows.
TEST(event_bridge_arrow, pstree_row_filler_matches_populate_event) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    std::vector<sidecar::attribute_def> defs = {
        {"i16", sidecar::attribute_type::integer, std::nullopt},
        {"i32", sidecar::attribute_type::integer, std::nullopt},
        {"i64", sidecar::attribute_type::integer, std::nullopt},
        {"u8", sidecar::attribute_type::integer, std::nullopt},
        {"u16", sidecar::attribute_type::integer, std::nullopt},
        {"u32", sidecar::attribute_type::integer, std::nullopt},
        {"i64f", sidecar::attribute_type::float_val, std::nullopt},
        {"u16f", sidecar::attribute_type::float_val, std::nullopt},
        {"f32", sidecar::attribute_type::float_val, std::nullopt},
        {"f64", sidecar::attribute_type::float_val, std::nullopt},
        {"str", sidecar::attribute_type::string, std::nullopt},
        {"bin", sidecar::attribute_type::string, std::nullopt},
        {"flag", sidecar::attribute_type::boolean, std::nullopt},
        {"mismatch", sidecar::attribute_type::integer, std::nullopt},
    };
    sidecar::attribute_schema schema(defs);
    auto engine = sidecar::build_matching_engine(sidecar::engine_type::pstree, defs);
    engine->insert(1, "str = \"AAPL\"");
    engine->insert(2, "bin = \"zz\" and i16 > 0");
    auto stream = build_arrow_ipc_stream(
        {"str", "i16", "note", "u32", "i64f", "f32", "f64", "bin", "flag", "mismatch",
         "i32", "i64", "u8", "u16", "u16f"},
        {string_array({std::string("AAPL"), std::nullopt, std::string("caf\xc3\xa9"), std::string(""), std::string("AAPL")}),
         typed_array<arrow::Int16Builder, int16_t>({-7, 3, std::nullopt, 32767, 1}),
         string_array({std::string("x"), std::string("y"), std::string("z"), std::nullopt, std::string("w")}),
         uint32_array({4294967295u, std::nullopt, 3, 0, 9}),
         int64_array({std::nullopt, -5, 1LL << 40, 0, 2}),
         typed_array<arrow::FloatBuilder, float>({1.25f, static_cast<float>(nan), std::nullopt, -0.0f, 3.5f}),
         double_array({nan, 2.5, std::nullopt, 1e300, -1.0}),
         binary_array({std::string("ab"), std::string(""), std::nullopt, std::string("zz"), std::string("zz")}),
         bool_array({true, std::nullopt, false, true, false}),
         double_array({1.0, std::nullopt, 2.0, 3.0, 4.0}),
         typed_array<arrow::Int32Builder, int32_t>({-2147483647 - 1, 0, std::nullopt, 7, 8}),
         int64_array({std::numeric_limits<int64_t>::min(), std::nullopt, 5, -1, 0}),
         uint8_array({255, 0, std::nullopt, 1, 2}),
         uint16_array({65535, std::nullopt, 0, 4, 5}),
         uint16_array({std::nullopt, 65535, 1, 0, 6})});
    auto log = make_log();

    auto by_name_sink = engine->make_event();
    auto direct_sink = engine->make_event();
    sidecar::ArrowColumnarRows rows_a(as_span(stream));
    sidecar::ArrowColumnarRows rows_b(as_span(stream));
    const auto plan = sidecar::plan_columns(schema, *engine, rows_b);
    const auto fill = sidecar::plan_pstree_fill(plan);
    ASSERT_TRUE(fill.has_value()) << "every column of this batch takes the direct path";
    EXPECT_EQ(fill->size(), 13u) << "15 columns, minus 'note' (not in the schema) and 'mismatch' (always undefined)";

    auto it_a = rows_a.begin();
    std::size_t n = 0;
    for (auto it_b = rows_b.begin(); it_b != rows_b.end(); ++it_b, ++it_a, ++n) {
        ASSERT_TRUE(sidecar::populate_event(*by_name_sink, schema, *it_a, log));
        sidecar::fill_pstree_row(*direct_sink->as_pstree(), *fill, (*it_b).current_row());
        auto expected = pairs_of(*by_name_sink);
        auto actual = pairs_of(*direct_sink);
        ASSERT_EQ(actual.size(), expected.size()) << "row " << n;
        for (std::size_t k = 0; k < actual.size(); ++k) {
            EXPECT_EQ(actual[k].first, expected[k].first) << "row " << n << " pair " << k;
            EXPECT_TRUE(actual[k].second.index() == expected[k].second.index() &&
                        actual[k].second == expected[k].second) << "row " << n << " pair " << k;
        }
        EXPECT_EQ(engine->search(*by_name_sink), engine->search(*direct_sink)) << "row " << n;
    }
    EXPECT_EQ(n, 5u);
}

// A column the direct filler can't read (decimal, uint64, a repeated name) keeps the whole batch
// on populate_event_planned().
TEST(event_bridge_arrow, pstree_row_filler_declines_batches_with_generic_columns) {
    std::vector<sidecar::attribute_def> defs = {
        {"qty", sidecar::attribute_type::integer, std::nullopt},
        {"amount", sidecar::attribute_type::decimal, 4},
        {"big", sidecar::attribute_type::integer, std::nullopt},
    };
    sidecar::attribute_schema schema(defs);
    auto engine = sidecar::build_matching_engine(sidecar::engine_type::pstree, defs);
    auto plan_for = [&](const std::vector<char>& stream) {
        sidecar::ArrowColumnarRows rows(as_span(stream));
        return sidecar::plan_pstree_fill(sidecar::plan_columns(schema, *engine, rows));
    };
    EXPECT_TRUE(plan_for(build_arrow_ipc_stream({"qty"}, {int64_array({1, 2})})).has_value());
    EXPECT_FALSE(plan_for(build_arrow_ipc_stream(
        {"qty", "amount"}, {int64_array({1, 2}), decimal128_array({std::string("1.5"), std::nullopt}, 10, 2)})).has_value());
    EXPECT_FALSE(plan_for(build_arrow_ipc_stream(
        {"qty", "big"}, {int64_array({1, 2}), uint64_array({1, 2})})).has_value());
    EXPECT_FALSE(plan_for(build_arrow_ipc_stream(
        {"qty", "qty"}, {int64_array({1, 2}), int64_array({3, 4})})).has_value());
}

// --- per-thread schema cache (ArrowColumnarRows::open_cached) ---
// A message whose schema bytes equal the worker thread's last schema is decoded against the cached
// Schema. It must read exactly what the full path reads, reject exactly what it rejects, and never
// apply a cached schema to a message with a different one.

namespace {

// Every column of `rows`, as Arrow arrays, plus its column names.
std::vector<std::pair<std::string, std::shared_ptr<arrow::Array>>> columns_of(
    sidecar::ArrowColumnarRows& rows) {
    std::vector<std::pair<std::string, std::shared_ptr<arrow::Array>>> out;
    for (std::size_t i = 0; i < rows.mapKeys().size(); ++i) {
        const arrow::Array* column = rows.column_array(i);
        out.emplace_back(std::string(rows.key_at(i)), arrow::MakeArray(column->data()));
    }
    return out;
}

// How a stream reads on a thread whose cache is empty: the full path, nothing cached yet.
std::optional<std::vector<std::pair<std::string, std::shared_ptr<arrow::Array>>>> read_on_fresh_thread(
    const std::vector<char>& stream) {
    std::optional<std::vector<std::pair<std::string, std::shared_ptr<arrow::Array>>>> out;
    std::thread([&] {
        try {
            sidecar::ArrowColumnarRows rows(as_span(stream));
            out = columns_of(rows);
        } catch (const std::runtime_error&) {
        }
    }).join();
    return out;
}

bool same_columns(const std::vector<std::pair<std::string, std::shared_ptr<arrow::Array>>>& a,
                  const std::vector<std::pair<std::string, std::shared_ptr<arrow::Array>>>& b) {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (a[i].first != b[i].first || !a[i].second->Equals(*b[i].second)) return false;
    }
    return true;
}

} // namespace

TEST(arrow_columnar_rows, schema_cache_reads_like_the_full_path) {
    std::mt19937 rng(99);
    // Streams over a few schemas - same names with other types, other names, other orders - and
    // random values (some invalid string columns), in random order, all on one thread so the
    // cache is hit, missed and replaced. Each must read (or be rejected) as on a fresh thread.
    auto make_stream = [&](int shape) {
        const int n = static_cast<int>(rng() % 6);
        std::vector<std::optional<int64_t>> ints;
        std::vector<std::optional<double>> doubles;
        std::vector<std::optional<std::string>> strs;
        for (int i = 0; i < n; ++i) {
            ints.push_back(rng() % 5 == 0 ? std::nullopt : std::optional<int64_t>(rng() % 1000));
            doubles.push_back(rng() % 5 == 0 ? std::nullopt : std::optional<double>(rng() % 1000 / 7.0));
            strs.push_back(std::string("s") + std::to_string(rng() % 50));
        }
        switch (shape) {
            case 0: return build_arrow_ipc_stream({"x", "sym"}, {int64_array(ints), string_array(strs)});
            case 1: return build_arrow_ipc_stream({"x", "sym"}, {double_array(doubles), string_array(strs)});
            case 2: return build_arrow_ipc_stream({"sym", "x"}, {string_array(strs), int64_array(ints)});
            case 3: return build_arrow_ipc_stream({"y", "sym"}, {int64_array(ints), string_array(strs)});
            case 4: {  // shape 0's schema, string offsets out of order
                std::string bytes = "abcdefgh";
                return build_arrow_ipc_stream({"x", "sym"},
                    {int64_array({1, 2, 3}), raw_string_array({0, 6, 3, 8}, bytes)});
            }
            default: {  // shape 0's schema, invalid UTF-8
                return build_arrow_ipc_stream({"x", "sym"},
                    {int64_array({1, 2}), raw_string_array({0, 2, 4}, std::string("ab\xff" "d"))});
            }
        }
    };
    int read = 0, rejected = 0;
    for (int iter = 0; iter < 400; ++iter) {
        // Runs of the same shape, so most messages hit a warm cache.
        const int shape = static_cast<int>(rng() % 6);
        for (int k = 0; k < 1 + static_cast<int>(rng() % 4); ++k) {
            const auto stream = make_stream(shape);
            const auto want = read_on_fresh_thread(stream);
            std::optional<std::vector<std::pair<std::string, std::shared_ptr<arrow::Array>>>> got;
            try {
                sidecar::ArrowColumnarRows rows(as_span(stream));
                got = columns_of(rows);
            } catch (const std::runtime_error&) {
            }
            ASSERT_EQ(got.has_value(), want.has_value()) << "iter " << iter << " shape " << shape;
            if (got) {
                ASSERT_TRUE(same_columns(*got, *want)) << "iter " << iter << " shape " << shape;
                ++read;
            } else {
                ++rejected;
            }
        }
    }
    EXPECT_GT(read, 300);
    EXPECT_GT(rejected, 100);
}

// With the cache warm for a schema, a message with that same schema is still rejected for a second
// RecordBatch, and a schema-only stream still reads as empty.
TEST(arrow_columnar_rows, schema_cache_keeps_stream_level_checks) {
    auto warm = build_arrow_ipc_stream({"x"}, {int64_array({1, 2})});
    sidecar::ArrowColumnarRows first(as_span(warm));
    sidecar::ArrowColumnarRows again(as_span(warm));
    EXPECT_EQ(again.size(), 2u);

    auto schema = arrow::schema({arrow::field("x", arrow::int64(), true)});
    auto batch = arrow::RecordBatch::Make(schema, 2, {int64_array({1, 2})});
    auto sink = *arrow::io::BufferOutputStream::Create();
    auto writer = *arrow::ipc::MakeStreamWriter(sink, schema);
    ASSERT_TRUE(writer->WriteRecordBatch(*batch).ok());
    ASSERT_TRUE(writer->WriteRecordBatch(*batch).ok());
    ASSERT_TRUE(writer->Close().ok());
    auto two = *sink->Finish();
    std::vector<char> two_batches(two->data(), two->data() + two->size());
    EXPECT_THROW(sidecar::ArrowColumnarRows rows(as_span(two_batches)), std::runtime_error);

    auto schema_only = std::vector<char>();
    {
        auto s2 = *arrow::io::BufferOutputStream::Create();
        auto w2 = *arrow::ipc::MakeStreamWriter(s2, schema);
        ASSERT_TRUE(w2->Close().ok());
        auto b2 = *s2->Finish();
        schema_only.assign(b2->data(), b2->data() + b2->size());
    }
    sidecar::ArrowColumnarRows none(as_span(schema_only));
    EXPECT_EQ(none.size(), 0u);
}

// The vectorized offsets check computes steps in wrapping 32-bit arithmetic; offsets outside the
// data buffer must still be rejected even where a step would wrap to "in order".
TEST(arrow_columnar_rows, string_offsets_whose_steps_would_wrap_are_rejected) {
    auto column = raw_string_array({0, 2000000000, -2000000000, 3}, std::string("abc"));
    EXPECT_FALSE(sidecar::arrow_detail::validate_null_free_string_column(*column).ok());
    EXPECT_FALSE(column->ValidateFull().ok());
    auto high = raw_string_array({0, 1, 2147483647, 3}, std::string("abc"));
    EXPECT_FALSE(sidecar::arrow_detail::validate_null_free_string_column(*high).ok());
    // In order and below the buffer's end, but starting before it.
    auto low = raw_string_array({-4, 1, 3}, std::string("abc"));
    EXPECT_FALSE(sidecar::arrow_detail::validate_null_free_string_column(*low).ok());
}

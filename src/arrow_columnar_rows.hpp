#pragma once

// ArrowColumnarRows - reads Apache Arrow IPC columnar batches (as produced by the pg_arrow
// Postgres extension's rows_to_arrow(anyarray) -> bytea, always exactly one RecordBatch per
// call - see pg_arrow.cpp's own file-level comment) and exposes them via zerialize's duck-typed
// Reader concept (zerialize/include/zerialize/concepts.hpp), so they plug into the SAME generic
// matching pipeline (populate_event/match_message/match_columnar_batch, event_bridge.hpp) as
// every other columnar format - with ZERO changes to zerialize itself. This works because
// zerialize::Reader<V> is a pure C++20 structural concept (isNull/isInt/.../asInt64/.../
// mapKeys()/operator[](string_view)/operator[](size_t), no base class or vtable) - any type
// with the right member functions satisfies it, confirmed by reading concepts.hpp directly
// before writing this.
//
// Unlike zerialize's own ColumnarRows<V> (zerialize/include/zerialize/columnar.hpp), which
// caches and advances a "current row" because most zerialize formats can only iterate
// sequentially, Arrow arrays support true O(1) random access (array->Value(i),
// array->IsNull(i)) - so this adapter just tracks a row index and looks up values on demand in
// operator[](key), with no caching/advance machinery needed. It otherwise mirrors
// ColumnarRows<V>'s own shape closely (one object plays both "the whole batch" and "the current
// row" simultaneously, non-const iteration mutating internal row state, every ValueView
// accessor that doesn't apply to a map-typed row stubbed as [[noreturn]]) since that's exactly
// the same role match_columnar_batch (event_bridge.cpp) already needs from either type.
//
// LIFETIME: the arrow::Buffer this wraps is deliberately non-owning - it aliases the caller's
// own payload bytes directly, exactly like pg_arrow.cpp's own arrow_to_jsonb() does (confirmed
// by reading that function before writing this), rather than copying them. This
// ArrowColumnarRows, and every row/cell view it hands out, is only valid for as long as the
// `payload` span passed to the constructor stays alive. Safe by construction as long as an
// ArrowColumnarRows never outlives the call frame it's constructed in - exactly like the
// existing `typename Protocol::Deserializer reader(bytes)` locals in event_bridge.cpp's
// match_columnar_batch, which never escape that function either. Do not store one, or a
// row/cell view derived from one, anywhere that outlives the payload buffer.
//
// TYPE MAPPING (Arrow -> sidecar::attribute_type) and its deliberate v1 limits - see the
// project README for the full table and rationale:
//   int16/int32/int64 -> integer;  float32/float64/half_float -> float;  boolean -> boolean
//   utf8 -> string (asStringView() views Arrow's own buffer directly, zero-copy)
//   binary -> string, as a raw byte reinterpretation of GetView() - NOT the base64-tagged form
//     pg_arrow's own arrow_to_jsonb() uses for this same Arrow type, since attribute_type has
//     no blob/binary kind at all. A deliberate choice, not an oversight.
//   half_float -> float, via arrow::util::Float16::FromBits(...).ToDouble() - every float16
//     value is exactly representable as a double (fewer exponent/mantissa bits either way), so
//     this is a lossless widening, exactly like float32/float64 already are - no precision
//     concern at all, unlike the decimal cases below.
//   decimal32/decimal64/decimal128/decimal256 -> attribute_type::decimal, pstree-only (a-tree/
//     be-tree throw - see matching_engine.hpp's event_sink::with_decimal). All four widths
//     widen to arrow::Decimal256 (BasicDecimal256's own explicit widening constructors from
//     128/64/32, confirmed against the installed Arrow headers before relying on them) and
//     Rescale() to this attribute's own canonical decimal_scale (attribute_schema, event_bridge.
//     hpp) - the ONE scale every value reaching this dimension is rescaled to, event or literal
//     alike (see pstree/pst_dynamic.hpp's AttrSchema::decimalScale for why scale lives once per
//     attribute, never per value). The resulting Int256 (pstree/int256.hpp, four uint64_t limbs,
//     no scale/precision tag) is exact for the event side; the query/literal side stays capped
//     at IEEE-754 double precision regardless (be-tree's own reused parser has no decimal
//     literal kind at all - ast_compare_value_e is int64/double only - so a subscription's own
//     threshold is already approximated before nats_sidecar ever sees it, the same as every
//     other numeric attribute type already accepts). This superseded an earlier same-session
//     stopgap that mapped decimal32/64/128 to `string` (exact text, but ordering comparisons
//     against a string-typed attribute are a hard PARSE-TIME REJECTION in this grammar, not a
//     silently-wrong lexicographic one - only `=`/`!=`/`in`/`not in` were ever reachable) - kept
//     only as historical context, not the current behavior.
//   uint8/uint16/uint32/uint64 -> attribute_type::integer - pg_arrow's own encoding of a
//     BIT(8)/BIT(16)/BIT(32)/BIT(64) column (the four widths that pack into a whole number of
//     bytes with no partial-byte padding; see pg_arrow's own README for why no other BIT(n)
//     length is emitted). Rides entirely on the existing integer path - no new attribute_type,
//     no engine restriction, unlike decimal above. UInt8/16/32's full range always fits int64_t
//     losslessly; UInt64's upper half (2^63 to 2^64-1) does NOT, and asInt64()'s own UINT64 case
//     throws rather than silently wrapping negative - see that function's comment. asUInt64()
//     itself stays a pure, non-throwing full-range accessor - required (not just structural
//     boilerplate) so zerialize::write_value()'s own isUInt()/asUInt64() branch can republish a
//     matched row to a non-arrow output_format, the same class of bug the decimal isString()
//     fallback above was added to fix.
//   date32 / timestamp -> UNSUPPORTED. Rejected at construction time (the whole batch is
//     poisoned - propagates as a thrown exception, caught by deserialize_and_match_columnar's
//     existing try/catch, exactly like a malformed payload in any other format). Deliberate:
//     attribute_type has no dedicated timestamp kind, and silently reinterpreting date32(days)
//     and timestamp(micros) as the same `integer` would be a real correctness footgun (a
//     subscription author's threshold comparison could be silently wrong with no type signal
//     anywhere to catch the mistake). Cheap to add later with a real epoch/unit convention once
//     there's a concrete need.
//   Nothing else ever occurs - pg_arrow rejects arrays/composites/every other PostgreSQL type
//   at the SQL layer, so no other Arrow type can appear in a real rows_to_arrow() payload.
//   string_list/integer_list attributes are simply unreachable via Arrow input as a result -
//   not an error case, just never populated.

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/util/decimal.h>
#include <arrow/util/float16.h>
#include <arrow/util/utf8.h>
#include <pstree/int256.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace sidecar {

namespace arrow_detail {

[[noreturn]] inline void unsupported(const char* accessor) {
    throw std::runtime_error(std::string("ArrowColumnarRows: ") + accessor + " not applicable here");
}

inline bool is_supported_type(arrow::Type::type t) {
    switch (t) {
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::INT64:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        case arrow::Type::HALF_FLOAT:
        case arrow::Type::BOOL:
        case arrow::Type::STRING:
        case arrow::Type::BINARY:
        case arrow::Type::DECIMAL32:
        case arrow::Type::DECIMAL64:
        case arrow::Type::DECIMAL128:
        case arrow::Type::DECIMAL256:
        case arrow::Type::UINT8:
        case arrow::Type::UINT16:
        case arrow::Type::UINT32:
        case arrow::Type::UINT64:
            return true;
        default:
            return false;
    }
}

// Full validation of a null-free STRING column, equivalent to Array::ValidateFull() but ~5x
// cheaper (measured 2.5 -> 0.47 us for a 500-row column): Arrow 23 checks UTF-8 one value at a
// time, which dominated its cost. Here the values are checked as ONE byte range instead:
//   1. the offsets buffer is big enough, offsets are non-decreasing and lie inside the data buffer;
//   2. the whole range [off[0], off[len]) is valid UTF-8;
//   3. no value starts on a UTF-8 continuation byte (10xxxxxx).
// In valid UTF-8 the non-continuation bytes are exactly the character starts, so 2+3 mean every
// value begins at a character start and ends at one (the next value's start) or at the range end:
// each value is a whole number of complete characters, i.e. valid UTF-8. Conversely, if every
// value is valid, their concatenation is valid and every value starts at a character start - so
// this accepts and rejects exactly what the per-value check does. Columns with nulls are NOT
// eligible: the bytes under a null slot are never checked by Arrow, and the one-range check would
// reject garbage there. Precondition: column.Validate() (structural) has already passed.
inline arrow::Status validate_null_free_string_column(const arrow::StringArray& column) {
    static const bool utf8_ready = (arrow::util::InitializeUTF8(), true);
    (void)utf8_ready;

    const int64_t len = column.length();
    if (len == 0) return arrow::Status::OK();
    const auto& offsets_buf = column.data()->buffers[1];
    if (!offsets_buf || offsets_buf->size() < (column.offset() + len + 1) * int64_t{4}) {
        return arrow::Status::Invalid("string column offsets buffer too small");
    }
    const auto& data_buf = column.data()->buffers[2];
    const int64_t data_size = data_buf ? data_buf->size() : 0;
    const int32_t* off = column.raw_value_offsets();
    // Offsets non-decreasing and inside the data buffer, as one min/max/step reduction GCC
    // vectorizes (a running `ok &= off[i] <= off[i + 1]` it does not, even at -O3: ~2.4x
    // slower). Every offset in [0, data_size] means no step can wrap below, so the wrapping
    // 32-bit step is exact; without the range check, 0, 2e9, -2e9, 3 would wrap to "in order".
    int32_t lo = off[len], hi = off[len], step = 0;
    for (int64_t i = 0; i < len; ++i) {
        const int32_t a = off[i];
        lo = a < lo ? a : lo;
        hi = a > hi ? a : hi;
        const auto d = static_cast<int32_t>(static_cast<uint32_t>(off[i + 1]) - static_cast<uint32_t>(a));
        step = d < step ? d : step;
    }
    if (lo < 0 || hi > data_size || step < 0) {
        return arrow::Status::Invalid("string column offsets out of order or out of bounds");
    }
    if (off[len] == off[0]) return arrow::Status::OK();

    const uint8_t* data = data_buf->data();
    if (!arrow::util::ValidateUTF8(data + off[0], off[len] - off[0])) {
        return arrow::Status::Invalid("string column holds invalid UTF-8");
    }
    for (int64_t i = 0; i < len; ++i) {
        if (off[i] < off[len] && (data[off[i]] & 0xC0) == 0x80) {
            return arrow::Status::Invalid("string column value ", i,
                                          " starts inside a multi-byte UTF-8 character");
        }
    }
    return arrow::Status::OK();
}

// RecordBatch::ValidateFull(), with null-free STRING columns routed through the cheaper
// equivalent above. Every other column keeps Arrow's own full check.
inline arrow::Status validate_batch_full(const arrow::RecordBatch& batch) {
    ARROW_RETURN_NOT_OK(batch.Validate());
    for (int i = 0; i < batch.num_columns(); ++i) {
        const arrow::Array& column = *batch.column(i);
        arrow::Status st;
        if (column.type_id() == arrow::Type::STRING && column.null_count() == 0) {
            st = column.Validate();
            if (st.ok()) {
                st = validate_null_free_string_column(static_cast<const arrow::StringArray&>(column));
            }
        } else {
            st = column.ValidateFull();
        }
        if (!st.ok()) {
            return arrow::Status::Invalid("column \"", batch.column_name(i), "\": ", st.message());
        }
    }
    return arrow::Status::OK();
}

// Per worker thread: the last IPC stream's schema message (its flatbuffer bytes) and the Schema
// decoded from it, so a message with byte-identical schema bytes - every message, for a producer
// with a fixed schema - skips decoding its schema again (~470 ns of a ~3.1 us message open).
// Only kept for schemas ArrowColumnarRows accepts: native endian, at least one field, every
// field a supported (never dictionary-encoded) type - see ArrowColumnarRows::open_cached().
struct ipc_schema_cache {
    std::vector<std::uint8_t> bytes;
    std::shared_ptr<arrow::Schema> schema;
};
inline ipc_schema_cache& thread_schema_cache() {
    static thread_local ipc_schema_cache cache;
    return cache;
}

inline bool cacheable_schema(const arrow::Schema& schema) {
    if (schema.num_fields() == 0 || !schema.is_native_endian()) return false;
    for (const auto& field : schema.fields()) {
        if (!is_supported_type(field->type()->id())) return false;
    }
    return true;
}

inline bool same_bytes(const arrow::Buffer& buffer, const std::vector<std::uint8_t>& bytes) {
    return static_cast<std::size_t>(buffer.size()) == bytes.size() &&
           (bytes.empty() || std::memcmp(buffer.data(), bytes.data(), bytes.size()) == 0);
}

} // namespace arrow_detail

// One cell: a single (column, row) value. Satisfies zerialize::ValueView (concepts.hpp) only -
// not the full Reader concept - since ValueView alone is everything a scalar cell needs to
// provide; Reader additionally requires operator[], only needed by the row-cursor type below.
class ArrowCellView {
public:
    ArrowCellView() = default;
    // type_id() is a pure function of `array` alone (never `row`) - cached here ONCE instead of
    // re-derived by every accessor below. Found via `perf annotate` on a real N=12 fleet run
    // under real load (not a synthetic benchmark): array_->type_id() involves a real, measurable
    // shared_ptr<ArrayData>/shared_ptr<DataType> chase through Arrow's own internal object graph
    // (arrow::ArrayData, arrow::DataType) - `populate_event()`'s generic dispatch (event_bridge.hpp)
    // calls an isXxx() check THEN the matching asXxx() accessor for every cell (e.g. isFloat()
    // then asDouble() for a float_val attribute), each independently re-deriving type_id() -
    // exactly 2x the necessary work per cell for every attribute type actually reachable from
    // populate_event's own dispatch shape. Caching removes that redundancy entirely - array_'s
    // type can never change mid-lifetime of one ArrowCellView, so this is a pure perf fix with
    // no behavior change.
    ArrowCellView(const arrow::Array* array, std::int64_t row)
        : array_(array), row_(row), type_(array != nullptr ? array->type_id() : arrow::Type::NA) {}

    bool isNull() const { return array_ == nullptr || array_->IsNull(row_); }
    bool isBool() const { return !isNull() && type_ == arrow::Type::BOOL; }
    bool isInt() const {
        if (isNull()) return false;
        return type_ == arrow::Type::INT16 || type_ == arrow::Type::INT32 || type_ == arrow::Type::INT64;
    }
    // True for a BIT(8)/BIT(16)/BIT(32)/BIT(64)-backed column (pg_arrow's own uint8/16/32/64
    // output - see arrow_columnar_rows.hpp's own TYPE MAPPING comment). populate_event's
    // attribute_type::integer case already gates on `isInt() || isUInt()` and calls asInt64()
    // unconditionally - see that function's own asInt64() UINT64 case for how a value outside
    // int64_t's range is handled.
    bool isUInt() const {
        if (isNull()) return false;
        return type_ == arrow::Type::UINT8 || type_ == arrow::Type::UINT16
            || type_ == arrow::Type::UINT32 || type_ == arrow::Type::UINT64;
    }
    bool isFloat() const {
        if (isNull()) return false;
        return type_ == arrow::Type::FLOAT || type_ == arrow::Type::DOUBLE
            || type_ == arrow::Type::HALF_FLOAT;
    }
    // Also true for a decimal cell - NOT because decimal is a string type (isDecimal()/
    // asDecimal() below is how populate_event's own attribute_type::decimal dispatch actually
    // reads it, exactly), but because zerialize::write_value() (translate.hpp) walks any Reader
    // generically via isNull/isBool/.../isString/.../isArray with no isDecimal() branch of its
    // own - it's the shared bridge every zerialize protocol re-encodes matched rows through, and
    // extending it with an Arrow/decimal-specific case would break its whole "protocol-agnostic"
    // premise for one caller. Recognizing decimal here is what lets a MATCHED row containing a
    // decimal column actually get republished to a non-arrow output_format at all - see
    // asStringView() below for the actual formatting. Never fires for the primary matching path.
    bool isString() const {
        if (isNull()) return false;
        return type_ == arrow::Type::STRING || type_ == arrow::Type::BINARY || isDecimal();
    }
    bool isBlob()  const { return false; } // binary maps to string, not blob - see this file's own header comment
    bool isMap()   const { return false; }
    bool isArray() const { return false; }
    // Not part of zerialize::ValueView's own structural concept (no other protocol has a native
    // decimal kind - see this file's own header comment) - event_bridge.hpp's populate_event()
    // gates its call to this and asDecimal() behind `if constexpr (requires {...})`, so every
    // other Reader type simply never instantiates either.
    bool isDecimal() const {
        if (isNull()) return false;
        return type_ == arrow::Type::DECIMAL32 || type_ == arrow::Type::DECIMAL64
            || type_ == arrow::Type::DECIMAL128 || type_ == arrow::Type::DECIMAL256;
    }

    std::int8_t  asInt8()  const { return static_cast<std::int8_t>(asInt64()); }
    std::int16_t asInt16() const { return static_cast<std::int16_t>(asInt64()); }
    std::int32_t asInt32() const { return static_cast<std::int32_t>(asInt64()); }
    std::int64_t asInt64() const {
        switch (type_) {
            case arrow::Type::INT16: return static_cast<const arrow::Int16Array&>(*array_).Value(row_);
            case arrow::Type::INT32: return static_cast<const arrow::Int32Array&>(*array_).Value(row_);
            case arrow::Type::INT64: return static_cast<const arrow::Int64Array&>(*array_).Value(row_);
            // UInt8/16/32's full range always fits int64_t losslessly (max uint32 is
            // 4294967295, nowhere near INT64_MAX) - a plain widening cast, no check needed.
            case arrow::Type::UINT8:  return static_cast<const arrow::UInt8Array&>(*array_).Value(row_);
            case arrow::Type::UINT16: return static_cast<const arrow::UInt16Array&>(*array_).Value(row_);
            case arrow::Type::UINT32: return static_cast<const arrow::UInt32Array&>(*array_).Value(row_);
            // UInt64 is the one case that can't always fit: a bit(64) value in [2^63, 2^64-1]
            // would silently wrap negative through a plain static_cast. Throw instead - same
            // "poison this row's batch, don't silently misbehave" pattern asDecimal() already
            // uses for a genuine Rescale() overflow (see that function's own comment).
            case arrow::Type::UINT64: {
                std::uint64_t v = static_cast<const arrow::UInt64Array&>(*array_).Value(row_);
                if (v > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
                    throw std::runtime_error(
                        "ArrowColumnarRows: uint64 value " + std::to_string(v) +
                        " does not fit in a signed 64-bit integer attribute");
                }
                return static_cast<std::int64_t>(v);
            }
            default: arrow_detail::unsupported("asInt64");
        }
    }
    // Narrow via asUInt64(), same pattern asInt8()/asInt16()/asInt32() already use above (via
    // asInt64()) - never actually invoked by any real code path in this codebase (write_value()
    // only ever calls asUInt64() directly), kept only to satisfy the structural Reader concept.
    std::uint8_t  asUInt8()  const { return static_cast<std::uint8_t>(asUInt64()); }
    std::uint16_t asUInt16() const { return static_cast<std::uint16_t>(asUInt64()); }
    std::uint32_t asUInt32() const { return static_cast<std::uint32_t>(asUInt64()); }
    // Widens from ANY of the four uint widths - not just UINT64 - because zerialize::write_value()
    // (translate.hpp) calls this unconditionally once isUInt() is true, with no idea which of the
    // four widths the cell actually is (mirrors asInt64() widening from INT16/32/64 above, for the
    // identical reason). Pure and non-throwing for all four - unlike asInt64()'s UINT64 case
    // above, this always returns the exact stored value, full 0..2^64-1 range. The narrowing/
    // range check belongs at the point that actually narrows (asInt64()), not here.
    std::uint64_t asUInt64() const {
        switch (type_) {
            case arrow::Type::UINT8:  return static_cast<const arrow::UInt8Array&>(*array_).Value(row_);
            case arrow::Type::UINT16: return static_cast<const arrow::UInt16Array&>(*array_).Value(row_);
            case arrow::Type::UINT32: return static_cast<const arrow::UInt32Array&>(*array_).Value(row_);
            case arrow::Type::UINT64: return static_cast<const arrow::UInt64Array&>(*array_).Value(row_);
            default: arrow_detail::unsupported("asUInt64");
        }
    }
    float  asFloat()  const { return static_cast<float>(asDouble()); }
    double asDouble() const {
        switch (type_) {
            case arrow::Type::FLOAT:  return static_cast<const arrow::FloatArray&>(*array_).Value(row_);
            case arrow::Type::DOUBLE: return static_cast<const arrow::DoubleArray&>(*array_).Value(row_);
            // Lossless: every float16 value is exactly representable as a double (fewer
            // exponent/mantissa bits either way) - same "widen, never lose precision" rule
            // float32/float64 already get, unlike the decimal cases below.
            case arrow::Type::HALF_FLOAT:
                return arrow::util::Float16::FromBits(
                    static_cast<const arrow::HalfFloatArray&>(*array_).Value(row_)).ToDouble();
            default: arrow_detail::unsupported("asDouble");
        }
    }
    std::string asString() const { return std::string(asStringView()); }
    std::string_view asStringView() const {
        switch (type_) {
            case arrow::Type::STRING: {
                auto v = static_cast<const arrow::StringArray&>(*array_).GetView(row_);
                return std::string_view(v.data(), v.size());
            }
            case arrow::Type::BINARY: {
                auto v = static_cast<const arrow::BinaryArray&>(*array_).GetView(row_);
                return std::string_view(v.data(), v.size());
            }
            // Exact decimal text (Arrow's own Decimal<N>Array::FormatValue - the identical
            // formatter pg_arrow.cpp's own arrow_to_jsonb() uses for its DECIMAL32/64/128/256
            // decode cases), not a lossy double - this is the write_value() fallback isString()'s
            // own comment describes, not the primary matching path (which never calls this for a
            // decimal-typed attribute). FormatValue() returns a temporary std::string; unlike
            // STRING/BINARY above (which view Arrow's own already-live buffer), this needs
            // somewhere to own that text for the std::string_view being returned - decimal_text_
            // below, cached per cell since a single ArrowCellView may be asked for this more than
            // once (e.g. asString() calling through asStringView()).
            case arrow::Type::DECIMAL32:
                decimal_text_ = static_cast<const arrow::Decimal32Array&>(*array_).FormatValue(row_);
                return *decimal_text_;
            case arrow::Type::DECIMAL64:
                decimal_text_ = static_cast<const arrow::Decimal64Array&>(*array_).FormatValue(row_);
                return *decimal_text_;
            case arrow::Type::DECIMAL128:
                decimal_text_ = static_cast<const arrow::Decimal128Array&>(*array_).FormatValue(row_);
                return *decimal_text_;
            case arrow::Type::DECIMAL256:
                decimal_text_ = static_cast<const arrow::Decimal256Array&>(*array_).FormatValue(row_);
                return *decimal_text_;
            default:
                arrow_detail::unsupported("asStringView");
        }
    }
    bool asBool() const { return static_cast<const arrow::BooleanArray&>(*array_).Value(row_); }

    // Reads this cell's raw decimal bytes (whichever of DECIMAL32/64/128/256 the column actually
    // is), widens to arrow::Decimal256 via its own explicit widening constructors from
    // 128/64/32 (confirmed against the installed Arrow headers before relying on them), and
    // Rescale()s from the COLUMN's own declared scale to `targetScale` (this attribute's one
    // canonical decimal_scale - see this file's own header comment). Throws on a genuine
    // out-of-range rescale (a value that doesn't fit once rescaled), matching pg_arrow's own
    // decimalN_from_numeric() error-handling convention for the identical situation on the
    // publish side. Returns a bare pstree::Int256 - no scale/precision travels with it, by
    // design (AttrSchema::decimalScale's own comment explains why).
    pstree::Int256 asDecimal(std::int32_t targetScale) const {
        int32_t columnScale = static_cast<const arrow::DecimalType&>(*array_->type()).scale();
        arrow::Decimal256 wide;
        switch (type_) {
            case arrow::Type::DECIMAL32:
                wide = arrow::Decimal256(arrow::Decimal32(
                    static_cast<const arrow::Decimal32Array&>(*array_).Value(row_)));
                break;
            case arrow::Type::DECIMAL64:
                wide = arrow::Decimal256(arrow::Decimal64(
                    static_cast<const arrow::Decimal64Array&>(*array_).Value(row_)));
                break;
            case arrow::Type::DECIMAL128:
                wide = arrow::Decimal256(arrow::Decimal128(
                    static_cast<const arrow::Decimal128Array&>(*array_).Value(row_)));
                break;
            case arrow::Type::DECIMAL256:
                wide = arrow::Decimal256(
                    static_cast<const arrow::Decimal256Array&>(*array_).Value(row_));
                break;
            default:
                arrow_detail::unsupported("asDecimal");
        }
        if (columnScale != targetScale) {
            auto rescaled = wide.Rescale(columnScale, targetScale);
            if (!rescaled.ok()) {
                throw std::runtime_error(
                    "ArrowColumnarRows: decimal value does not fit after rescaling from "
                    "column scale " + std::to_string(columnScale) + " to attribute scale " +
                    std::to_string(targetScale) + ": " + rescaled.status().ToString());
            }
            wide = rescaled.ValueOrDie();
        }
        pstree::Int256 out;
        out.limb = wide.little_endian_array();
        return out;
    }

    [[noreturn]] std::span<const std::string_view> mapKeys() const { arrow_detail::unsupported("mapKeys"); }
    bool contains(std::string_view) const { return false; }
    [[noreturn]] std::size_t arraySize() const { arrow_detail::unsupported("arraySize"); }
    [[noreturn]] std::span<const std::byte> asBlob() const { arrow_detail::unsupported("asBlob"); }

    // zerialize::write_value() (translate.hpp) recurses into a map/array value's own elements
    // via operator[] unconditionally - the recursive calls are only ever reached at runtime
    // behind an isMap()/isArray() check (both always false here, a cell is always a scalar),
    // but the expression still has to compile for every V it might be instantiated with. Not
    // part of the ValueView concept a scalar cell strictly needs (Reader's operator[] is what
    // needs this), added purely so this type instantiates cleanly as write_value's recursion
    // target - never actually invoked.
    [[noreturn]] ArrowCellView operator[](std::string_view) const { arrow_detail::unsupported("operator[](string_view)"); }
    [[noreturn]] ArrowCellView operator[](std::size_t) const { arrow_detail::unsupported("operator[](size_t)"); }

private:
    const arrow::Array* array_ = nullptr;
    std::int64_t row_ = 0;
    arrow::Type::type type_ = arrow::Type::NA;
    // Backing storage for asStringView()'s decimal case only - see that switch's own comment.
    mutable std::optional<std::string> decimal_text_;
};

// The row cursor: satisfies zerialize::Reader (ValueView + operator[]). One ArrowColumnarRows
// represents a whole batch AND the "current row" simultaneously - mirrors zerialize's own
// ColumnarRows<V>'s role (columnar.hpp), which the same generic code (match_columnar_batch,
// populate_event) already treats this way for every other columnar format.
class ArrowColumnarRows {
public:
    // `payload` must outlive this object and everything it hands out - see this file's own
    // header comment.
    explicit ArrowColumnarRows(std::span<const char> payload) {
        auto buffer = std::make_shared<arrow::Buffer>(
            reinterpret_cast<const uint8_t*>(payload.data()), static_cast<int64_t>(payload.size()));
        std::shared_ptr<arrow::Buffer> schema_bytes;
        if (!open_cached(buffer, schema_bytes)) open_full(buffer, schema_bytes);
        // A null batch here is a real, documented case, not an error - a zero-field schema
        // yields no RecordBatch at all from ReadNext(), even on success (see pg_arrow.cpp's own
        // arrow_to_jsonb() for the identical check). Treated as a valid, empty (0 rows, 0
        // columns) batch: n_/keys_/key_views_/columns_ all stay at their default-empty state.
        if (!batch_) return;

        n_ = batch_->num_rows();
        const int num_columns = batch_->num_columns();
        // Every supported column type needs buffers in proportion to its length, which validation
        // checked; with no columns nothing backs the row count, so a ~150-byte message could
        // claim billions of rows and hold a worker (and the engine's read lock) for minutes.
        if (num_columns == 0 && n_ != 0) {
            throw std::runtime_error("ArrowColumnarRows: RecordBatch claims " +
                                     std::to_string(n_) + " rows but has no columns");
        }
        keys_.reserve(static_cast<std::size_t>(num_columns));
        columns_.reserve(static_cast<std::size_t>(num_columns));
        for (int i = 0; i < num_columns; ++i) {
            const arrow::Array* column = batch_->column(i).get();
            if (!arrow_detail::is_supported_type(column->type_id())) {
                throw std::runtime_error(
                    "ArrowColumnarRows: column \"" + batch_->column_name(i) +
                    "\" has unsupported Arrow type \"" + column->type()->ToString() +
                    "\" (date/timestamp columns are not supported - see this file's own "
                    "header comment)");
            }
            keys_.emplace_back(batch_->column_name(i));
            columns_.push_back(column);
        }
        key_views_.reserve(keys_.size());
        for (const auto& k : keys_) key_views_.push_back(k);
    }

    std::size_t size() const { return static_cast<std::size_t>(n_); }

    // ---- "current row" Reader surface - mirrors ColumnarRows<V>'s own shape exactly ----
    bool isNull()   const { return false; }
    bool isBool()   const { return false; }
    bool isInt()    const { return false; }
    bool isUInt()   const { return false; }
    bool isFloat()  const { return false; }
    bool isString() const { return false; }
    bool isBlob()   const { return false; }
    bool isMap()    const { return true; }
    bool isArray()  const { return false; }

    [[noreturn]] std::int8_t      asInt8()       const { arrow_detail::unsupported("asInt8"); }
    [[noreturn]] std::int16_t     asInt16()      const { arrow_detail::unsupported("asInt16"); }
    [[noreturn]] std::int32_t     asInt32()      const { arrow_detail::unsupported("asInt32"); }
    [[noreturn]] std::int64_t     asInt64()      const { arrow_detail::unsupported("asInt64"); }
    [[noreturn]] std::uint8_t     asUInt8()      const { arrow_detail::unsupported("asUInt8"); }
    [[noreturn]] std::uint16_t    asUInt16()     const { arrow_detail::unsupported("asUInt16"); }
    [[noreturn]] std::uint32_t    asUInt32()     const { arrow_detail::unsupported("asUInt32"); }
    [[noreturn]] std::uint64_t    asUInt64()     const { arrow_detail::unsupported("asUInt64"); }
    [[noreturn]] float            asFloat()      const { arrow_detail::unsupported("asFloat"); }
    [[noreturn]] double           asDouble()     const { arrow_detail::unsupported("asDouble"); }
    [[noreturn]] std::string      asString()     const { arrow_detail::unsupported("asString"); }
    [[noreturn]] std::string_view asStringView() const { arrow_detail::unsupported("asStringView"); }
    [[noreturn]] bool             asBool()       const { arrow_detail::unsupported("asBool"); }
    [[noreturn]] std::span<const std::byte> asBlob() const { arrow_detail::unsupported("asBlob"); }

    [[noreturn]] std::size_t arraySize() const { arrow_detail::unsupported("arraySize"); }
    [[noreturn]] ArrowCellView operator[](std::size_t) const { arrow_detail::unsupported("operator[](size_t)"); }

    std::span<const std::string_view> mapKeys() const { return key_views_; }
    bool contains(std::string_view key) const { return find_index(key).has_value(); }

    // The current row by column position, for populate_event_planned() (event_bridge.hpp): it
    // reads most cells straight from the Arrow buffers through a per-batch plan, and the rest
    // through cell_at(). Not a mapEntries(): zerialize::write_value() switches to mapEntries()
    // when a reader has one, which would change how serialize_row() republishes a row with a
    // repeated column name (each column's own value instead of the first one's, as operator[]
    // gives).
    std::string_view key_at(std::size_t i) const { return key_views_[i]; }
    ArrowCellView cell_at(std::size_t i) const { return ArrowCellView(columns_[i], row_); }
    const arrow::Array* column_array(std::size_t i) const { return columns_[i]; }
    std::int64_t current_row() const { return row_; }

    ArrowCellView operator[](std::string_view key) const {
        auto idx = find_index(key);
        if (!idx) {
            throw std::runtime_error("ArrowColumnarRows: no such column \"" + std::string(key) + "\"");
        }
        return ArrowCellView(columns_[*idx], row_);
    }

    // ---- forward, single-pass iteration over rows - just advances an index, no per-row
    // caching needed (see this file's own header comment on why, unlike ColumnarRows) ----
    struct iterator {
        using iterator_category = std::input_iterator_tag;
        using value_type        = ArrowColumnarRows;
        using difference_type   = std::ptrdiff_t;
        using reference         = ArrowColumnarRows&;
        using pointer           = ArrowColumnarRows*;

        ArrowColumnarRows* self = nullptr;
        std::int64_t pos = 0;

        reference operator*() const { return *self; }
        iterator& operator++() { ++pos; self->row_ = pos; return *this; }
        void operator++(int) { ++(*this); }
        friend bool operator==(const iterator& a, const iterator& b) { return a.pos == b.pos; }
    };
    iterator begin() { row_ = 0; return iterator{this, 0}; }
    iterator end()   { return iterator{this, n_}; }

private:
    // The message's schema, when byte-identical to this worker thread's last one, is not decoded
    // again: the record batch is decoded against the cached Schema. Anything else - a different
    // or first schema, no batch, a further message, any decode or validation error - returns
    // false and the caller takes open_full(), so every unusual stream gets exactly the full
    // path's handling and error. `schema_bytes`: the stream's schema message, for open_full() to
    // cache. The batch is the same one RecordBatchStreamReader decodes (same Message, Schema and
    // IpcReadOptions), and still passes validate_batch_full().
    bool open_cached(const std::shared_ptr<arrow::Buffer>& buffer,
                     std::shared_ptr<arrow::Buffer>& schema_bytes) {
        auto messages = arrow::ipc::MessageReader::Open(std::make_shared<arrow::io::BufferReader>(buffer));
        auto first = messages->ReadNextMessage();
        if (!first.ok() || !*first || (*first)->type() != arrow::ipc::MessageType::SCHEMA ||
            (*first)->body_length() != 0 || !(*first)->metadata()) {
            return false;
        }
        schema_bytes = (*first)->metadata();
        const auto& cache = arrow_detail::thread_schema_cache();
        if (!cache.schema || !arrow_detail::same_bytes(*schema_bytes, cache.bytes)) return false;
        auto second = messages->ReadNextMessage();
        if (!second.ok() || !*second || (*second)->type() != arrow::ipc::MessageType::RECORD_BATCH) {
            return false;
        }
        arrow::ipc::DictionaryMemo memo;
        auto batch = arrow::ipc::ReadRecordBatch(**second, cache.schema, &memo,
                                                 arrow::ipc::IpcReadOptions::Defaults());
        if (!batch.ok() || !*batch) return false;
        auto third = messages->ReadNextMessage();
        if (!third.ok() || *third) return false;
        if (!arrow_detail::validate_batch_full(**batch).ok()) return false;
        batch_ = std::move(*batch);
        return true;
    }

    // The stream through arrow::ipc::RecordBatchStreamReader, checked in full; throws on any
    // problem. On success with a cacheable schema, `schema_bytes` and the decoded Schema become
    // this thread's cache for open_cached().
    void open_full(const std::shared_ptr<arrow::Buffer>& buffer,
                   const std::shared_ptr<arrow::Buffer>& schema_bytes) {
        auto stream = std::make_shared<arrow::io::BufferReader>(buffer);
        auto reader_result = arrow::ipc::RecordBatchStreamReader::Open(stream);
        if (!reader_result.ok()) {
            throw std::runtime_error(
                "ArrowColumnarRows: failed to open IPC stream: " + reader_result.status().ToString());
        }
        auto reader = *reader_result;
        auto status = reader->ReadNext(&batch_);
        if (!status.ok()) {
            throw std::runtime_error(
                "ArrowColumnarRows: failed to read RecordBatch: " + status.ToString());
        }
        if (!batch_) return;  // zero-field schema: see the constructor

        // The payload is untrusted wire input. The IPC reader checks message framing and that
        // every buffer lies inside the message body, but not what the buffers SAY: a string
        // column whose offsets point past its data buffer decodes without error and then reads
        // out of bounds (a segfault, or another message's bytes copied into a published row) the
        // moment a cell is touched. ValidateFull() checks offsets, lengths and UTF-8 against the
        // real buffer sizes - O(batch bytes), the same order as the decode that follows anyway.
        // validate_batch_full() is ValidateFull() with a cheaper, equivalent check for null-free
        // string columns (Arrow's per-value UTF-8 check was most of the validation cost).
        status = arrow_detail::validate_batch_full(*batch_);
        if (!status.ok()) {
            throw std::runtime_error(
                "ArrowColumnarRows: invalid RecordBatch: " + status.ToString());
        }

        // One RecordBatch per message is the contract (what pg_arrow's rows_to_arrow() emits).
        // A further batch used to be silently ignored - its rows never matched or published while
        // the message was still acked - so reject the whole message instead.
        std::shared_ptr<arrow::RecordBatch> extra;
        status = reader->ReadNext(&extra);
        if (!status.ok()) {
            throw std::runtime_error(
                "ArrowColumnarRows: failed to read past the RecordBatch: " + status.ToString());
        }
        if (extra) {
            throw std::runtime_error(
                "ArrowColumnarRows: IPC stream holds more than one RecordBatch; send one per message");
        }
        if (schema_bytes && arrow_detail::cacheable_schema(*reader->schema())) {
            auto& cache = arrow_detail::thread_schema_cache();
            cache.bytes.assign(schema_bytes->data(), schema_bytes->data() + schema_bytes->size());
            cache.schema = reader->schema();
        }
    }

    std::optional<std::size_t> find_index(std::string_view key) const {
        for (std::size_t i = 0; i < key_views_.size(); ++i) {
            if (key_views_[i] == key) return i;
        }
        return std::nullopt;
    }

    std::shared_ptr<arrow::RecordBatch> batch_;
    std::vector<std::string> keys_;
    std::vector<std::string_view> key_views_;
    std::vector<const arrow::Array*> columns_;
    std::int64_t n_ = 0;
    std::int64_t row_ = 0;
};

} // namespace sidecar

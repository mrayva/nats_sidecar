#pragma once

#include "arrow_columnar_rows.hpp"
#include "config.hpp"
#include "match_timing.hpp"
#include "matching_engine.hpp"
#include "pstree_event_sink.hpp"
#include <chrono>
#include <cmath>
#include <cstring>
#include <type_traits>
#include <limits>
#include <zerialize/zerialize.hpp>
#include <zerialize/protocols/msgpack.hpp>
#include <zerialize/protocols/cbor.hpp>
#include <zerialize/protocols/flex.hpp>
#include <zerialize/protocols/zera.hpp>
#include <zerialize/protocols/ion.hpp>
#include <zerialize/protocols/bson.hpp>
#include <zerialize/protocols/beve.hpp>
#include <spdlog/spdlog.h>
#include <span>
#include <string>
#include <vector>
#include <optional>
#include <unordered_set>

namespace sidecar {

// Precomputed lookup: attribute name -> schema definition. Looked up by
// string_view_lookup_map<> (matching_engine.hpp) - heterogeneous find() by
// std::string_view, not requiring a caller to already have an owned
// std::string just to look a name up (see populate_event() below, which
// looks this up once per (row, attribute) pair).
struct attribute_schema {
    string_view_lookup_map<attribute_type> types;
    // Meaningful only for attribute_type::decimal entries - the one canonical scale (see
    // pstree/pst_dynamic.hpp's AttrSchema::decimalScale) every value reaching that attribute
    // gets rescaled to, event or subscription literal alike. Kept as its own lookup rather than
    // folded into `types` since every other attribute_type has no equivalent per-attribute
    // config to carry.
    string_view_lookup_map<std::int32_t> decimalScales;

    explicit attribute_schema(const std::vector<attribute_def>& defs) {
        for (const auto& d : defs) {
            types[d.name] = d.type;
            if (d.type == attribute_type::decimal && d.decimal_scale) {
                decimalScales[d.name] = *d.decimal_scale;
            }
        }
    }

    std::optional<attribute_type> lookup(std::string_view name) const {
        auto it = types.find(name);
        if (it != types.end()) return it->second;
        return std::nullopt;
    }

    std::optional<std::int32_t> decimalScaleFor(std::string_view name) const {
        auto it = decimalScales.find(name);
        if (it != decimalScales.end()) return it->second;
        return std::nullopt;
    }
};

// Converts one field's value per its schema type and hands it to `builder` - the per-field half
// of populate_event() below, shared with populate_event_planned() so row mode and the columnar
// fast path convert values identically. `decimal_scale` is the attribute's decimalScaleFor() and
// matters only for attribute_type::decimal. `slot` is the engine's attribute_slot(key_sv) when
// the caller resolved it (the column plan); scalar values then go through the sink's
// with_*_at() calls instead of the by-name ones.
// The put_*() lambdas below are always inlined: left to GCC, they were sometimes emitted out of
// line, with a call per value on the msgpack fill path, whenever unrelated code in the same
// translation unit grew (measured: -1.5% msgpack throughput from a change elsewhere in the sink).
#if defined(__GNUC__)
#define SIDECAR_LAMBDA_INLINE __attribute__((always_inline))
#else
#define SIDECAR_LAMBDA_INLINE
#endif

template <typename Value>
void populate_value(
    event_sink& builder,
    attribute_type type,
    std::optional<std::int32_t> decimal_scale,
    std::string_view key_sv,
    const Value& value,
    const std::shared_ptr<spdlog::logger>& log,
    std::optional<std::size_t> slot = std::nullopt)
{
    auto put_bool = [&](bool v) SIDECAR_LAMBDA_INLINE {
        if (slot) builder.with_boolean_at(*slot, key_sv, v); else builder.with_boolean(key_sv, v);
    };
    auto put_int = [&](int64_t v) SIDECAR_LAMBDA_INLINE {
        if (slot) builder.with_integer_at(*slot, key_sv, v); else builder.with_integer(key_sv, v);
    };
    auto put_float = [&](double v) SIDECAR_LAMBDA_INLINE {
        if (slot) builder.with_float_at(*slot, key_sv, v); else builder.with_float(key_sv, v);
    };
    auto put_string = [&](std::string_view v) SIDECAR_LAMBDA_INLINE {
        if (slot) builder.with_string_at(*slot, key_sv, v); else builder.with_string(key_sv, v);
    };
    auto put_decimal = [&](const pstree::Int256& v) SIDECAR_LAMBDA_INLINE {
        if (slot) builder.with_decimal_at(*slot, key_sv, v); else builder.with_decimal(key_sv, v);
    };
    try {
        switch (type) {
            case attribute_type::boolean:
                if (value.isBool()) {
                    put_bool(value.asBool());
                } else {
                    builder.with_undefined(key_sv);
                }
                break;

            case attribute_type::integer:
                if (value.isInt() || value.isUInt()) {
                    put_int(value.asInt64());
                } else {
                    builder.with_undefined(key_sv);
                }
                break;

            case attribute_type::float_val:
                if (value.isFloat()) {
                    // NaN is treated as absent: it has no position in an ordering, and
                    // pstree's key encoding rejects it outright - passing it through made
                    // search() throw, failing the whole message (or columnar batch).
                    double d = value.asDouble();
                    if (std::isnan(d)) {
                        builder.with_undefined(key_sv);
                    } else {
                        put_float(d);
                    }
                } else if (value.isInt() || value.isUInt()) {
                    put_float(static_cast<double>(value.asInt64()));
                } else {
                    builder.with_undefined(key_sv);
                }
                break;

            case attribute_type::string:
                if (value.isString()) {
                    put_string(value.asStringView());
                } else {
                    builder.with_undefined(key_sv);
                }
                break;

            case attribute_type::decimal:
                // Only ArrowColumnarRows's own cell view has isDecimal()/asDecimal() - no
                // other Reader (every pg_zerialize-backed format) has a native decimal
                // concept at all (see arrow_columnar_rows.hpp's own header comment). This
                // populate_value() template is instantiated once per value type, so the
                // `if constexpr` guard is load-bearing, not decorative: without it, this
                // switch case would fail to COMPILE for every non-Arrow Reader, not just
                // fail at runtime - same idiom zerialize's own translate.hpp already uses
                // for raw_copy_safe()/mapEntries()/elements(), confirmed before relying on
                // it here too.
                if constexpr (requires (std::int32_t s) { value.isDecimal(); value.asDecimal(s); }) {
                    if (decimal_scale && value.isDecimal()) {
                        put_decimal(value.asDecimal(*decimal_scale));
                    } else {
                        builder.with_undefined(key_sv);
                    }
                } else {
                    builder.with_undefined(key_sv);
                }
                break;

            case attribute_type::string_list:
                if (value.isArray()) {
                    std::vector<std::string> list;
                    auto sz = value.arraySize();
                    list.reserve(sz);
                    for (size_t i = 0; i < sz; ++i) {
                        auto elem = value[i];
                        if (elem.isString()) list.emplace_back(elem.asString());
                    }
                    builder.with_string_list(key_sv, list);
                } else {
                    builder.with_undefined(key_sv);
                }
                break;

            case attribute_type::integer_list:
                if (value.isArray()) {
                    std::vector<int64_t> list;
                    auto sz = value.arraySize();
                    list.reserve(sz);
                    for (size_t i = 0; i < sz; ++i) {
                        auto elem = value[i];
                        if (elem.isInt() || elem.isUInt()) list.push_back(elem.asInt64());
                    }
                    builder.with_integer_list(key_sv, list);
                } else {
                    builder.with_undefined(key_sv);
                }
                break;
        }
    } catch (const std::exception& e) {
        if (log) log->debug("event_bridge: failed to extract field '{}': {}", key_sv, e.what());
        try { builder.with_undefined(key_sv); } catch (...) {}
    }
}

// Populate an event_sink from a zerialize reader using the schema.
template <typename Reader>
bool populate_event(
    event_sink& builder,
    const attribute_schema& schema,
    Reader& reader,
    const std::shared_ptr<spdlog::logger>& log)
{
    if (!reader.isMap()) {
        if (log) log->debug("event_bridge: payload is not a map");
        return false;
    }

    auto keys = reader.mapKeys();
    for (auto key_sv : keys) {
        // key_sv is used directly as the lookup key and the event_sink name
        // argument below - no owned std::string needed for either: schema
        // lookup() takes string_view via string_view_lookup_map<>'s
        // heterogeneous find(), and event_sink's with_*() methods all take
        // string_view too (see matching_engine.hpp) - constructing a
        // std::string here would just be an allocation neither consumer
        // needs.
        auto type_opt = schema.lookup(key_sv);
        if (!type_opt) continue;

        auto value = reader[key_sv];
        auto scale = *type_opt == attribute_type::decimal ? schema.decimalScaleFor(key_sv)
                                                          : std::nullopt;
        populate_value(builder, *type_opt, scale, key_sv, value, log);
    }

    return true;
}

// The schema resolved against one columnar batch's columns, once per batch instead of once per
// (row, column): every row of a batch has the same columns in the same order (both
// zerialize::ColumnarRows and ArrowColumnarRows fix them at construction), so the per-cell
// schema hash lookup and the reader's by-name column search populate_event() does are the same
// answer every row. Indexed by column position; nullopt for a column the schema doesn't know.
// How populate_event_planned() reads one ArrowColumnarRows column: decided once per batch from
// the column's Arrow type and the attribute's schema type, so each cell is one switch and a raw
// buffer load instead of an ArrowCellView (type lookup through Arrow's object graph) and its
// out-of-line isNull()/isX()/asX() calls. Reproduces populate_value() exactly for the cases it
// handles; anything else (decimals, uint64's overflow throw, float16, a decimal read as a string,
// list attributes, an unusual null layout) stays `generic` and goes through populate_value().
enum class arrow_read : std::uint8_t {
    generic,    // populate_value() on an ArrowCellView, as before
    undefined,  // the column's type never satisfies the attribute's: every cell is undefined
    i16, i32, i64, u8, u16, u32,  // integer column -> integer attribute (or float, as_float)
    f32, f64,   // float column -> float attribute (NaN is undefined)
    str,        // STRING/BINARY column -> string attribute
    boolean,    // BOOL column -> boolean attribute
};
struct arrow_column_read {
    arrow_read kind = arrow_read::generic;
    bool as_float = false;                   // integer column feeding a float attribute
    const std::uint8_t* validity = nullptr;  // null bitmap; nullptr = no nulls
    std::int64_t offset = 0;                 // array offset, for validity and the value buffer
    const std::uint8_t* values = nullptr;    // value buffer / BOOL bitmap / string offsets
    const char* data = nullptr;              // string bytes
};

struct planned_column {
    attribute_type type;
    std::optional<std::int32_t> decimal_scale;
    // matching_engine::attribute_slot() for this column's name, if the engine numbers it.
    std::optional<std::size_t> slot;
    // The column whose value this one carries. Normally itself; for a repeated column name, the
    // first column with that name - what reader[name] (and so populate_event()) returns.
    std::size_t source;
    // ArrowColumnarRows only (plan_arrow_read()); `generic` for every other reader.
    arrow_column_read arrow;
};
using column_plan = std::vector<std::optional<planned_column>>;

inline arrow_column_read plan_arrow_read(attribute_type type, const arrow::Array& array) {
    arrow_column_read r;
    // Arrow's IsNull() without a bitmap is "null_count == length" - keep that rare layout (and
    // anything else unexpected) on the generic path rather than re-deriving it here.
    if (!array.null_bitmap_data() && array.null_count() != 0) return r;
    const auto& d = *array.data();
    if (d.buffers.size() < 2 || !d.buffers[1]) return r;
    const auto id = array.type_id();
    const bool is_string_col = id == arrow::Type::STRING || id == arrow::Type::BINARY;
    if (is_string_col && (d.buffers.size() < 3)) return r;

    arrow_read int_kind = arrow_read::generic;
    switch (id) {
        case arrow::Type::INT16:  int_kind = arrow_read::i16; break;
        case arrow::Type::INT32:  int_kind = arrow_read::i32; break;
        case arrow::Type::INT64:  int_kind = arrow_read::i64; break;
        case arrow::Type::UINT8:  int_kind = arrow_read::u8;  break;
        case arrow::Type::UINT16: int_kind = arrow_read::u16; break;
        case arrow::Type::UINT32: int_kind = arrow_read::u32; break;
        default: break;
    }
    const bool is_uint64 = id == arrow::Type::UINT64;
    const bool is_decimal = id == arrow::Type::DECIMAL32 || id == arrow::Type::DECIMAL64
        || id == arrow::Type::DECIMAL128 || id == arrow::Type::DECIMAL256;

    switch (type) {
        case attribute_type::integer:
            if (int_kind != arrow_read::generic) r.kind = int_kind;
            else if (is_uint64) return r;                    // may throw on overflow: generic
            else r.kind = arrow_read::undefined;
            break;
        case attribute_type::float_val:
            if (id == arrow::Type::FLOAT) r.kind = arrow_read::f32;
            else if (id == arrow::Type::DOUBLE) r.kind = arrow_read::f64;
            else if (int_kind != arrow_read::generic) { r.kind = int_kind; r.as_float = true; }
            else if (is_uint64 || id == arrow::Type::HALF_FLOAT) return r;
            else r.kind = arrow_read::undefined;
            break;
        case attribute_type::string:
            if (is_string_col) r.kind = arrow_read::str;
            else if (is_decimal) return r;                   // formatted as text: generic
            else r.kind = arrow_read::undefined;
            break;
        case attribute_type::boolean:
            r.kind = id == arrow::Type::BOOL ? arrow_read::boolean : arrow_read::undefined;
            break;
        default:
            return r;                                        // decimal, lists: generic
    }
    r.validity = array.null_bitmap_data();
    r.offset = array.offset();
    r.values = d.buffers[1]->data();
    if (r.kind == arrow_read::str) r.data = d.buffers[2] ? reinterpret_cast<const char*>(d.buffers[2]->data()) : nullptr;
    return r;
}

// Decodes one cell of a column planned by plan_arrow_read() (kind != generic) and hands it to
// `out`: out.undefined(), out.integer(int64), out.real(double), out.string(string_view) or
// out.boolean(bool) - populate_value()'s rules (null and NaN are undefined, an integer column
// feeding a float attribute is widened). Shared by the event_sink path and pstree's direct one.
template <typename Out>
SIDECAR_ALWAYS_INLINE void read_arrow_cell(const arrow_column_read& a, std::int64_t row, Out& out) {
    const std::int64_t i = a.offset + row;
    if (a.kind == arrow_read::undefined ||
        (a.validity && !arrow::bit_util::GetBit(a.validity, i))) {
        out.undefined();
        return;
    }
    auto number = [&](std::int64_t v) {
        if (a.as_float) out.real(static_cast<double>(v)); else out.integer(v);
    };
    auto real = [&](double v) {
        if (std::isnan(v)) out.undefined(); else out.real(v);
    };
    auto load = [&](auto tag) {
        using T = decltype(tag);
        T v;
        std::memcpy(&v, a.values + i * static_cast<std::int64_t>(sizeof(T)), sizeof(T));
        return v;
    };
    switch (a.kind) {
        case arrow_read::i16: number(load(std::int16_t{})); break;
        case arrow_read::i32: number(load(std::int32_t{})); break;
        case arrow_read::i64: number(load(std::int64_t{})); break;
        case arrow_read::u8:  number(load(std::uint8_t{})); break;
        case arrow_read::u16: number(load(std::uint16_t{})); break;
        case arrow_read::u32: number(load(std::uint32_t{})); break;
        case arrow_read::f32: real(load(float{})); break;
        case arrow_read::f64: real(load(double{})); break;
        case arrow_read::str: {
            const auto* off = reinterpret_cast<const std::int32_t*>(a.values) + i;
            out.string(std::string_view(a.data + off[0], static_cast<std::size_t>(off[1] - off[0])));
            break;
        }
        case arrow_read::boolean: out.boolean(arrow::bit_util::GetBit(a.values, i)); break;
        case arrow_read::generic:
        case arrow_read::undefined:
            break;
    }
}

// populate_value() for one planned cell, through the event_sink interface.
inline void populate_arrow_cell(
    event_sink& builder,
    const planned_column& column,
    std::string_view key_sv,
    std::int64_t row,
    const std::shared_ptr<spdlog::logger>& log)
{
    struct sink_out {
        event_sink& b;
        std::string_view key;
        std::optional<std::size_t> slot;
        void undefined() { b.with_undefined(key); }
        void integer(std::int64_t v) { if (slot) b.with_integer_at(*slot, key, v); else b.with_integer(key, v); }
        void real(double v) { if (slot) b.with_float_at(*slot, key, v); else b.with_float(key, v); }
        void string(std::string_view v) { if (slot) b.with_string_at(*slot, key, v); else b.with_string(key, v); }
        void boolean(bool v) { if (slot) b.with_boolean_at(*slot, key, v); else b.with_boolean(key, v); }
    } out{builder, key_sv, column.slot};
    try {
        read_arrow_cell(column.arrow, row, out);
    } catch (const std::exception& e) {
        if (log) log->debug("event_bridge: failed to extract field '{}': {}", key_sv, e.what());
        try { builder.with_undefined(key_sv); } catch (...) {}
    }
}

// The same, straight into pstree's event (column.slot must be set): exactly what the
// pstree_event_sink's with_*_at() calls would do, minus a virtual call per cell. Undefined is
// nothing at all, as pstree_event_sink::with_undefined() is.
inline void populate_arrow_cell_pstree(
    pstree_event_sink& sink,
    const planned_column& column,
    std::string_view key_sv,
    std::int64_t row,
    const std::shared_ptr<spdlog::logger>& log)
{
    struct pstree_out {
        pstree_event_sink& s;
        std::size_t slot;
        void undefined() {}
        void integer(std::int64_t v) { s.assign<std::int64_t>(slot, v); }
        void real(double v) { s.assign<double>(slot, v); }
        void string(std::string_view v) { s.assign_string(slot, v); }
        void boolean(bool v) { s.assign<bool>(slot, v); }
    } out{sink, *column.slot};
    try {
        read_arrow_cell(column.arrow, row, out);
    } catch (const std::exception& e) {
        if (log) log->debug("event_bridge: failed to extract field '{}': {}", key_sv, e.what());
    }
}

// One column of pstree's direct row filler (fill_pstree_row()): what plan_arrow_read() decided for
// it, plus its pstree slot, copied out of the plan into one flat array.
struct pstree_fill_column {
    arrow_read kind;
    bool as_float;
    std::size_t slot;
    const std::uint8_t* validity;
    std::int64_t offset;
    const std::uint8_t* values;
    const char* data;
};
using pstree_fill_plan = std::vector<pstree_fill_column>;

// The batch's columns as fill_pstree_row() reads them, or nullopt if any planned column can't
// take that path (a repeated column name, a `generic` read, an attribute pstree has no slot
// for) - such a batch keeps going through populate_event_planned(). A column that is undefined
// in every row is left out: pstree's event has nothing for undefined.
inline std::optional<pstree_fill_plan> plan_pstree_fill(const column_plan& plan) {
    pstree_fill_plan cols;
    for (std::size_t i = 0; i < plan.size(); ++i) {
        const auto& column = plan[i];
        if (!column) continue;
        if (column->source != i || column->arrow.kind == arrow_read::generic || !column->slot) {
            return std::nullopt;
        }
        const arrow_column_read& a = column->arrow;
        if (a.kind == arrow_read::undefined) continue;
        cols.push_back({a.kind, a.as_float, *column->slot, a.validity, a.offset, a.values, a.data});
    }
    return cols;
}

// One row of an Arrow batch straight into pstree's event: exactly the pairs
// populate_event_planned() -> populate_arrow_cell_pstree() would assign, in the same order, by
// the same rules as read_arrow_cell() (null and NaN are undefined, an integer column feeding a
// float attribute is widened) - but one inlined loop per row instead of a call, a stack frame
// and a type switch per cell, which profiling (2026-12-21) put at ~39% of light-output worker
// cycles. Only allocation can throw here; the caller handles that per row.
SIDECAR_ALWAYS_INLINE void fill_pstree_row(pstree_event_sink& sink, const pstree_fill_plan& cols,
                                           std::int64_t row) {
    for (const pstree_fill_column& c : cols) {
        const std::int64_t i = c.offset + row;
        if (c.validity && !arrow::bit_util::GetBit(c.validity, i)) continue;
        auto load = [&](auto tag) SIDECAR_LAMBDA_INLINE {
            using T = decltype(tag);
            T v;
            std::memcpy(&v, c.values + i * static_cast<std::int64_t>(sizeof(T)), sizeof(T));
            return v;
        };
        auto number = [&](std::int64_t v) SIDECAR_LAMBDA_INLINE {
            if (c.as_float) sink.assign<double>(c.slot, static_cast<double>(v));
            else sink.assign<std::int64_t>(c.slot, v);
        };
        auto real = [&](double v) SIDECAR_LAMBDA_INLINE {
            if (!std::isnan(v)) sink.assign<double>(c.slot, v);
        };
        switch (c.kind) {
            case arrow_read::i16: number(load(std::int16_t{})); break;
            case arrow_read::i32: number(load(std::int32_t{})); break;
            case arrow_read::i64: number(load(std::int64_t{})); break;
            case arrow_read::u8:  number(load(std::uint8_t{})); break;
            case arrow_read::u16: number(load(std::uint16_t{})); break;
            case arrow_read::u32: number(load(std::uint32_t{})); break;
            case arrow_read::f32: real(load(float{})); break;
            case arrow_read::f64: real(load(double{})); break;
            case arrow_read::str: {
                const auto* off = reinterpret_cast<const std::int32_t*>(c.values) + i;
                sink.assign_string(c.slot, std::string_view(
                    c.data + off[0], static_cast<std::size_t>(off[1] - off[0])));
                break;
            }
            case arrow_read::boolean: sink.assign<bool>(c.slot, arrow::bit_util::GetBit(c.values, i)); break;
            case arrow_read::generic:
            case arrow_read::undefined:
                break;
        }
    }
}

template <typename Rows>
column_plan plan_columns(const attribute_schema& schema, const matching_engine& tree,
                         const Rows& rows) {
    auto keys = rows.mapKeys();
    column_plan plan(keys.size());
    for (std::size_t i = 0; i < keys.size(); ++i) {
        auto type = schema.lookup(keys[i]);
        if (!type) continue;
        std::size_t source = i;
        for (std::size_t j = 0; j < i; ++j) {
            if (keys[j] == keys[i]) { source = j; break; }
        }
        auto scale = *type == attribute_type::decimal ? schema.decimalScaleFor(keys[i])
                                                      : std::nullopt;
        plan[i] = planned_column{*type, scale, tree.attribute_slot(keys[i]), source, {}};
        if constexpr (std::is_same_v<Rows, ArrowColumnarRows>) {
            if (source == i) plan[i]->arrow = plan_arrow_read(*type, *rows.column_array(i));
        }
    }
    return plan;
}

// A zerialize columnar batch's rows that read only the schema's columns on every row (see
// zerialize::columnar_rows(src, wanted)). The others are still there, with the right values,
// for whatever reads a whole row - serialize_row() republishing a matched one - and are read
// only then. populate_event_planned() never touches them: it reads planned columns by index.
template <typename Reader>
auto schema_columnar_rows(const Reader& reader, const attribute_schema& schema) {
    return zerialize::columnar_rows(
        reader, [&schema](std::string_view key) { return schema.lookup(key).has_value(); });
}

// populate_event() for one row of a columnar batch, using a plan_columns() plan built from the
// same batch: reads the planned columns by position (zerialize's ColumnarRows::column(), so
// columns outside the schema aren't touched at all) or walks the row's cells in column order
// (ArrowColumnarRows, reading each cell through its plan_arrow_read() plan) instead of looking
// every column up by name. Pushes exactly what populate_event() would, in the same order.
template <typename Row>
bool populate_event_planned(
    event_sink& builder,
    const column_plan& plan,
    Row& row,
    const std::shared_ptr<spdlog::logger>& log)
{
    if (!row.isMap()) {
        if (log) log->debug("event_bridge: payload is not a map");
        return false;
    }

    if constexpr (requires { row.column(std::size_t{}); }) {             // zerialize ColumnarRows
        // A repeated column name carries its first column's value (`source`), as
        // reader[name] does.
        auto keys = row.mapKeys();
        for (std::size_t i = 0; i < plan.size(); ++i) {
            const auto& column = plan[i];
            if (!column) continue;
            populate_value(builder, column->type, column->decimal_scale, keys[i],
                           row.column(column->source), log, column->slot);
        }
    } else {
        const std::int64_t r = row.current_row();                        // ArrowColumnarRows
        pstree_event_sink* const direct = builder.as_pstree();
        for (std::size_t i = 0; i < plan.size(); ++i) {
            const auto& column = plan[i];
            if (!column) continue;
            const std::string_view key = row.key_at(i);
            if (column->source != i) {
                // A repeated column name: carry the first such column's value, as
                // reader[name] does. Rare enough to look up by name.
                auto value = row[key];
                populate_value(builder, column->type, column->decimal_scale, key,
                               value, log, column->slot);
            } else if (column->arrow.kind != arrow_read::generic) {
                if (direct && column->slot) {
                    populate_arrow_cell_pstree(*direct, *column, key, r, log);
                } else {
                    populate_arrow_cell(builder, *column, key, r, log);
                }
            } else {
                populate_value(builder, column->type, column->decimal_scale, key,
                               row.cell_at(i), log, column->slot);
            }
        }
    }
    return true;
}

// The search() half of match_message(): runs an already-populated event against `tree`,
// recording match timing for a sample of calls. Shared with the columnar fast path (match_columnar_batch()).
inline std::optional<std::vector<uint64_t>> search_populated(
    const matching_engine& tree,
    event_sink& event,
    const std::shared_ptr<spdlog::logger>& log)
{
    // One call in kMatchTimingSampleInterval is timed - see match_timing.hpp.
    const bool timed = take_match_timing_sample();
    const std::uint64_t cycles_start = timed ? read_cycles() : 0;
    try {
        auto result = tree.search(event);
        if (timed) record_match_cycles(read_cycles() - cycles_start);
        return result;
    } catch (const std::exception& e) {
        if (timed) record_match_cycles(read_cycles() - cycles_start);
        if (log) log->warn("event_bridge: matching engine search failed: {}", e.what());
        return std::nullopt;
    }
}

// The search_count() half of count_message() below, likewise shared with the columnar path.
inline std::optional<std::size_t> count_populated(
    const matching_engine& tree,
    event_sink& event,
    const std::shared_ptr<spdlog::logger>& log)
{
    try {
        return tree.search_count(event);
    } catch (const std::exception& e) {
        if (log) log->warn("event_bridge: matching engine search_count failed: {}", e.what());
        return std::nullopt;
    }
}

// Match a deserialized message against all active subscriptions, using a
// caller-supplied, already-`tree.make_event()`d event_sink. Exists
// separately from the convenience overload below so a caller processing
// many rows against the same tree (a columnar batch) can supply *one*
// event_sink reused across all of them (when matching_engine::reuses_events()
// says that's safe for this engine - see matching_engine.hpp) instead of a
// fresh one per row.
template <typename Reader>
std::optional<std::vector<uint64_t>> match_message(
    const matching_engine& tree,
    const attribute_schema& schema,
    Reader& reader,
    event_sink& event,
    const std::shared_ptr<spdlog::logger>& log)
{
    if (!populate_event(event, schema, reader, log)) {
        return std::nullopt;
    }
    return search_populated(tree, event, log);
}

// Convenience overload: makes its own one-shot event_sink. Fine for a
// caller that only matches a single message against `tree` (row-mode
// deserialize_and_match() below, called once per input message) - no
// reuse to benefit from there.
template <typename Reader>
std::optional<std::vector<uint64_t>> match_message(
    const matching_engine& tree,
    const attribute_schema& schema,
    Reader& reader,
    const std::shared_ptr<spdlog::logger>& log)
{
    auto event = tree.make_event();
    return match_message(tree, schema, reader, *event, log);
}

// Count-only sibling of match_message() above - calls matching_engine::search_count() instead
// of search(), so no std::vector<uint64_t> of matched ids is ever built. Precondition:
// tree.supports_count() must be true (only pstree does today) - a caller violating this gets
// matching_engine_error thrown from search_count()'s own base-class default, which this function
// folds into its usual nullopt/"row failed" return, same as any other row-level failure -
// see count_match_columnar_batch()'s own comment for why a caller-side gating bug here fails
// safe rather than silently miscounting. Deliberately does NOT record RDTSC match-timing cycles
// the way match_message() does (see match_timing.hpp) - folding a cheap count-only pass into the
// same avg_match_us stat as a real search() would quietly change what that stat measures
// specifically under the high-pressure conditions this path exists for; left as an explicit,
// separate follow-up rather than done as a side effect of this change.
template <typename Reader>
std::optional<std::size_t> count_message(
    const matching_engine& tree,
    const attribute_schema& schema,
    Reader& reader,
    event_sink& event,
    const std::shared_ptr<spdlog::logger>& log)
{
    if (!populate_event(event, schema, reader, log)) {
        return std::nullopt;
    }
    return count_populated(tree, event, log);
}

// Convenience overload, mirrors match_message()'s own: makes its own one-shot event_sink.
template <typename Reader>
std::optional<std::size_t> count_message(
    const matching_engine& tree,
    const attribute_schema& schema,
    Reader& reader,
    const std::shared_ptr<spdlog::logger>& log)
{
    auto event = tree.make_event();
    return count_message(tree, schema, reader, *event, log);
}

// Top-level entry: deserialize raw bytes according to format, then match.
std::optional<std::vector<uint64_t>> deserialize_and_match(
    const matching_engine& tree,
    const attribute_schema& schema,
    binary_format format,
    std::span<const char> payload,
    const std::shared_ptr<spdlog::logger>& log);

// One row of a columnar batch that matched at least one subscription.
struct row_match {
    std::vector<uint64_t> matched_ids;
    std::vector<char> payload;   // this row's own standalone bytes, in the connection's output_format
                                  // (config::output_format if set, else the same format as the input
                                  // batch - see deserialize_and_match_columnar's own comment)
};

// Writes `row` (one row of a zerialize::columnar_rows() view - a
// normal row-shaped map reader) into its own standalone document of the
// same protocol. Mirrors zerialize::translate<DstP>()'s internal body
// (RootSerializer + Writer + write_value + finish()) but returns raw bytes
// instead of wrapping them in a Deserializer, since worker_pool publishes
// raw spans, not Deserializer objects.
template <typename Protocol, typename Reader>
std::vector<char> serialize_row(const Reader& row) {
    typename Protocol::RootSerializer rs{};
    typename Protocol::Serializer w{rs};
    zerialize::write_value(row, w);
    zerialize::ZBuffer out = rs.finish();
    const char* data = reinterpret_cast<const char*>(out.data());
    return std::vector<char>(data, data + out.size());
}

// Top-level entry for a columnar-batched connection: unpacks `payload` (a
// zerialize columnar record - see zerialize/columnar.hpp) into its N rows
// and matches each row independently. nullopt means the whole batch is
// malformed (poison, same contract as deserialize_and_match); an empty
// vector means the batch was well-formed but no row matched anything.
//
// BSON is not supported here (format == binary_format::bson is rejected at
// config-validation time before this function is ever called, and has no
// case below). Historically this was because expand_columnar() materialized
// a root-level array, which BSON's wire format can't round-trip (a document
// and an array are byte-identical on the wire; only a *parent* element's
// header records which one a value is, and the root has no parent - see
// zerialize/protocols/bson.hpp). match_columnar_batch() no longer calls
// expand_columnar() (see its own comment), so that specific blocker no
// longer applies - every root value this path produces is a document (the
// source columnar record, and each matched row's own standalone payload),
// never an array. BSON support could plausibly be added now, but that's a
// deliberate scope decision someone still needs to make (new test coverage,
// a config-validation change, a README update) - not a side effect of this
// perf change, so the exclusion stays as-is for now.
// `output_format` selects the republish encoding for matched rows, decoupled from `format`
// (the input encoding) - see config::output_format's own comment. `nullopt` (the default) means
// "same as `format`" - today's behavior, zero change for every caller that doesn't care about
// the distinction. Only `format == binary_format::arrow` may pass a genuinely different,
// explicit `output_format` - finalize_and_validate_config() (cli.cpp) enforces this at startup,
// but this function does not re-validate it, so a caller bypassing that (e.g. a future direct
// programmatic use) that passes a mismatched pair for a non-arrow `format` gets
// undefined-but-safe behavior: the explicit `output_format` wins, silently diverging from
// `format`, not a crash - validate before calling if that matters.
std::optional<std::vector<row_match>> deserialize_and_match_columnar(
    const matching_engine& tree,
    const attribute_schema& schema,
    binary_format format,
    std::span<const char> payload,
    const std::shared_ptr<spdlog::logger>& log,
    std::optional<binary_format> output_format = std::nullopt);

// Aggregate result of a count-only pass over a columnar batch, via count_match_columnar_batch()
// below - deliberately NOT a per-row vector (unlike row_match): nothing downstream needs per-row
// granularity past this sum, since this path never retains ids or payloads. A count-only pass and
// the eventual real pass, if one ever happens, are two SEPARATE walks over the same raw bytes -
// there is no way to "keep" a count-pass's populated event_sink around for later reuse (a batch's
// rows all share ONE reused event_sink, repopulated in place row by row - see
// match_columnar_batch()'s own comment in event_bridge.cpp - so by the time row N+1 has been
// counted, row N's populated data is already gone).
struct columnar_count_estimate {
    // Number of rows with search_count() > 0 - mirrors row_match's own "only non-empty rows get
    // an entry" convention, and lets a caller (worker_pool.cpp) feed its own `matched` stat the
    // same value it would have gotten from the real path.
    std::size_t matched_row_count = 0;
    // Sum, across matched rows, of search_count()'s own real (exact) per-row count.
    std::size_t total_match_count = 0;
    // sum over matched rows of (that row's search_count() * (avg_row_payload_bytes + 64)), the
    // same formula/+64-per-frame-overhead constant worker_pool's own real estimated_bytes
    // calculation already uses for the direct path - just fed by avg_row_payload_bytes
    // (payload.size() / row_count, a uniform per-row average) instead of each row's own real,
    // exact serialize_row() size, which neither zerialize::ColumnarRows<V> nor ArrowColumnarRows
    // can report without actually re-encoding the row (verified by reading both in full) - the
    // exact cost a count-only pass exists to avoid paying for a row that may never get
    // published. This affects ONLY the ACCURACY of the byte-based backpressure ESTIMATE on the
    // count-only path - "estimated_bytes" was already documented as an approximation before this
    // struct existed (see worker_pool.cpp's own comment on its direct-path computation) - it
    // never changes the backpressure decision LOGIC (identical comparison/atomics/thresholds on
    // both paths), and it never changes what ultimately publishes: once a message is confirmed
    // kept, its real ids/payloads always come from an unchanged, exact
    // deserialize_and_match_columnar() call, never from this estimate.
    std::size_t estimated_bytes = 0;
};

// Count-only sibling of deserialize_and_match_columnar() above: same format dispatch (including
// the Arrow special case) and the same malformed/nullopt vs. well-formed contract, but calls
// matching_engine::search_count() per row instead of search(), and never calls serialize_row() at
// all - no OutProtocol/output_format needed here (unlike deserialize_and_match_columnar), since
// this path never re-encodes a row. Precondition: tree.supports_count() must be true - a caller
// (worker_pool.cpp) is expected to have already checked this (via the engine_type it knows it
// configured) before calling; violating it surfaces as matching_engine_error from
// search_count()'s own base-class default, caught here like any other row-match failure and
// folded into the usual nullopt/"poison batch" return - a caller-side gating bug here fails safe
// (the caller falls back to its own unchanged direct path) rather than silently miscounting.
std::optional<columnar_count_estimate> count_match_columnar_batch(
    const matching_engine& tree,
    const attribute_schema& schema,
    binary_format format,
    std::span<const char> payload,
    const std::shared_ptr<spdlog::logger>& log);

} // namespace sidecar

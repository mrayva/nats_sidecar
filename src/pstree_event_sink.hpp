#pragma once

// pstree's event_sink, in a header (it used to live in matching_engine.cpp) so that
// populate_event_planned()'s direct Arrow path (event_bridge.hpp) can fill it through its inline
// assign() instead of one virtual with_*_at() call per cell. Reached via event_sink::as_pstree().

#include "matching_engine.hpp"
#include <pstree/pst_dynamic.hpp>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#if defined(__GNUC__)
#define SIDECAR_ALWAYS_INLINE [[gnu::always_inline]] inline
#else
#define SIDECAR_ALWAYS_INLINE inline
#endif

namespace sidecar {

// No incremental population API to speak of: PSTDynamic::Event is just a
// std::vector<EventPair> built fresh from each with_*() call, so unlike
// atree/betree there's no native builder object to wrap - this class
// itself IS the builder.
class pstree_event_sink : public event_sink {
public:
    // `slots`: attribute name -> the attribute's position in PSTDynamic's schema
    // (PSTDynamic::attributeIndex()), built once by pstree_matching_engine and outliving every
    // sink it makes. Values go into a pstree::IndexedEvent, so neither this sink nor
    // PSTDynamic copies or hashes an attribute name per value - both used to, once each.
    // `string_ids`: by slot, the string attribute's pstree::StringInternTable (nullptr for any
    // other type), likewise built once by the engine - see assign_string().
    pstree_event_sink(const small_attr_map<std::size_t>& slots,
                      const std::vector<const pstree::StringInternTable*>& string_ids)
        : m_slots(slots), m_string_ids(string_ids) {}

    void with_boolean(std::string_view name, bool value) override {
        push(name, pstree::Value(value));
    }
    void with_integer(std::string_view name, int64_t value) override {
        push(name, pstree::Value(static_cast<std::int64_t>(value)));
    }
    void with_float(std::string_view name, double value) override {
        push(name, pstree::Value(value));
    }
    void with_string(std::string_view name, std::string_view value) override {
        if (const std::size_t* slot = m_slots.find(name)) assign_string(*slot, value);
    }
    void with_decimal(std::string_view name, const pstree::Int256& value) override {
        push(name, pstree::Value(value));
    }
    // By slot (pstree_matching_engine::attribute_slot()): no name lookup at all.
    // Rows of one batch fill the same slots with the same types in the same order, so the
    // event keeps its pairs between rows (reset() only forgets them) and each value is assigned
    // into the pair already there (a string attribute's as its id - see assign_string()).
    // Building every pair afresh (a temporary Value moved in, then destroyed again by clear())
    // showed up on its own in the match path's profile.
    void with_boolean_at(std::size_t slot, std::string_view, bool value) override {
        assign<bool>(slot, value);
    }
    void with_integer_at(std::size_t slot, std::string_view, int64_t value) override {
        assign<std::int64_t>(slot, value);
    }
    void with_float_at(std::size_t slot, std::string_view, double value) override {
        assign<double>(slot, value);
    }
    void with_string_at(std::size_t slot, std::string_view, std::string_view value) override {
        assign_string(slot, value);
    }
    void with_decimal_at(std::size_t slot, std::string_view, const pstree::Int256& value) override {
        assign<pstree::Int256>(slot, value);
    }
    void with_string_list(std::string_view name, const std::vector<std::string>&) override {
        throw matching_engine_error(
            "pstree does not support list-valued attributes: '" + std::string(name) + "'");
    }
    void with_integer_list(std::string_view name, const std::vector<int64_t>&) override {
        throw matching_engine_error(
            "pstree does not support list-valued attributes: '" + std::string(name) + "'");
    }
    // Deliberately a no-op, not a value push: PSTDynamic's own model treats "this attribute
    // isn't in the event" as the one and only representation of undefined/absent - there's no
    // separate "present but undefined" value to encode, so simply never adding the pair here
    // already IS correct.
    void with_undefined(std::string_view) override {}

    // The event as populated since the last reset(). Pairs kept from a longer earlier row are
    // dropped here, the only time a pair is destroyed before the sink is.
    pstree::IndexedEvent& native() {
        if (m_used < m_event.size()) m_event.resize(m_used);
        return m_event;
    }
    void reset() { m_used = 0; }

    pstree_event_sink* as_pstree() noexcept override { return this; }

    // Assigns `value` (as a T) to the next pair, for attribute position `slot` - what every
    // with_*_at() above does, callable without a virtual call by populate_event_planned()'s
    // direct Arrow path (event_bridge.hpp), which knows each column's type for the whole batch.
    template <typename T, typename Arg>
    SIDECAR_ALWAYS_INLINE void assign(std::size_t slot, const Arg& value) {
        pstree::IndexedEventPair& pair = next_pair(slot);
        if (T* current = std::get_if<T>(&pair.val)) {
            *current = value;
        } else {
            pair.val.emplace<T>(value);
        }
    }

    // A string attribute's value, as PSTDynamic's id for it (StringInternTable::idForEvent())
    // rather than a copy of the string: PSTDynamic would only look the id up from the copy, and
    // copying each string into the event was ~9% of a string-heavy batch's worker time. The id
    // is good until the next subscription insert or delete - the sink is filled and searched
    // under one tree_read_guard (subscription_manager), so none can come between.
    SIDECAR_ALWAYS_INLINE void assign_string(std::size_t slot, std::string_view value) {
        if (const pstree::StringInternTable* ids = m_string_ids[slot]) {
            assign<std::int64_t>(slot, m_id_cache ? cached_id(*ids, slot, value)
                                                  : ids->idForEvent(value));
        } else {
            assign<std::string>(slot, value);
        }
    }

    // Remember string ids for the rest of this sink's life - one columnar batch, filled and
    // searched under one tree_read_guard, so a remembered id stays what idForEvent() would
    // return. A batch's string columns usually repeat a few values (an exchange, a symbol), and
    // a repeat then costs a direct-mapped probe instead of hashing the bytes and comparing them
    // against the intern table. Off by default: a single-row message has nothing to repeat.
    void enable_string_id_cache() {
        if (!m_id_cache) m_id_cache = std::make_unique<id_cache_slot[]>(m_string_ids.size());
    }

private:
    // Strings up to 16 bytes are keyed exactly by their bytes: (a, b, n) below is the same
    // in-bounds word extraction pstree's own hashBytes() starts from, and determines the string
    // (for 8..16 bytes the two words overlap; for 4..7 the two 4-byte halves overlap; for 1..3
    // the first, middle and last bytes are every byte). Longer strings skip the cache.
    struct id_cache_entry {
        std::uint64_t a = 0, b = 0;
        std::uint32_t n = kEmptyEntry;
        std::int64_t id = 0;
    };
    static constexpr std::uint32_t kEmptyEntry = 0xffffffffu;
    static constexpr std::size_t kCacheBits = 5; // 32 entries per string column
    // After kProbeWindow lookups, a column that hit less than half the time stops using the
    // cache for the rest of the batch, so many-valued columns pay only for the window.
    static constexpr std::uint32_t kProbeWindow = 128;
    struct id_cache_slot {
        id_cache_entry entries[std::size_t{1} << kCacheBits];
        std::uint32_t lookups = 0, hits = 0;
        bool off = false;
    };

    SIDECAR_ALWAYS_INLINE static std::uint64_t load64(const char* p) noexcept {
        std::uint64_t v; std::memcpy(&v, p, 8); return v;
    }
    SIDECAR_ALWAYS_INLINE static std::uint64_t load32(const char* p) noexcept {
        std::uint32_t v; std::memcpy(&v, p, 4); return v;
    }

    SIDECAR_ALWAYS_INLINE std::int64_t cached_id(const pstree::StringInternTable& ids,
                                                 std::size_t slot, std::string_view value) {
        id_cache_slot& c = m_id_cache[slot];
        const std::size_t n = value.size();
        if (c.off || n > 16) return ids.idForEvent(value);
        const char* p = value.data();
        std::uint64_t a = 0, b = 0;
        if (n >= 8) {
            a = load64(p);
            b = load64(p + n - 8);
        } else if (n >= 4) {
            a = (load32(p) << 32) | load32(p + n - 4);
        } else if (n > 0) {
            const auto* u = reinterpret_cast<const unsigned char*>(p);
            a = (std::uint64_t{u[0]} << 16) | (std::uint64_t{u[n >> 1]} << 8) | u[n - 1];
        }
        const std::uint64_t mix = (a ^ (b * 0x9e3779b97f4a7c15ULL) ^ n) * 0xbf58476d1ce4e5b9ULL;
        id_cache_entry& e = c.entries[mix >> (64 - kCacheBits)];
        ++c.lookups;
        if (e.n == n && e.a == a && e.b == b) {
            ++c.hits;
            return e.id;
        }
        const std::int64_t id = ids.idForEvent(value);
        e = id_cache_entry{a, b, static_cast<std::uint32_t>(n), id};
        if (c.lookups == kProbeWindow && c.hits < kProbeWindow / 2) c.off = true;
        return id;
    }

public:

private:
    // The next pair to fill: one kept from an earlier row, or a new one.
    SIDECAR_ALWAYS_INLINE pstree::IndexedEventPair& next_pair(std::size_t slot) {
        pstree::IndexedEventPair& pair =
            m_used < m_event.size() ? m_event[m_used] : m_event.emplace_back();
        ++m_used;
        pair.index = slot;
        return pair;
    }

    // A name outside PSTDynamic's schema is dropped here; PSTDynamic ignored such a pair
    // anyway (no subscription can reference one - insertSubscription rejects that).
    void push(std::string_view name, pstree::Value value) {
        if (const std::size_t* slot = m_slots.find(name)) {
            next_pair(*slot).val = std::move(value);
        }
    }

    const small_attr_map<std::size_t>& m_slots;
    const std::vector<const pstree::StringInternTable*>& m_string_ids;
    pstree::IndexedEvent m_event;
    std::size_t m_used = 0; // pairs of m_event populated since the last reset()
    std::unique_ptr<id_cache_slot[]> m_id_cache; // by slot; see enable_string_id_cache()
};

} // namespace sidecar

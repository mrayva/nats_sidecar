#pragma once

// pstree's event_sink, in a header (it used to live in matching_engine.cpp) so that
// populate_event_planned()'s direct Arrow path (event_bridge.hpp) can fill it through its inline
// assign() instead of one virtual with_*_at() call per cell. Reached via event_sink::as_pstree().

#include "matching_engine.hpp"
#include <pstree/pst_dynamic.hpp>
#include <cstddef>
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
            assign<std::int64_t>(slot, ids->idForEvent(value));
        } else {
            assign<std::string>(slot, value);
        }
    }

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
};

} // namespace sidecar

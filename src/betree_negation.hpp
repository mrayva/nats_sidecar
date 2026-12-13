#pragma once

#include <string>

namespace sidecar {

// Aligns be-tree's `not` with a-tree's and pstree's: a negated condition on an ABSENT attribute
// is false, not true.
//
// be-tree evaluates every predicate two-valued - a predicate on a missing attribute is simply
// false - so `not (x > 10)` is TRUE for an event without x. a-tree evaluates three-valued
// (Kleene: the predicate is "unknown", and so is its negation, which never matches), and pstree
// pushes negation down to its atoms where a missing attribute fails either polarity - the same
// answer. This rewrite gives be-tree that answer too, without touching its evaluator:
//
//   - negation is pushed down to the atoms (De Morgan over and/or, double negation cancels,
//     `true`/`false` flip, `is null` <-> `is not null`);
//   - each negated atom is guarded by the presence of every attribute it reads:
//     `not (x > 10)` -> `(x is not null and not (x > 10))`.
//
// After the push-down the formula has no `not` above an and/or, so evaluating it with "missing
// attribute => atom false" is exactly Kleene semantics with "unknown => no match" at the top -
// which is what a-tree and pstree do.
//
// Returns `expr` unchanged when it contains no `not` at all (the common case - zero rewrite
// risk), when it doesn't parse (be-tree's own insert reports the error), or when it contains a
// node this rewrite can't re-emit faithfully (special expressions such as geo/segment/frequency
// caps, integer-enum equality) - those keep be-tree's native two-valued semantics.
std::string align_betree_negation(const std::string& expr);

} // namespace sidecar

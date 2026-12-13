#include "betree_negation.hpp"

// ast.h/value.h wrap their own declarations in extern "C" - see pstree_dialect.cpp.
#include <ast.h>
#include <value.h>

#include <charconv>
#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

// be-tree's raw, reentrant bison/flex parser (parser.y) - text to AST only, with none of
// betree_make_sub()'s config binding, so nothing is registered in any tree's shared state.
extern "C" int parse(const char* text, struct ast_node** node);

namespace sidecar {

namespace {

struct ast_deleter {
    void operator()(struct ast_node* n) const { if (n != nullptr) free_ast_node(n); }
};

// Thrown (internally only) when a node can't be re-emitted faithfully; the caller then keeps
// the original expression.
struct unprintable {};

bool contains_not(const struct ast_node* node) {
    if (node->type != AST_TYPE_BOOL_EXPR) return false;
    const auto& b = node->bool_expr;
    switch (b.op) {
        case AST_BOOL_NOT: return true;
        case AST_BOOL_AND:
        case AST_BOOL_OR: return contains_not(b.binary.lhs) || contains_not(b.binary.rhs);
        default: return false;
    }
}

void emit_int(std::string& out, int64_t v) { out += std::to_string(v); }

// be-tree's lexer only accepts `-?[0-9]+\.[0-9]*` floats (no exponent), read back via atof -
// so emit fixed notation, shortest form that round-trips, always with a '.'.
void emit_float(std::string& out, double v) {
    char buf[512];
    auto res = std::to_chars(buf, buf + sizeof(buf), v, std::chars_format::fixed);
    if (res.ec != std::errc{}) throw unprintable{};
    std::string_view s(buf, static_cast<std::size_t>(res.ptr - buf));
    out += s;
    if (s.find('.') == std::string_view::npos) out += ".0";
}

// The lexer stores a string literal's raw text between its quotes, escapes untouched, so
// re-quoting reproduces the identical token. A literal originally in single quotes may hold an
// unescaped '"' (and vice versa), so pick the quote character that can't occur unescaped.
void emit_string(std::string& out, const char* raw) {
    bool has_bare_dquote = false;
    for (const char* p = raw; *p != '\0'; ++p) {
        if (*p == '\\' && p[1] != '\0') { ++p; continue; }
        if (*p == '"') { has_bare_dquote = true; break; }
    }
    const char q = has_bare_dquote ? '\'' : '"';
    out += q;
    out += raw;
    out += q;
}

void emit_int_list(std::string& out, const struct betree_integer_list* list) {
    out += '(';
    for (std::size_t i = 0; i < list->count; ++i) {
        if (i) out += ", ";
        emit_int(out, list->integers[i]);
    }
    out += ')';
}

void emit_string_list(std::string& out, const struct betree_string_list* list) {
    out += '(';
    for (std::size_t i = 0; i < list->count; ++i) {
        if (i) out += ", ";
        emit_string(out, list->strings[i].string);
    }
    out += ')';
}

// Emits a leaf predicate verbatim (positive polarity) and collects every attribute it reads.
void emit_atom(std::string& out, const struct ast_node* node, std::vector<const char*>& attrs) {
    switch (node->type) {
        case AST_TYPE_COMPARE_EXPR: {
            const auto& c = node->compare_expr;
            attrs.push_back(c.attr_var.attr);
            out += c.attr_var.attr;
            switch (c.op) {
                case AST_COMPARE_LT: out += " < "; break;
                case AST_COMPARE_LE: out += " <= "; break;
                case AST_COMPARE_GT: out += " > "; break;
                case AST_COMPARE_GE: out += " >= "; break;
            }
            if (c.value.value_type == AST_COMPARE_VALUE_INTEGER) emit_int(out, c.value.integer_value);
            else emit_float(out, c.value.float_value);
            return;
        }
        case AST_TYPE_EQUALITY_EXPR: {
            const auto& e = node->equality_expr;
            attrs.push_back(e.attr_var.attr);
            out += e.attr_var.attr;
            out += (e.op == AST_EQUALITY_EQ) ? " = " : " <> ";
            switch (e.value.value_type) {
                case AST_EQUALITY_VALUE_INTEGER: emit_int(out, e.value.integer_value); return;
                case AST_EQUALITY_VALUE_FLOAT: emit_float(out, e.value.float_value); return;
                case AST_EQUALITY_VALUE_STRING: emit_string(out, e.value.string_value.string); return;
                case AST_EQUALITY_VALUE_INTEGER_ENUM: throw unprintable{};
            }
            throw unprintable{};
        }
        case AST_TYPE_SET_EXPR: {
            const auto& s = node->set_expr;
            switch (s.left_value.value_type) {
                case AST_SET_LEFT_VALUE_INTEGER: emit_int(out, s.left_value.integer_value); break;
                case AST_SET_LEFT_VALUE_STRING: emit_string(out, s.left_value.string_value.string); break;
                case AST_SET_LEFT_VALUE_VARIABLE:
                    attrs.push_back(s.left_value.variable_value.attr);
                    out += s.left_value.variable_value.attr;
                    break;
            }
            out += (s.op == AST_SET_IN) ? " in " : " not in ";
            switch (s.right_value.value_type) {
                case AST_SET_RIGHT_VALUE_INTEGER_LIST: emit_int_list(out, s.right_value.integer_list_value); break;
                case AST_SET_RIGHT_VALUE_STRING_LIST: emit_string_list(out, s.right_value.string_list_value); break;
                case AST_SET_RIGHT_VALUE_VARIABLE:
                    attrs.push_back(s.right_value.variable_value.attr);
                    out += s.right_value.variable_value.attr;
                    break;
            }
            return;
        }
        case AST_TYPE_LIST_EXPR: {
            const auto& l = node->list_expr;
            attrs.push_back(l.attr_var.attr);
            out += l.attr_var.attr;
            switch (l.op) {
                case AST_LIST_ONE_OF: out += " one of "; break;
                case AST_LIST_NONE_OF: out += " none of "; break;
                case AST_LIST_ALL_OF: out += " all of "; break;
            }
            if (l.value.value_type == AST_LIST_VALUE_INTEGER_LIST) emit_int_list(out, l.value.integer_list_value);
            else emit_string_list(out, l.value.string_list_value);
            return;
        }
        case AST_TYPE_IS_NULL_EXPR: {
            // Only `is empty` reaches here (is null / is not null are handled by emit() itself,
            // since they never read a value and need no presence guard).
            const auto& n = node->is_null_expr;
            attrs.push_back(n.attr_var.attr);
            out += n.attr_var.attr;
            out += " is empty";
            return;
        }
        case AST_TYPE_SPECIAL_EXPR:
        case AST_TYPE_BOOL_EXPR:
            throw unprintable{};
    }
    throw unprintable{};
}

// Emits `node` in negation normal form; `negate` is the polarity pushed down from above.
void emit(std::string& out, const struct ast_node* node, bool negate) {
    if (node->type == AST_TYPE_BOOL_EXPR) {
        const auto& b = node->bool_expr;
        switch (b.op) {
            case AST_BOOL_NOT:
                emit(out, b.unary.expr, !negate);
                return;
            case AST_BOOL_AND:
            case AST_BOOL_OR: {
                // De Morgan when negated: not(A and B) = not A or not B, and vice versa.
                bool is_and = (b.op == AST_BOOL_AND) != negate;
                out += '(';
                emit(out, b.binary.lhs, negate);
                out += is_and ? " and " : " or ";
                emit(out, b.binary.rhs, negate);
                out += ')';
                return;
            }
            case AST_BOOL_LITERAL:
                out += (b.literal != negate) ? "true" : "false";
                return;
            case AST_BOOL_VARIABLE:
                if (!negate) {
                    out += b.variable.attr;
                } else {
                    out += '(';
                    out += b.variable.attr;
                    out += " is not null and not ";
                    out += b.variable.attr;
                    out += ')';
                }
                return;
        }
        throw unprintable{};
    }

    if (node->type == AST_TYPE_IS_NULL_EXPR && node->is_null_expr.type != AST_IS_EMPTY) {
        // Presence tests are two-valued already - negation just flips them.
        bool is_null = (node->is_null_expr.type == AST_IS_NULL) != negate;
        out += node->is_null_expr.attr_var.attr;
        out += is_null ? " is null" : " is not null";
        return;
    }

    std::string atom;
    std::vector<const char*> attrs;
    emit_atom(atom, node, attrs);
    if (!negate) {
        out += atom;
        return;
    }
    out += '(';
    for (const char* attr : attrs) {
        out += attr;
        out += " is not null and ";
    }
    out += "not (";
    out += atom;
    out += "))";
}

} // namespace

std::string align_betree_negation(const std::string& expr) {
    struct ast_node* raw = nullptr;
    int rc = parse(expr.c_str(), &raw);
    std::unique_ptr<struct ast_node, ast_deleter> root(raw);
    if (rc != 0 || !root) return expr;
    if (!contains_not(root.get())) return expr;

    std::string out;
    out.reserve(expr.size() * 2);
    try {
        emit(out, root.get(), false);
    } catch (const unprintable&) {
        return expr;
    }
    return out;
}

} // namespace sidecar

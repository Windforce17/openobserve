// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <http://www.gnu.org/licenses/>.

//! Conservative, bounded recognition shared by the index and core scan.

use std::sync::Arc;

use anyhow::Context as _;
use datafusion::{
    arrow::datatypes::DataType,
    logical_expr::Operator,
    physical_plan::{
        PhysicalExpr,
        expressions::{BinaryExpr, Column, Literal},
    },
    scalar::ScalarValue,
};

const MAX_OR_TERMS: usize = 1024;
const MAX_LITERAL_BYTES: usize = 256 * 1024;
const MAX_PREFIX_BYTES: usize = 4096;

pub(crate) fn string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

pub(crate) fn string_literal(value: &ScalarValue) -> Option<&str> {
    match value {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s),
        _ => None,
    }
}

/// Recognize a complete OR of direct, same-column equalities. Never discard
/// an unknown arm: that would turn the candidate set into a subset.
/// Casts, NULLs and mixed literal types fail open. Work and scratch storage
/// have hard limits even for a left-deep expression. No values are copied.
pub(crate) fn equal_or_literals(
    expr: &Arc<dyn PhysicalExpr>,
) -> Option<(&Column, Vec<&ScalarValue>)> {
    if expr.downcast_ref::<BinaryExpr>()?.op() != &Operator::Or {
        return None;
    }
    let mut stack = vec![expr];
    let mut column: Option<&Column> = None;
    let mut values: Vec<&ScalarValue> = Vec::new();
    let mut visited = 0;
    let mut bytes = 0;
    while let Some(expr) = stack.pop() {
        visited += 1;
        if visited > MAX_OR_TERMS * 2 - 1 {
            return None;
        }
        let binary = expr.downcast_ref::<BinaryExpr>()?;
        match binary.op() {
            Operator::Or => {
                stack.push(binary.right());
                stack.push(binary.left());
            }
            Operator::Eq => {
                let (col, lit) = if let (Some(col), Some(lit)) = (
                    binary.left().downcast_ref::<Column>(),
                    binary.right().downcast_ref::<Literal>(),
                ) {
                    (col, lit)
                } else {
                    (
                        binary.right().downcast_ref::<Column>()?,
                        binary.left().downcast_ref::<Literal>()?,
                    )
                };
                let value = lit.value();
                if value.is_null()
                    || column.is_some_and(|c| c.name() != col.name() || c.index() != col.index())
                    || values
                        .first()
                        .is_some_and(|v| v.data_type() != value.data_type())
                {
                    return None;
                }
                bytes += string_literal(value).map_or(0, str::len);
                if bytes > MAX_LITERAL_BYTES || values.len() == MAX_OR_TERMS {
                    return None;
                }
                column = Some(col);
                values.push(value);
            }
            _ => return None,
        }
    }
    Some((column?, values))
}

/// Decode only a non-empty literal followed by one or more '%' wildcards.
/// Physical LikeExpr uses Arrow's implicit backslash escape. DataFusion
/// rejects other ESCAPE characters before creating this expression. Escaped
/// '%', '_' and '\\' are literal bytes; unknown escapes deliberately fail open.
/// A trailing escape, an interior wildcard or '_' wildcard is not a prefix.
pub(crate) fn like_prefix(pattern: &str) -> Option<String> {
    if pattern.len() > MAX_PREFIX_BYTES {
        return None;
    }
    let mut chars = pattern.chars();
    let mut prefix = String::new();
    while let Some(ch) = chars.next() {
        match ch {
            '%' => return (!prefix.is_empty() && chars.all(|c| c == '%')).then_some(prefix),
            '_' => return None,
            '\\' => match chars.next()? {
                escaped @ ('%' | '_' | '\\') => prefix.push(escaped),
                _ => return None,
            },
            ch => prefix.push(ch),
        }
    }
    None
}

/// Exclusive UTF-8 upper bound of a prefix. Increment a Unicode scalar,
/// not a byte, and skip the surrogate range. UTF-8 preserves scalar order.
/// An all-U+10FFFF prefix has no finite upper bound; its lower bound is safe.
pub(crate) fn prefix_upper_bound(prefix: &str) -> Option<String> {
    for (offset, ch) in prefix.char_indices().rev() {
        let next = match ch {
            '\u{10ffff}' => continue,
            '\u{d7ff}' => '\u{e000}',
            _ => char::from_u32(u32::from(ch) + 1)?,
        };
        let mut upper = prefix[..offset].to_string();
        upper.push(next);
        return Some(upper);
    }
    None
}

/// Rebuild LIKE without treating literal wildcard or escape characters as
/// operators. This is also used when a file cannot serve a prefix index.
pub(crate) fn prefix_pattern(prefix: &str) -> String {
    let mut pattern = String::with_capacity(prefix.len() + 1);
    for ch in prefix.chars() {
        if matches!(ch, '%' | '_' | '\\') {
            pattern.push('\\');
        }
        pattern.push(ch);
    }
    pattern.push('%');
    pattern
}

/// Split a case-sensitive SQL LIKE pattern into its unescaped literal segments
/// separated by unescaped `%` or `_` wildcards. Arrow's implicit `\` escape
/// decodes `\%`, `\_`, and `\\`; unknown or trailing escapes fail open (`None`).
pub(crate) fn like_literal_segments(pattern: &str) -> Option<Vec<String>> {
    if pattern.len() > MAX_PREFIX_BYTES {
        return None;
    }
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '%' | '_' => {
                if !current.is_empty() {
                    segments.push(std::mem::take(&mut current));
                }
            }
            '\\' => match chars.next()? {
                escaped @ ('%' | '_' | '\\') => current.push(escaped),
                _ => return None,
            },
            ch => current.push(ch),
        }
    }
    if !current.is_empty() {
        segments.push(current);
    }
    (!segments.is_empty()).then_some(segments)
}

/// Whether `prefix` can be a prefix of any Rust/Arrow integer or floating-point
/// decimal text (optional sign, digits, at most one `.`, optional exponent).
/// Rejects multi-dot IPv4 prefixes like `"199.201."` / `"172.31."` and
/// hyphenated strings like `"2026-11"` that can never be formatted from a number.
fn is_numeric_prefix(prefix: &str) -> bool {
    let bytes = prefix.as_bytes();
    if bytes.is_empty() {
        return true;
    }
    let mut i = 0;
    if matches!(bytes[i], b'+' | b'-') {
        i += 1;
    }
    let mut saw_digit = false;
    let mut saw_dot = false;
    let mut saw_exp = false;
    let mut exp_sign_allowed = false;
    while i < bytes.len() {
        match bytes[i] {
            b'0'..=b'9' => {
                saw_digit = true;
                exp_sign_allowed = false;
            }
            b'.' if !saw_dot && !saw_exp => {
                saw_dot = true;
            }
            b'e' | b'E' if saw_digit && !saw_exp => {
                saw_exp = true;
                exp_sign_allowed = true;
            }
            b'+' | b'-' if exp_sign_allowed => {
                exp_sign_allowed = false;
            }
            _ => return false,
        }
        i += 1;
    }
    true
}

/// Numbers/bools can be indexed before the writer casts the docs column to
/// strings. FTS emits no tokens for them; raw terms use numeric tags. A string
/// docs schema alone is therefore insufficient. Refuse predicates that could
/// match their text, including float specials, instead of trusting that schema.
pub(crate) fn may_match_scalar_text(value: &str, prefix: bool) -> bool {
    if prefix {
        if value.is_empty() || is_numeric_prefix(value) {
            return true;
        }
        let lower = value.to_ascii_lowercase();
        return [
            "true",
            "false",
            "nan",
            "inf",
            "infinity",
            "+inf",
            "+infinity",
            "-inf",
            "-infinity",
            "+nan",
            "-nan",
        ]
        .iter()
        .any(|scalar| scalar.starts_with(&lower));
    }
    if value.parse::<f64>().is_ok() {
        return true;
    }
    let lower = value.to_ascii_lowercase();
    matches!(lower.as_str(), "true" | "false")
}

/// Whether a literal substring segment could occur inside a formatted number
/// or boolean string (used to fail open on numeric-drifted files for LIKE supersets).
pub(crate) fn may_match_scalar_substring(segment: &str) -> bool {
    if segment.is_empty() {
        return true;
    }
    if segment
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
    {
        return true;
    }
    let lower = segment.to_ascii_lowercase();
    // Signed forms cover "-inf", "+inf", "-nan", "+nan", "inf", "nan", "infinity".
    ["true", "false", "-nan", "+nan", "-infinity", "+infinity"]
        .iter()
        .any(|scalar| scalar.contains(&lower))
}

/// Per-conjunct stored-type and writer-coverage proof for newly extracted
/// OR / LIKE paths. Checking per conjunct lets safe siblings in a top-level AND
/// continue pruning files and rows while only unsafe conjuncts skip and fall
/// back to DataFusion re-filtering.
/// Per-arm safety check for positive `Condition::Or` evaluation.
///
/// Unlike whole-conjunct checks, an `Absent` arm on a `columns_complete` file
/// never opens the docs footer and never fails on oversize/scalar checks.
/// Present `Tokens` arms only require complete index coverage (no oversize
/// skips / partial field). Present `Term` arms enforce oversize skips and
/// scalar-text guards (for `Prefix`/`Like`/`StrMatch`; `Equal`/`In` scalar
/// literals are handled via tagged numeric superset probes in `index.rs`).
pub(crate) fn arm_candidates_safe(
    arm: &super::Condition,
    field_cap: super::FieldCap,
    reader: &vortex_index::VixReader,
    docs: &vortex_index::DocsPointReader<'_>,
) -> anyhow::Result<bool> {
    use super::{Condition, FieldCap};

    vortex_index::check_read_cancelled()?;
    match field_cap {
        FieldCap::Absent => Ok(reader.columns_complete()),
        FieldCap::Partial | FieldCap::Unservable => Ok(false),
        FieldCap::Tokens => {
            let fields = arm.term_index_fields();
            if fields.len() != 1 {
                return Ok(false);
            }
            let field = fields.iter().next().unwrap();
            if reader.field_oversize_skips(field) != 0 || reader.partial_fields().contains(field) {
                return Ok(false);
            }
            match arm {
                Condition::Prefix(..) | Condition::Like(..) | Condition::NormalizedOr(..) => {
                    conjunct_candidates_safe(arm, reader, docs)
                }
                _ => Ok(true),
            }
        }
        FieldCap::Term => {
            let fields = arm.term_index_fields();
            if fields.len() != 1 {
                return Ok(false);
            }
            let field = fields.iter().next().unwrap();
            if reader.field_oversize_skips(field) != 0 || reader.partial_fields().contains(field) {
                return Ok(false);
            }
            match arm {
                Condition::NormalizedOr(inner) => match inner.as_ref() {
                    Condition::In(_, values, false) => Ok(!values.is_empty()),
                    _ => Ok(false),
                },
                Condition::Equal(..) => Ok(true),
                Condition::In(_, values, false) => Ok(!values.is_empty()),
                Condition::NumericCmp(_, values, false, _) => Ok(!values.is_empty()),
                Condition::StrMatch(_, needle, _) => {
                    if may_match_scalar_substring(needle) {
                        return Ok(false);
                    }
                    let schema = docs
                        .schema()
                        .with_context(|| format!("cannot prove stored string type for {field:?}"))?;
                    Ok(schema
                        .field_with_name(field)
                        .is_ok_and(|f| string_type(f.data_type())))
                }
                Condition::Prefix(..) | Condition::Like(..) => {
                    conjunct_candidates_safe(arm, reader, docs)
                }
                _ => Ok(false),
            }
        }
    }
}

pub(crate) fn conjunct_candidates_safe(
    condition: &super::Condition,
    reader: &vortex_index::VixReader,
    docs: &vortex_index::DocsPointReader<'_>,
) -> anyhow::Result<bool> {
    use super::Condition;

    vortex_index::check_read_cancelled()?;
    let field = match condition {
        Condition::NormalizedOr(inner) => {
            let Condition::In(field, values, false) = inner.as_ref() else {
                return Ok(false);
            };
            if values
                .iter()
                .any(|value| may_match_scalar_text(value, false))
            {
                return Ok(false);
            }
            field
        }
        Condition::Prefix(field, prefix) => {
            if may_match_scalar_text(prefix, true) {
                return Ok(false);
            }
            field
        }
        Condition::Like(field, pattern) => {
            let Some(segments) = like_literal_segments(pattern) else {
                return Ok(false);
            };
            // Segments are ANDed: a formatted scalar can match only if EVERY
            // literal segment could appear inside a formatted number/boolean.
            if segments.iter().all(|seg| may_match_scalar_substring(seg)) {
                return Ok(false);
            }
            field
        }
        Condition::And(items) | Condition::Or(items) => {
            for item in items {
                if !conjunct_candidates_safe(item, reader, docs)? {
                    return Ok(false);
                }
            }
            return Ok(true);
        }
        Condition::Not(inner) => return conjunct_candidates_safe(inner, reader, docs),
        _ => return Ok(true),
    };
    if reader.field_oversize_skips(field) != 0 || reader.partial_fields().contains(field) {
        return Ok(false);
    }
    // On a columns-complete file, an absent field is provably NULL in every row
    // (never hidden in `_source` and never numeric-drifted); returning true lets
    // `FieldCap::Absent` eliminate the entire file without opening the docs footer.
    if reader.columns_complete() && !reader.has_field(field) {
        return Ok(true);
    }
    let schema = docs
        .schema()
        .with_context(|| format!("cannot prove stored string type for {field:?}"))?;
    Ok(schema
        .field_with_name(field)
        .is_ok_and(|f| string_type(f.data_type())))
}

/// Apply only to newly extracted paths. No row/column decoding: the detached
/// footer supplies the actual stored type and is released after this check.
/// Older files without a type proof, oversize omissions, and numeric drift
/// all fail open. Legacy IN/equality behavior is intentionally unchanged.
#[cfg(test)]
pub(crate) fn file_candidates_safe(
    condition: &super::IndexCondition,
    reader: &vortex_index::VixReader,
) -> anyhow::Result<bool> {
    let docs = reader.detached_docs();
    for conjunct in &condition.conditions {
        if !conjunct_candidates_safe(conjunct, reader, &docs)? {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests;

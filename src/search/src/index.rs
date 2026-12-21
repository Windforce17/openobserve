// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

use std::{
    fmt::{self, Debug, Formatter},
    sync::Arc,
};

use config::{
    get_config, meta::inverted_index::UNKNOWN_NAME, text_tokenizer::o2_collect_search_tokens,
};
use datafusion::{
    arrow::datatypes::{DataType, SchemaRef},
    config::ConfigOptions,
    logical_expr::Operator,
    physical_expr::{ScalarFunctionExpr, conjunction},
    physical_plan::{
        PhysicalExpr,
        expressions::{
            BinaryExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr, Literal,
            NotExpr,
        },
    },
    scalar::ScalarValue,
};
use hashbrown::{HashMap, HashSet};
use vortex_index::{
    VixQuery, canonical_f32_text, canonical_f64_text, canonical_i64_text, canonical_u64_text,
    numeric_value_token,
};

pub(crate) mod pruning;

/// Historical prefix kept in `to_query()` cache keys for match_all
/// conditions — only a stable cache-key label (no `_all` field exists).
const MATCH_ALL_QUERY_PREFIX: &str = "_all";

use super::datafusion::udf::fuzzy_match_udf;
use crate::datafusion::udf::{
    MATCH_FIELD_IGNORE_CASE_UDF_NAME, MATCH_FIELD_UDF_NAME, STR_MATCH_UDF_IGNORE_CASE_NAME,
    STR_MATCH_UDF_NAME,
    match_all_udf::{FUZZY_MATCH_ALL_UDF_NAME, MATCH_ALL_UDF_NAME},
    str_match_udf,
};

/// Error marker: every AND condition was skipped, no per-file query could be
/// built (the caller keeps the file and re-applies the DataFusion filter).
/// A typed error so the per-file retry logic can tell this deterministic
/// outcome apart from transient IO failures.
#[derive(Debug)]
pub struct AllConditionsSkipped;

impl fmt::Display for AllConditionsSkipped {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "All AND conditions are failed to generate vix query")
    }
}

impl std::error::Error for AllConditionsSkipped {}

/// Per-file capability of a named field for term-index lookups, reported by
/// the closure [`IndexCondition::to_vix_query`] takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldCap {
    /// The field's raw whole values are term-indexed in this file
    /// (`VixReader::has_term_capability`): conditions on it map to index
    /// queries directly.
    Term,
    /// The field is full-text indexed in this file (`VixReader::fts_fields`):
    /// its values are token-indexed, never whole values. An equality / IN
    /// on it maps to the field-scoped AND of the value's tokens — a SUPERSET
    /// of the exact predicate, so the condition still counts as skipped
    /// (`has_skipped`, DataFusion filter re-applied) but the index narrows
    /// the candidates and an absent token eliminates the file exactly.
    /// A `str_match` on it is served the same way — the field-scoped AND of
    /// the needle's token-level leaves ([`Condition::fts_superset_query`]).
    /// Like `match_all`, it
    /// inherits the token index's one blind spot: a needle hiding inside a
    /// token the tokenizer dropped for length (64+ bytes) is not found —
    /// the accepted contract of full-text search here (owner call
    /// 2026-10-07: inexact results are fine, the 64-byte cap stays for
    /// index-build throughput). A `LIKE 'prefix%'` on it narrows to the
    /// tokens that are complete inside the prefix, and an OR / AND tree of
    /// such conditions on this one field combines its arms' supersets.
    /// Every other shape on the field is skipped like
    /// [`FieldCap::Unservable`].
    Tokens,
    /// The file carries the field, but the term index cannot decide
    /// conditions on it: column-store/numeric storage, an internal column,
    /// or a failed probe. Skip them and re-apply the DataFusion filter
    /// (`has_skipped`).
    Unservable,
    /// The field's value terms are INCOMPLETE in this file (the writer
    /// skipped at least one value: oversize raw value, field-id overflow,
    /// type drift — `partial_fields`). Value-term lookups may miss
    /// documents, so conditions on it are skipped like
    /// [`FieldCap::Unservable`] — at CONJUNCT granularity, which is
    /// superset-safe under the top-level AND with the filter re-applied
    /// (#32; the old whole-file bail burned minutes discovering per-file
    /// ineligibility). Key terms are complete even on partial fields, so
    /// `IS [NOT] NULL` never consults this capability.
    Partial,
    /// No document of this file carries the field at all (no key term in
    /// the dictionary): it is NULL in every row. Conditions that can never
    /// be TRUE on all-NULL input map to [`VixQuery::Nothing`] — an EXACT
    /// empty result that eliminates the file without a scan.
    Absent,
}

/// How the per-file index serves one conjunct of an [`IndexCondition`]
/// (see [`IndexCondition::to_vix_query_detailed`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConjunctVerdict {
    /// The query answers it exactly: a term-indexed field, or an absence
    /// proof (`Nothing`).
    Exact,
    /// In the query, but as a superset (the token AND of an equality / IN
    /// on a token-indexed field, the token-decomposed superset of a
    /// `str_match` on one, the complete tokens of a `LIKE 'prefix%'` on
    /// one, or an OR / AND tree of those): the filter is re-applied.
    Superset,
    /// In the query as its token AND, which is a superset of the SQL
    /// substring predicate by construction (a multi-word `match_all`,
    /// [`Condition::can_remove_filter`] false).
    Phrase,
    /// Not in the query at all (the file cannot serve it): the filter is
    /// re-applied.
    Skipped,
}

// note the condition in IndexCondition is connection by AND operator
#[derive(Default, Clone, Hash, Eq, PartialEq)]
pub struct IndexCondition {
    pub conditions: Vec<Condition>,
}

impl IndexCondition {
    pub fn new() -> Self {
        IndexCondition {
            conditions: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.conditions.is_empty()
    }

    pub fn add_condition(&mut self, condition: Condition) {
        self.conditions.push(condition);
    }
}

impl Debug for IndexCondition {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_query())
    }
}

impl IndexCondition {
    // this only use for display the query
    pub fn to_query(&self) -> String {
        self.conditions
            .iter()
            .map(|condition| condition.to_query())
            .collect::<Vec<_>>()
            .join(" AND ")
    }

    // get the vix query for the index condition
    // Returns (query, has_skipped):
    //   has_skipped = true means some conditions were skipped because the
    //   index of this file cannot decide them — the field is carried by the
    //   file but not raw-value term-indexed ([`FieldCap::Unservable`]:
    //   numeric / column-store-only storage; [`FieldCap::Tokens`] in a
    //   shape [`Condition::fts_superset_query`] has no token superset
    //   for), or an absent field
    //   appears in a shape whose truth does not hinge on it alone (e.g. OR
    //   with a servable predicate). The caller must keep the DataFusion
    //   filter so that the skipped predicates are still evaluated.
    //
    //   An equality / IN on a [`FieldCap::Tokens`] field is NOT dropped:
    //   it maps to the field-scoped AND of the value's index tokens
    //   ([`Condition::fts_superset_query`]). Every row equal to the value
    //   carries all of its tokens, so the bitmap is a SUPERSET of the exact
    //   predicate — `has_skipped` is still set (filter re-applied), but the
    //   candidates shrink from "every row of the other conjuncts" to the
    //   rows that contain the whole phrase, and a value whose tokens are
    //   absent from the file eliminates it exactly (and cacheably).
    //
    //   A `str_match` / `str_match_ignore_case` on a [`FieldCap::Tokens`]
    //   field is served the same way: it maps to the field-scoped AND of
    //   the needle's token-level leaves ([`str_match_token_superset`]). A
    //   matching row's token sequence
    //   contains a substring equal to the needle, so its tokens satisfy the
    //   decomposition: the interior ASCII runs are whole tokens of the row,
    //   and the boundary runs are prefixes of the row's boundary tokens —
    //   unless the row's token was dropped for length (64+ bytes), the
    //   token index's accepted blind spot that `match_all` shares.
    //
    //   A `LIKE 'prefix%'` ([`Condition::Prefix`]) on a
    //   [`FieldCap::Tokens`] field maps to the field-scoped AND of the
    //   tokens that are complete inside the prefix
    //   ([`like_prefix_complete_part`]), and an OR / AND tree whose
    //   conditions all name that one field combines its arms' supersets
    //   (OR needs every arm to have one). All of these are supersets:
    //   `has_skipped` is set and the filter is re-applied.
    //
    //   A field reported [`FieldCap::Absent`] is NULL in every row of the
    //   file (no key term), so a condition that can never be TRUE on
    //   all-NULL input (SQL three-valued logic — Equal/In/StrMatch/Regex
    //   match nothing; NotEqual/NOT IN are UNKNOWN, not TRUE) maps to
    //   [`VixQuery::Nothing`]: an EXACT empty per-file result, NOT a skip —
    //   `has_skipped` stays false and the empty evaluation eliminates the
    //   file without a scan.
    //
    //   `field_cap` reports the per-file capability
    //   (`vix::field_capability`, backed by `VixReader::has_term_capability`,
    //   `VixReader::fts_fields` and the `VixReader::key_term_exists`
    //   dictionary probe).
    //   `tokenize` turns a match_all value — or an fts-field equality value
    //   — into index tokens — the canonical `vortex_index::o2_tokenize` (via
    //   `vix::index_match_all_tokens`), the same function the writer indexes
    //   with.
    //   `fulltext_servable = false` means this file cannot evaluate full-text
    //   predicates at all (an active full-text field exists as a column but
    //   is not token-indexed here, so the index would MISS rows matching only
    //   in that column — the opposite of a superset): every condition that
    //   uses full text is skipped (`has_skipped`) and the exact conjuncts
    //   still narrow the file, instead of the whole file going to the scan.
    pub fn to_vix_query(
        &self,
        trace_id: &str,
        field_cap: &dyn Fn(&str) -> FieldCap,
        tokenize: &dyn Fn(&str) -> Vec<String>,
        fulltext_servable: bool,
    ) -> anyhow::Result<(VixQuery, bool)> {
        let (query, verdicts) =
            self.to_vix_query_detailed(trace_id, field_cap, tokenize, fulltext_servable)?;
        Ok((
            query,
            verdicts.iter().any(|verdict| {
                matches!(
                    verdict,
                    ConjunctVerdict::Skipped | ConjunctVerdict::Superset
                )
            }),
        ))
    }

    /// [`Self::to_vix_query`] with the per-conjunct verdict (one per entry of
    /// `self.conditions`, in order). The row-id contract re-applies the
    /// filter when any conjunct is `Skipped` or `Superset` (that is
    /// `to_vix_query`'s `has_skipped`); an aggregate residual re-evaluates
    /// every conjunct that is not [`ConjunctVerdict::Exact`] — including
    /// [`ConjunctVerdict::Phrase`], whose index form is in the query but is a
    /// superset by construction.
    pub fn to_vix_query_detailed(
        &self,
        trace_id: &str,
        field_cap: &dyn Fn(&str) -> FieldCap,
        tokenize: &dyn Fn(&str) -> Vec<String>,
        fulltext_servable: bool,
    ) -> anyhow::Result<(VixQuery, Vec<ConjunctVerdict>)> {
        self.to_vix_query_detailed_with_guard(
            trace_id,
            field_cap,
            tokenize,
            fulltext_servable,
            &|_| true,
        )
    }

    /// [`Self::to_vix_query_detailed`] with a per-conjunct safety guard
    /// (`conjunct_safe(idx)`). Unsafe conjuncts emit [`ConjunctVerdict::Skipped`]
    /// (triggering DataFusion filter-back) while safe siblings in the top-level
    /// AND continue narrowing the file.
    pub fn to_vix_query_detailed_with_guard(
        &self,
        trace_id: &str,
        field_cap: &dyn Fn(&str) -> FieldCap,
        tokenize: &dyn Fn(&str) -> Vec<String>,
        fulltext_servable: bool,
        conjunct_safe: &dyn Fn(usize) -> bool,
    ) -> anyhow::Result<(VixQuery, Vec<ConjunctVerdict>)> {
        self.to_vix_query_detailed_with_arm_guard(
            trace_id,
            field_cap,
            tokenize,
            fulltext_servable,
            conjunct_safe,
            false,
            &|_, _| true,
        )
    }

    /// Like [`Self::to_vix_query_detailed_with_guard`], plus per-arm evaluation
    /// for positive top-level `Condition::Or` conjuncts:
    /// - `FieldCap::Absent` arms that can never be TRUE when NULL are dropped
    ///   when `drop_absent_or_arms` is true (caller proved `columns_complete`),
    ///   including numeric-looking string literals;
    /// - `FieldCap::Tokens` arms (e.g. `str_match(body, ...)`) narrow via
    ///   [`Condition::fts_superset_query`] as [`ConjunctVerdict::Superset`];
    /// - `FieldCap::Term` arms with scalar-looking string literals probe both
    ///   the raw string and canonical tagged numeric/bool tokens as
    ///   [`ConjunctVerdict::Superset`] so schema-drifted rows are never missed;
    /// - any unservable or unsafe arm fails the entire `OR` open to `Skipped`.
    #[allow(clippy::too_many_arguments)]
    pub fn to_vix_query_detailed_with_arm_guard(
        &self,
        trace_id: &str,
        field_cap: &dyn Fn(&str) -> FieldCap,
        tokenize: &dyn Fn(&str) -> Vec<String>,
        fulltext_servable: bool,
        conjunct_safe: &dyn Fn(usize) -> bool,
        drop_absent_or_arms: bool,
        arm_safe: &dyn Fn(&Condition, FieldCap) -> bool,
    ) -> anyhow::Result<(VixQuery, Vec<ConjunctVerdict>)> {
        let mut exact = Vec::with_capacity(self.conditions.len());
        let mut queries: Vec<VixQuery> = Vec::with_capacity(self.conditions.len());
        for (idx, condition) in self.conditions.iter().enumerate() {
            if !conjunct_safe(idx) {
                // A positive `Condition::Or` may have failed whole-conjunct
                // checks solely because of an absent arm or scalar-looking
                // literal that per-arm conversion handles safely (with
                // `arm_safe` verifying every surviving arm).
                if matches!(condition, Condition::Or(_))
                    && let Some((query, verdict)) = convert_positive_or_per_arm(
                        condition,
                        field_cap,
                        tokenize,
                        drop_absent_or_arms,
                        arm_safe,
                    )
                {
                    queries.push(query);
                    exact.push(verdict);
                    continue;
                }
                log::debug!(
                    "[trace_id {trace_id}] to_vix_query: skipping conjunct {} due to per-file safety guard",
                    condition.to_query()
                );
                exact.push(ConjunctVerdict::Skipped);
                continue;
            }
            if !fulltext_servable && condition.uses_full_text() {
                log::debug!(
                    "[trace_id {trace_id}] to_vix_query: skipping full-text condition {}, an active full-text field is not token-indexed in this file",
                    condition.to_query()
                );
                exact.push(ConjunctVerdict::Skipped);
                continue;
            }
            // classify the fields this condition looks up in the per-file
            // term index
            let fields = condition.term_index_fields();
            let mut unservable: Option<(&String, &str)> = None;
            let mut token_superset: Option<VixQuery> = None;
            let mut absent: HashSet<String> = HashSet::new();
            for field in &fields {
                match field_cap(field) {
                    FieldCap::Term => {}
                    FieldCap::Tokens => {
                        // equality / IN narrow to the value's tokens, a
                        // str_match to the needle's decomposed token
                        // leaves, a LIKE prefix to its complete tokens, an
                        // OR / AND tree to the combination of its arms.
                        // Only for a condition on this ONE field: an arm on
                        // another field has no token superset here, and
                        // asking per field would make the verdict depend on
                        // the set's iteration order.
                        let superset = (fields.len() == 1)
                            .then(|| condition.fts_superset_query(field, tokenize))
                            .flatten();
                        match superset {
                            Some(query) => token_superset = Some(query),
                            None => unservable = Some((field, "token-indexed only")),
                        }
                        break;
                    }
                    FieldCap::Unservable => {
                        unservable = Some((field, "not term-indexed"));
                        break;
                    }
                    FieldCap::Partial => {
                        unservable = Some((field, "partial (value terms incomplete)"));
                        break;
                    }
                    FieldCap::Absent => {
                        absent.insert(field.clone());
                    }
                }
            }
            if let Some(query) = token_superset {
                log::debug!(
                    "[trace_id {trace_id}] to_vix_query: condition {} is on a token-indexed field in this file, narrowing it to the value's tokens (superset, filter re-applied)",
                    condition.to_query()
                );
                queries.push(query);
                exact.push(ConjunctVerdict::Superset);
                continue;
            }
            if let Some((missing, why)) = unservable {
                // Positive multi-field OR containing a token-indexed arm
                // (e.g. `id = 'x' OR str_match(body, 'x')`): fall through to
                // per-arm conversion instead of skipping the whole OR.
                if matches!(condition, Condition::Or(_))
                    && let Some((query, verdict)) = convert_positive_or_per_arm(
                        condition,
                        field_cap,
                        tokenize,
                        drop_absent_or_arms,
                        arm_safe,
                    )
                {
                    queries.push(query);
                    exact.push(verdict);
                    continue;
                }
                log::debug!(
                    "[trace_id {trace_id}] to_vix_query: skipping condition, field {missing} is {why} in this file"
                );
                exact.push(ConjunctVerdict::Skipped);
                continue;
            }
            if !absent.is_empty() {
                if condition.never_true_when_null(&absent) {
                    // no document of this file carries the absent field(s),
                    // so they are NULL in every row and the condition can
                    // never be TRUE: it matches nothing — exactly, so the
                    // file is eliminated instead of scanned
                    log::debug!(
                        "[trace_id {trace_id}] to_vix_query: condition on absent field(s) {absent:?} matches nothing in this file"
                    );
                    queries.push(VixQuery::Nothing);
                    exact.push(ConjunctVerdict::Exact);
                    continue;
                }
                if matches!(condition, Condition::Or(_))
                    && let Some((query, verdict)) = convert_positive_or_per_arm(
                        condition,
                        field_cap,
                        tokenize,
                        drop_absent_or_arms,
                        arm_safe,
                    )
                {
                    queries.push(query);
                    exact.push(verdict);
                    continue;
                }
                // mixed shape (e.g. OR of an absent-field predicate with a
                // servable one, or a NOT over such a mix): the condition can
                // still be TRUE, keep today's skip + filter-back
                log::info!(
                    "[trace_id {trace_id}] to_vix_query: skipping condition, absent field(s) {absent:?} appear in a shape the index cannot decide"
                );
                exact.push(ConjunctVerdict::Skipped);
                continue;
            }
            match condition.to_vix_query(tokenize) {
                Ok(query) => {
                    queries.push(query);
                    // the index form of a multi-word match_all is the token
                    // AND: a superset of the substring predicate; LIKE
                    // supersets are always supersets even on raw term indexes.
                    exact.push(if condition.contains_superset_like() {
                        ConjunctVerdict::Superset
                    } else if condition.can_remove_filter() {
                        ConjunctVerdict::Exact
                    } else {
                        ConjunctVerdict::Phrase
                    });
                }
                Err(e) => {
                    log::info!(
                        "[trace_id {trace_id}] to_vix_query: skipping condition due to error: {e}"
                    );
                    exact.push(ConjunctVerdict::Skipped);
                }
            }
        }
        if queries.is_empty() {
            Err(anyhow::Error::new(AllConditionsSkipped))
        } else if queries.len() == 1 {
            Ok((queries.pop().unwrap(), exact))
        } else {
            Ok((VixQuery::And(queries), exact))
        }
    }

    /// Whether evaluation needs the query's active full-text field scope.
    pub fn uses_full_text(&self) -> bool {
        self.conditions.iter().any(Condition::uses_full_text)
    }

    // get the fields use for search in datafusion(for add filter back logical)
    pub fn get_schema_fields(&self, fst_fields: &[String]) -> HashSet<String> {
        self.conditions
            .iter()
            .fold(HashSet::new(), |mut acc, condition| {
                acc.extend(condition.get_schema_fields(fst_fields));
                acc
            })
    }

    pub fn get_schema_projection(&self, schema: SchemaRef, fst_fields: &[String]) -> Vec<usize> {
        let fields = self.get_schema_fields(fst_fields);
        let mut projection = Vec::with_capacity(fields.len());
        for field in fields.iter() {
            if let Ok(index) = schema.index_of(field) {
                projection.push(index);
            }
        }
        projection
    }

    pub fn to_physical_expr(
        &self,
        schema: &arrow_schema::Schema,
        fst_fields: &[String],
    ) -> Result<Arc<dyn PhysicalExpr>, anyhow::Error> {
        Ok(conjunction(
            self.conditions
                .iter()
                .map(|condition| condition.to_physical_expr(schema, fst_fields))
                .collect::<Result<Vec<_>, _>>()?,
        ))
    }

    pub fn can_remove_filter(&self) -> bool {
        self.conditions
            .iter()
            .all(|condition| condition.can_remove_filter())
    }

    // use for check if the index condition is only
    // for the condition that query without filter
    pub fn is_condition_all(&self) -> bool {
        self.conditions.len() == 1 && matches!(self.conditions[0], Condition::All())
    }

    /// M16 §4: the single positive numeric equality/IN conjunct (`f = v` /
    /// `f IN (...)`, [`Condition::NumericCmp`] non-negated) when it is the
    /// WHOLE condition — the shape the chunk-stats-decided count arms can
    /// serve when the term index cannot.
    pub fn single_numeric_eq(&self) -> Option<(&str, &[String], NumericKind)> {
        if self.conditions.len() != 1 {
            return None;
        }
        match &self.conditions[0] {
            Condition::NumericCmp(field, values, false, kind) if !values.is_empty() => {
                Some((field.as_str(), values.as_slice(), *kind))
            }
            _ => None,
        }
    }

    // use for the simple histogram RANK fast path: the single `field = value` term
    pub fn single_equal_term(&self) -> Option<(String, String)> {
        if self.conditions.len() == 1
            && let Condition::Equal(field, value) = &self.conditions[0]
        {
            Some((field.clone(), value.clone()))
        } else {
            None
        }
    }
}

/// How a numeric/bool-typed comparison probes the term index — decided by
/// the field's REGISTRY type at extraction, because the scan-side ground
/// truth differs per projection (`json_get_int` rejects floats and coerces
/// int-parseable strings; `json_get_float` coerces ints, floats and
/// f64-parseable strings; `json_get_bool` accepts booleans and
/// "true"/"false" strings).
#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub enum NumericKind {
    /// Int/UInt registry types: probe the canonical integer term only —
    /// float-stored rows project to NULL under `json_get_int`, so their
    /// `x.0` terms must NOT match.
    Int,
    /// Float registry types: probe the union of the float (ryu) form and,
    /// for integral values, the integer (itoa) form — `json_get_float`
    /// coerces both JSON spellings to the same value.
    Float,
    /// Boolean registry type: probe "true"/"false".
    Bool,
}

/// The [`NumericKind`] of a registry field type; `None` = string semantics.
pub fn numeric_kind_of(data_type: &DataType) -> Option<NumericKind> {
    match data_type {
        DataType::Boolean => Some(NumericKind::Bool),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Some(NumericKind::Int),
        DataType::Float32 | DataType::Float64 => Some(NumericKind::Float),
        _ => None,
    }
}

// single condition
#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub enum Condition {
    // field, value
    Equal(String, String),
    // field, value
    NotEqual(String, String),
    // field, value, case_sensitive
    StrMatch(String, String, bool),
    // field, decoded literal prefix (case-sensitive LIKE; filter retained)
    Prefix(String, String),
    // field, raw SQL LIKE pattern with '_' or interior '%' (case-sensitive,
    // non-negated; index evaluates a literal-segment superset, filter ALWAYS retained)
    Like(String, String),
    // field, values, negated
    In(String, Vec<String>, bool),
    // Preserve OR provenance so per-file guards never change legacy IN behavior.
    NormalizedOr(Box<Condition>),
    // numeric/bool-typed comparison on a numeric/bool REGISTRY field:
    // field, normalized literal texts (one for =/!=, several for IN),
    // negated, kind. Probes the union of the canonical value-term forms
    // (tagged) plus the same texts as raw string terms (canonically-spelled
    // string-stored drift rows, which the scan-side json_get coercion also
    // matches).
    NumericCmp(String, Vec<String>, bool, NumericKind),
    // field, pattern
    Regex(String, String),
    // field: the flattened path has a (non-null) value — answered from the
    // core-file key terms as [`VixQuery::KeyExists`]
    IsNotNull(String),
    // field: the flattened path is NULL for the row — writers omit null
    // values from `_source` AND key terms (absent == null), so this is
    // EXACTLY the complement of the key term: [`VixQuery::Not(KeyExists)`].
    // A file lacking the field entirely matches EVERY row.
    IsNull(String),
    // term
    MatchAll(String),
    // term, distance
    FuzzyMatchAll(String, u8),
    All(),
    // n-ary so a long OR/AND chain (UI-generated `a=1 OR a=2 OR ...`,
    // expanded IN) does not recurse one level per term; constructors keep
    // ≥ 2 children — a 1-child vec is normalized to the child itself
    Or(Vec<Condition>),
    And(Vec<Condition>),
    Not(Box<Condition>),
}

impl Condition {
    // this only use for display the query
    pub fn to_query(&self) -> String {
        match self {
            Condition::NormalizedOr(inner) => format!("or_in({})", inner.to_query()),
            Condition::Equal(field, value) => format!("{field}={value}"),
            Condition::NotEqual(field, value) => format!("{field}!={value}"),
            Condition::Prefix(field, value) => format!("prefix({field}, {value:?})"),
            Condition::Like(field, pattern) => format!("like({field}, {pattern:?})"),
            Condition::StrMatch(field, value, case_sensitive) => {
                if *case_sensitive {
                    format!("str_match({field}, '{value}')")
                } else {
                    format!("str_match_ignore_case({field}, '{value}')")
                }
            }
            Condition::In(field, values, negated) => {
                if *negated {
                    format!("{} NOT IN ({})", field, values.join(","))
                } else {
                    format!("{} IN ({})", field, values.join(","))
                }
            }
            // the `num:` prefix keeps cache keys distinct from a string
            // In/Equal over the same texts (different probe semantics)
            Condition::NumericCmp(field, values, negated, kind) => format!(
                "num:{field}{}({}) [{kind:?}]",
                if *negated { " NOT IN " } else { " IN " },
                values.join(",")
            ),
            Condition::Regex(field, value) => format!("{field}=~{value}"),
            Condition::IsNotNull(field) => format!("{field} IS NOT NULL"),
            Condition::IsNull(field) => format!("{field} IS NULL"),
            Condition::MatchAll(value) => {
                let tokens = o2_collect_search_tokens(value);
                format!("({MATCH_ALL_QUERY_PREFIX}:{value}):({tokens:?})")
            }
            Condition::FuzzyMatchAll(value, distance) => {
                format!("{MATCH_ALL_QUERY_PREFIX}:fuzzy({value}, {distance})")
            }
            Condition::All() => "ALL".to_string(),
            Condition::Or(items) => format!("({})", Self::join_query(items, " OR ")),
            Condition::And(items) => format!("({})", Self::join_query(items, " AND ")),
            Condition::Not(condition) => format!("NOT({})", condition.to_query()),
        }
    }

    fn join_query(items: &[Condition], sep: &str) -> String {
        items
            .iter()
            .map(|condition| condition.to_query())
            .collect::<Vec<_>>()
            .join(sep)
    }

    /// Translate one gated filter expression (see
    /// `is_expr_valid_for_index`) into a [`Condition`]. `index_fields` maps
    /// every index-eligible field to its REGISTRY type: comparisons on
    /// numeric/bool-typed fields become [`Condition::NumericCmp`] with
    /// value-normalized literals, everything else keeps string semantics.
    pub fn from_physical_expr(
        expr: &Arc<dyn PhysicalExpr>,
        index_fields: &HashMap<String, DataType>,
    ) -> Self {
        let numeric_kind = |field: &str| index_fields.get(field).and_then(numeric_kind_of);
        if get_config().common.vix_equal_or_pruning_enabled
            && let Some((column, values)) = pruning::equal_or_literals(expr)
            && index_fields
                .get(column.name())
                .is_some_and(pruning::string_type)
            && let Some(values) = values
                .into_iter()
                .map(|value| pruning::string_literal(value).map(str::to_string))
                .collect::<Option<Vec<_>>>()
        {
            return Condition::NormalizedOr(Box::new(Condition::In(
                column.name().to_string(),
                values,
                false,
            )));
        }
        if let Some(expr) = expr.downcast_ref::<BinaryExpr>() {
            match expr.op() {
                Operator::Eq | Operator::NotEq => {
                    let (field, value) = if is_physical_value(expr.left())
                        && is_physical_column(expr.right())
                    {
                        (
                            get_physical_column_name(expr.right()).to_string(),
                            get_physical_value(expr.left()),
                        )
                    } else if is_physical_value(expr.right()) && is_physical_column(expr.left()) {
                        (
                            get_physical_column_name(expr.left()).to_string(),
                            get_physical_value(expr.right()),
                        )
                    } else {
                        unreachable!()
                    };

                    let negated = *expr.op() == Operator::NotEq;
                    if let Some(kind) = numeric_kind(&field) {
                        let value = normalize_numeric_literal(kind, &value)
                            .expect("literal gated by is_expr_valid_for_index");
                        normalize_numeric_cmp(field, vec![value], negated, kind)
                    } else if negated {
                        Condition::NotEqual(field, value)
                    } else {
                        Condition::Equal(field, value)
                    }
                }
                Operator::And => Condition::And(Self::flatten_physical_chain(expr, index_fields)),
                Operator::Or => Condition::Or(Self::flatten_physical_chain(expr, index_fields)),
                _ => unreachable!(),
            }
        } else if let Some(expr) = expr.downcast_ref::<InListExpr>() {
            let field = get_physical_column_name(expr.expr()).to_string();
            let values: Vec<String> = expr.list().iter().map(get_physical_value).collect();
            if let Some(kind) = numeric_kind(&field) {
                let values: Vec<String> = values
                    .iter()
                    .map(|value| {
                        normalize_numeric_literal(kind, value)
                            .expect("literals gated by is_expr_valid_for_index")
                    })
                    .collect();
                normalize_numeric_cmp(field, values, expr.negated(), kind)
            } else {
                Condition::In(field, values, expr.negated())
            }
        } else if let Some(expr) = expr.downcast_ref::<LikeExpr>() {
            if let Some(prefix) = index_like_prefix(expr, index_fields) {
                return Condition::Prefix(
                    get_physical_column_name(expr.expr()).to_string(),
                    prefix,
                );
            }
            // gated by is_expr_valid_for_index: case-sensitive, non-negated
            // LIKE on a string-typed index field whose pattern is a plain
            // substring/equality shape (see like_pattern_shape)
            if expr.negated() || expr.case_insensitive() {
                unreachable!()
            }
            let field = get_physical_column_name(expr.expr()).to_string();
            let pattern = get_physical_value(expr.pattern());
            match like_pattern_shape(&pattern) {
                Some(LikePatternShape::Contains(needle)) => {
                    Condition::StrMatch(field, needle.to_string(), true)
                }
                Some(LikePatternShape::Equal(value)) => Condition::Equal(field, value.to_string()),
                Some(LikePatternShape::NotNull) => Condition::IsNotNull(field),
                None => {
                    let (like_field, like_pattern) = index_like_superset(expr, index_fields)
                        .expect("LIKE gated by is_expr_valid_for_index");
                    Condition::Like(like_field, like_pattern)
                }
            }
        } else if let Some(expr) = expr.downcast_ref::<ScalarFunctionExpr>() {
            let name = expr.name();
            match name {
                MATCH_ALL_UDF_NAME => Condition::MatchAll(get_physical_value(&expr.args()[0])),
                FUZZY_MATCH_ALL_UDF_NAME => {
                    let value = get_physical_value(&expr.args()[0]);
                    let distance = get_physical_value(&expr.args()[1]).parse().unwrap_or(1);
                    Condition::FuzzyMatchAll(value, distance)
                }
                STR_MATCH_UDF_NAME | MATCH_FIELD_UDF_NAME => {
                    let field = get_physical_column_name(&expr.args()[0]).to_string();
                    let value = get_physical_value(&expr.args()[1]);
                    Condition::StrMatch(field, value, true)
                }
                STR_MATCH_UDF_IGNORE_CASE_NAME | MATCH_FIELD_IGNORE_CASE_UDF_NAME => {
                    let field = get_physical_column_name(&expr.args()[0]).to_string();
                    let value = get_physical_value(&expr.args()[1]);
                    Condition::StrMatch(field, value, false)
                }
                _ => unreachable!(),
            }
        } else if let Some(expr) = expr.downcast_ref::<IsNotNullExpr>() {
            Condition::IsNotNull(get_physical_column_name(expr.arg()).to_string())
        } else if let Some(expr) = expr.downcast_ref::<IsNullExpr>() {
            Condition::IsNull(get_physical_column_name(expr.arg()).to_string())
        } else if let Some(expr) = expr.downcast_ref::<NotExpr>() {
            // DataFusion simplifies `bool_field = false` into `NOT bool_field`
            // (`NotExpr(Column)`). Under SQL three-valued logic (`NOT NULL` ->
            // `NULL`, `NOT true` -> `false`, `NOT false` -> `true`), negating a
            // Boolean column or single-value positive Boolean probe is exact as
            // the complementary positive probe — avoiding `Condition::Not`'s
            // `has_skipped = true` fallback and unlocking filter removal and
            // aggregate fast paths.
            if let Some(col) = expr.arg().downcast_ref::<Column>()
                && numeric_kind(col.name()) == Some(NumericKind::Bool)
            {
                Condition::NumericCmp(
                    col.name().to_string(),
                    vec!["false".to_string()],
                    false,
                    NumericKind::Bool,
                )
            } else {
                let inner = Condition::from_physical_expr(expr.arg(), index_fields);
                if !is_physical_column(expr.arg())
                    && let Condition::NumericCmp(field, values, false, NumericKind::Bool) = &inner
                    && let Some(flipped) = flip_single_bool_value(values)
                {
                    Condition::NumericCmp(
                        field.clone(),
                        vec![flipped.to_string()],
                        false,
                        NumericKind::Bool,
                    )
                } else {
                    Condition::Not(Box::new(inner))
                }
            }
        } else if is_physical_column(expr) {
            // a bare boolean column as a predicate: DataFusion's
            // simplification of `bool_field = true` (gated to Boolean index
            // fields by is_expr_valid_for_index)
            Condition::NumericCmp(
                get_physical_column_name(expr).to_string(),
                vec!["true".to_string()],
                false,
                NumericKind::Bool,
            )
        } else {
            unreachable!()
        }
    }

    /// Walk a same-operator `BinaryExpr` chain with an explicit stack so a
    /// long `a OR b OR c ...` chain (UI-generated filters, an expanded IN)
    /// costs O(1) frames instead of one per term; `from_physical_expr`
    /// still recurses for genuinely nested different operators, which are
    /// bounded by the query's parenthesization, not its term count.
    fn flatten_physical_chain(
        root: &BinaryExpr,
        index_fields: &HashMap<String, DataType>,
    ) -> Vec<Condition> {
        let op = *root.op();
        let mut items = Vec::new();
        let mut stack = vec![root.right(), root.left()];
        while let Some(expr) = stack.pop() {
            match expr.downcast_ref::<BinaryExpr>() {
                Some(bin) if *bin.op() == op => {
                    stack.push(bin.right());
                    stack.push(bin.left());
                }
                _ => items.push(Condition::from_physical_expr(expr, index_fields)),
            }
        }
        // stack order: left sub-expressions are pushed first and popped
        // last, so items come out left-to-right — the display order of the
        // original expression
        items
    }

    /// Translate the condition into a [`VixQuery`]. The translation is
    /// field-agnostic: per-file field presence is checked by the caller via
    /// [`Condition::term_index_fields`] before this runs. `tokenize` turns
    /// match_all values into index tokens (the canonical
    /// `vortex_index::o2_tokenize`).
    ///
    /// SQL three-valued logic: `field != value` / `field NOT IN (..)` are
    /// false-or-null on NULL rows, so plain bitmap negation (which matches
    /// null rows) is wrong. On core files the key term is exactly
    /// "non-null", so negated conditions are rewritten to
    /// `And[Not(..), KeyExists(field)]` — exact, which is what keeps
    /// [`Condition::can_remove_filter`] true for them.
    pub fn to_vix_query(&self, tokenize: &dyn Fn(&str) -> Vec<String>) -> anyhow::Result<VixQuery> {
        Ok(match self {
            Condition::NormalizedOr(inner) => return inner.to_vix_query(tokenize),
            Condition::Equal(field, value) => VixQuery::Exact {
                field: field.clone(),
                token: value.clone().into_bytes(),
            },
            Condition::NotEqual(field, value) => VixQuery::And(vec![
                VixQuery::Not(Box::new(VixQuery::Exact {
                    field: field.clone(),
                    token: value.clone().into_bytes(),
                })),
                // SQL: `NULL != value` is NULL, not true — restrict the
                // negation to rows that HAVE the field (key term ⇔ non-null)
                VixQuery::KeyExists {
                    path: field.clone(),
                },
            ]),
            Condition::In(field, values, negated) => {
                let query = VixQuery::Or(
                    values
                        .iter()
                        .map(|value| VixQuery::Exact {
                            field: field.clone(),
                            token: value.clone().into_bytes(),
                        })
                        .collect(),
                );
                if *negated {
                    // same three-valued-logic guard as NotEqual
                    VixQuery::And(vec![
                        VixQuery::Not(Box::new(query)),
                        VixQuery::KeyExists {
                            path: field.clone(),
                        },
                    ])
                } else {
                    query
                }
            }
            // numeric/bool comparison: Or over every canonical form the
            // value can take — the TAGGED numeric terms plus the same texts
            // as raw string terms (canonically-spelled string drift). The
            // negated shape carries the NotEqual/NOT-IN KeyExists guard; it
            // additionally keeps the scan filter (`can_remove_filter` =
            // false) because rows whose stored value does not coerce under
            // the json_get projection (e.g. a non-numeric string in a float
            // field) are UNKNOWN in SQL but present in the bitmap.
            Condition::NumericCmp(field, values, negated, kind) => {
                let query = VixQuery::Or(
                    values
                        .iter()
                        .flat_map(|value| numeric_probe_tokens(*kind, value))
                        .map(|token| VixQuery::Exact {
                            field: field.clone(),
                            token,
                        })
                        .collect(),
                );
                if *negated {
                    VixQuery::And(vec![
                        VixQuery::Not(Box::new(query)),
                        VixQuery::KeyExists {
                            path: field.clone(),
                        },
                    ])
                } else {
                    query
                }
            }
            Condition::Regex(field, value) => VixQuery::Regex {
                field: Some(field.clone()),
                pattern: value.clone(),
            },
            Condition::Prefix(field, value) => VixQuery::Prefix {
                field: Some(field.clone()),
                prefix: value.as_bytes().to_vec(),
            },
            Condition::Like(field, pattern) => {
                let mut segments = pruning::like_literal_segments(pattern)
                    .ok_or_else(|| anyhow::anyhow!("LIKE pattern has no indexable literal segments"))?;
                // On a raw-term dictionary, each `Contains` walks the field's
                // dictionary. Because Condition::Like is always a superset
                // (DataFusion re-applies LikeExpr), probing the single longest
                // literal segment avoids redundant full-dictionary scans while
                // preserving 100% superset soundness and maximum selectivity.
                let best = segments
                    .drain(..)
                    .max_by_key(|seg| seg.len())
                    .ok_or_else(|| anyhow::anyhow!("LIKE pattern has no literal segments"))?;
                VixQuery::Contains {
                    field: Some(field.clone()),
                    needle: best.into_bytes(),
                    case_insensitive: false,
                }
            }
            // key terms mark every doc whose flattened record has a
            // (non-null) value at the path — exactly `field IS NOT NULL`
            // (flatten omits nulls, so present == not null)
            Condition::IsNull(field) => VixQuery::Not(Box::new(VixQuery::KeyExists {
                path: field.clone(),
            })),
            Condition::IsNotNull(field) => VixQuery::KeyExists {
                path: field.clone(),
            },
            Condition::StrMatch(field, value, case_sensitive) => VixQuery::Contains {
                field: Some(field.clone()),
                needle: value.clone().into_bytes(),
                case_insensitive: !case_sensitive,
            },
            Condition::MatchAll(value) => {
                if value.is_empty() || value == "*" {
                    VixQuery::All
                } else {
                    // tokens come out of the same canonical tokenizer the
                    // writer indexes with (already lowercased)
                    let mut tokens = tokenize(value);
                    let contains_search =
                        tokens.len() == 1 && value.starts_with("*") && value.ends_with("*");
                    let first_prefix = if value.starts_with("*") && !tokens.is_empty() {
                        Some(tokens.remove(0))
                    } else {
                        None
                    };
                    let last_prefix = if value.ends_with("*") {
                        tokens.pop()
                    } else {
                        None
                    };
                    let mut terms: Vec<VixQuery> = tokens
                        .into_iter()
                        .map(|value| VixQuery::TokenAnyField {
                            token: value.into_bytes(),
                        })
                        .collect();
                    if let Some(value) = first_prefix {
                        terms.push(if contains_search {
                            // `*foo*` — substring match over tokens
                            VixQuery::Contains {
                                field: None,
                                needle: value.into_bytes(),
                                case_insensitive: true,
                            }
                        } else {
                            // leading `*foo` — anchored regex over tokens
                            VixQuery::Regex {
                                field: None,
                                pattern: format!(".*{}", regex::escape(&value)),
                            }
                        });
                    }
                    if let Some(value) = last_prefix {
                        // trailing `foo*` — token prefix match
                        terms.push(VixQuery::Prefix {
                            field: None,
                            prefix: value.into_bytes(),
                        });
                    }
                    match terms.len() {
                        0 => {
                            return Err(anyhow::anyhow!(
                                "The value of match_all() function can't be empty"
                            ));
                        }
                        1 => terms.remove(0),
                        _ => VixQuery::And(terms),
                    }
                }
            }
            Condition::FuzzyMatchAll(value, distance) => {
                if value.is_empty() {
                    return Err(anyhow::anyhow!(
                        "The value of fuzzy_match_all() function can't be empty"
                    ));
                }
                VixQuery::Fuzzy {
                    token: value.clone(),
                    distance: (*distance).min(2),
                }
            }
            Condition::All() => VixQuery::All,
            Condition::Or(items) => VixQuery::Or(
                items
                    .iter()
                    .map(|item| item.to_vix_query(tokenize))
                    .collect::<anyhow::Result<Vec<_>>>()?,
            ),
            Condition::And(items) => VixQuery::And(
                items
                    .iter()
                    .map(|item| item.to_vix_query(tokenize))
                    .collect::<anyhow::Result<Vec<_>>>()?,
            ),
            // general negation gets NO KeyExists guard (the negated shape can
            // span several fields) — can_remove_filter() is false for it, so
            // the scan-side filter repairs the null-row semantics
            Condition::Not(condition) => {
                if condition.contains_superset_like() {
                    anyhow::bail!("cannot invert superset LIKE condition");
                }
                VixQuery::Not(Box::new(condition.to_vix_query(tokenize)?))
            }
        })
    }

    /// Whether this condition contains a superset-only [`Condition::Like`] arm.
    fn contains_superset_like(&self) -> bool {
        match self {
            Condition::Like(..) => true,
            Condition::Or(items) | Condition::And(items) => {
                items.iter().any(Condition::contains_superset_like)
            }
            Condition::Not(inner) | Condition::NormalizedOr(inner) => {
                inner.contains_superset_like()
            }
            _ => false,
        }
    }

    /// Whether this condition evaluates full-text tokens (match_all /
    /// fuzzy_match_all, at any nesting), i.e. needs the active full-text
    /// field scope and every one of those fields token-indexed in the file.
    pub fn uses_full_text(&self) -> bool {
        match self {
            Condition::NormalizedOr(inner) => inner.uses_full_text(),
            Condition::MatchAll(value) => !(value.is_empty() || value == "*"),
            Condition::FuzzyMatchAll(value, _) => !value.is_empty(),
            Condition::Or(items) | Condition::And(items) => {
                items.iter().any(Condition::uses_full_text)
            }
            Condition::Not(inner) => inner.uses_full_text(),
            _ => false,
        }
    }

    /// The field-scoped token SUPERSET of a condition on a token-indexed
    /// field ([`FieldCap::Tokens`]): `FullText { [field], leaves }`. The
    /// bitmap contains every row the condition is TRUE for and the caller
    /// re-applies the exact filter. The leaves, by shape:
    ///
    /// - `field = v` is the AND of `v`'s index tokens and `field IN (..)` the OR of the per-value
    ///   shapes: every row whose value equals `v` carries all of `v`'s index tokens (the writer
    ///   tokenizes values with this same function);
    /// - `str_match` / `str_match_ignore_case` is the AND of the needle's leaves from
    ///   [`str_match_token_superset`]: a row whose value contains the needle contains a token
    ///   substring covering it (`case_sensitive` does not change the leaves) — except for a row
    ///   whose covering token the tokenizer dropped for length, the token index's accepted blind
    ///   spot (shared with `match_all`);
    /// - `field LIKE 'prefix%'` ([`Condition::Prefix`]) is the AND of the index tokens of
    ///   [`like_prefix_complete_part`]: the tokens every value starting with the prefix has;
    /// - `OR` is the OR of its arms' leaves, and has none as soon as ONE arm has none (the rows
    ///   only that arm matches would be lost);
    /// - `AND` is the AND of the leaves of the arms that have some (the other arms could only
    ///   narrow it further), and has none when no arm has any.
    ///
    /// `None` for every other shape, which keeps the plain skip: a value,
    /// needle or prefix with no index token (no narrowing possible), a
    /// negation (NOT of a superset is not a superset), regex, numeric
    /// comparisons, null tests, full-text predicates, and any condition on
    /// another field.
    pub fn fts_superset_query(
        &self,
        field: &str,
        tokenize: &dyn Fn(&str) -> Vec<String>,
    ) -> Option<VixQuery> {
        self.token_superset_leaves(field, tokenize)
            .map(|query| VixQuery::FullText {
                fields: vec![field.to_string()],
                query: Box::new(query),
            })
    }

    /// The leaves of [`Self::fts_superset_query`], without the field scope
    /// (one scope wraps the whole tree).
    fn token_superset_leaves(
        &self,
        field: &str,
        tokenize: &dyn Fn(&str) -> Vec<String>,
    ) -> Option<VixQuery> {
        fn tokens_and(value: &str, tokenize: &dyn Fn(&str) -> Vec<String>) -> Option<VixQuery> {
            let mut tokens: Vec<String> = tokenize(value);
            tokens.sort_unstable();
            tokens.dedup();
            let mut leaves: Vec<VixQuery> = tokens
                .into_iter()
                .map(|token| VixQuery::TokenAnyField {
                    token: token.into_bytes(),
                })
                .collect();
            match leaves.len() {
                0 => None,
                1 => leaves.pop(),
                _ => Some(VixQuery::And(leaves)),
            }
        }
        fn combine(
            mut arms: Vec<VixQuery>,
            join: fn(Vec<VixQuery>) -> VixQuery,
        ) -> Option<VixQuery> {
            match arms.len() {
                0 => None,
                1 => arms.pop(),
                _ => Some(join(arms)),
            }
        }
        match self {
            Condition::NormalizedOr(inner) => inner.token_superset_leaves(field, tokenize),
            Condition::Equal(f, value) if f == field => tokens_and(value, tokenize),
            Condition::In(f, values, false) if f == field => {
                let per_value: Option<Vec<VixQuery>> = values
                    .iter()
                    .map(|value| tokens_and(value, tokenize))
                    .collect();
                per_value.map(|mut shapes| match shapes.len() {
                    1 => shapes.pop().expect("one value"),
                    _ => VixQuery::Or(shapes),
                })
            }
            Condition::StrMatch(f, needle, _) if f == field => {
                str_match_token_superset(needle, min_token_len())
            }
            Condition::Prefix(f, prefix) if f == field => {
                tokens_and(like_prefix_complete_part(prefix), tokenize)
            }
            Condition::Like(f, pattern) if f == field => {
                let segments = pruning::like_literal_segments(pattern)?;
                let min_len = min_token_len();
                // Flatten decomposed token leaves across all literal segments:
                // keep EVERY O(log D) TokenAnyField / Prefix leaf (cheap and
                // short-circuits eval_and immediately on non-matching files),
                // and keep at most ONE `Contains` leaf (the longest needle) so
                // patterns like `%sub_1UcJYQ...%` or `%invoice_submission_failed%`
                // never pay 2-3x redundant O(D) full-dictionary scans.
                let mut fast_leaves: Vec<VixQuery> = Vec::new();
                let mut best_contains: Option<VixQuery> = None;
                let mut best_contains_len: usize = 0;
                fn collect_leaf(
                    q: VixQuery,
                    fast: &mut Vec<VixQuery>,
                    best_contains: &mut Option<VixQuery>,
                    best_len: &mut usize,
                ) {
                    match q {
                        VixQuery::And(subs) => {
                            for sub in subs {
                                collect_leaf(sub, fast, best_contains, best_len);
                            }
                        }
                        VixQuery::Contains { ref needle, .. } => {
                            if needle.len() > *best_len {
                                *best_len = needle.len();
                                *best_contains = Some(q);
                            }
                        }
                        other => fast.push(other),
                    }
                }
                for seg in &segments {
                    if let Some(q) = str_match_token_superset(seg, min_len) {
                        collect_leaf(q, &mut fast_leaves, &mut best_contains, &mut best_contains_len);
                    }
                }
                let mut arms = fast_leaves;
                if let Some(c) = best_contains {
                    arms.push(c);
                }
                combine(arms, VixQuery::And)
            }
            Condition::Or(items) => {
                let arms: Option<Vec<VixQuery>> = items
                    .iter()
                    .map(|item| item.token_superset_leaves(field, tokenize))
                    .collect();
                combine(arms?, VixQuery::Or)
            }
            Condition::And(items) => combine(
                items
                    .iter()
                    .filter_map(|item| item.token_superset_leaves(field, tokenize))
                    .collect(),
                VixQuery::And,
            ),
            _ => None,
        }
    }

    /// Fields the condition looks up in the per-file term index. A file that
    /// is missing any of them cannot evaluate this condition (the condition
    /// is skipped and the DataFusion filter is added back). match_all-style
    /// conditions scan tokens across every field and need no specific one.
    pub fn term_index_fields(&self) -> HashSet<String> {
        let mut fields = HashSet::new();
        match self {
            Condition::Equal(field, _)
            | Condition::NotEqual(field, _)
            | Condition::In(field, ..)
            | Condition::NumericCmp(field, ..)
            | Condition::Regex(field, _)
            | Condition::Prefix(field, _)
            | Condition::Like(field, _)
            | Condition::StrMatch(field, ..) => {
                fields.insert(field.clone());
            }
            // key terms live outside the per-field value index: an absent
            // key term is a correct "no doc has this path", not a missing
            // field
            Condition::IsNotNull(_) | Condition::IsNull(_) => {}
            Condition::MatchAll(_) | Condition::FuzzyMatchAll(..) | Condition::All() => {}
            Condition::Or(items) | Condition::And(items) => {
                fields.extend(items.iter().flat_map(Condition::term_index_fields));
            }
            Condition::Not(condition) | Condition::NormalizedOr(condition) => {
                fields.extend(condition.term_index_fields());
            }
        }
        fields
    }

    /// SQL three-valued logic over a file where every field in `null_fields`
    /// is NULL in every row (the file has no key term for it): whether the
    /// condition can never evaluate to TRUE on any row of such a file.
    ///
    /// Comparisons on NULL are UNKNOWN and UNKNOWN never selects a row, so
    /// Equal / In / NotEqual / NOT IN on a null field are never TRUE (NULL
    /// != 'x' is UNKNOWN, not TRUE); `str_match`/regex UDFs do not match
    /// null input either; `IS NOT NULL` is genuinely FALSE. `AND` is never
    /// TRUE when either side never is; `OR` needs both; `NOT c` is TRUE
    /// only where `c` is genuinely FALSE, so it defers to
    /// [`Self::never_false_when_null`]. Fields outside `null_fields` are
    /// unknown statically and contribute conservatively.
    ///
    /// `true` means the condition matches nothing in the file — the caller
    /// maps it to [`VixQuery::Nothing`], an exact empty result.
    fn never_true_when_null(&self, null_fields: &HashSet<String>) -> bool {
        match self {
            Condition::NormalizedOr(inner) => inner.never_true_when_null(null_fields),
            Condition::Equal(field, _)
            | Condition::NotEqual(field, _)
            | Condition::In(field, ..)
            | Condition::NumericCmp(field, ..)
            | Condition::StrMatch(field, ..)
            | Condition::Regex(field, _)
            | Condition::Prefix(field, _)
            | Condition::Like(field, _)
            | Condition::IsNotNull(field) => null_fields.contains(field),
            // IS NULL on an all-null field is genuinely TRUE for every row
            Condition::IsNull(_) => false,
            Condition::MatchAll(_) | Condition::FuzzyMatchAll(..) | Condition::All() => false,
            Condition::And(items) => items
                .iter()
                .any(|item| item.never_true_when_null(null_fields)),
            Condition::Or(items) => items
                .iter()
                .all(|item| item.never_true_when_null(null_fields)),
            Condition::Not(inner) => inner.never_false_when_null(null_fields),
        }
    }

    /// Companion of [`Self::never_true_when_null`]: whether the condition
    /// can never evaluate to genuinely FALSE (as opposed to UNKNOWN) on any
    /// row. Only SQL comparisons are provably UNKNOWN-everywhere on a null
    /// field; `str_match`/regex UDFs may return FALSE on null input and
    /// `IS NOT NULL` IS false, so they never qualify (conservative — a
    /// wrong `true` here would let `NOT(..)` wrongly claim never-TRUE).
    fn never_false_when_null(&self, null_fields: &HashSet<String>) -> bool {
        match self {
            Condition::NormalizedOr(inner) => inner.never_false_when_null(null_fields),
            // comparisons on NULL are UNKNOWN, never genuinely FALSE
            Condition::Equal(field, _)
            | Condition::NotEqual(field, _)
            | Condition::Prefix(field, _)
            | Condition::Like(field, _) => null_fields.contains(field),
            // `NULL IN (..)` / `NULL NOT IN (..)` are UNKNOWN — except the
            // degenerate empty list, which is vacuously FALSE
            Condition::In(field, values, _) => !values.is_empty() && null_fields.contains(field),
            // same comparison semantics as In (values non-empty by
            // construction; guarded anyway)
            Condition::NumericCmp(field, values, ..) => {
                !values.is_empty() && null_fields.contains(field)
            }
            // IS NULL on an all-null field is TRUE for every row — never FALSE
            Condition::IsNull(field) => null_fields.contains(field),
            Condition::StrMatch(..)
            | Condition::Regex(..)
            | Condition::IsNotNull(_)
            | Condition::MatchAll(_)
            | Condition::FuzzyMatchAll(..) => false,
            Condition::All() => true,
            // AND is FALSE iff either side is: never-false needs both
            Condition::And(items) => items
                .iter()
                .all(|item| item.never_false_when_null(null_fields)),
            // OR is FALSE iff both sides are: one never-false side suffices
            Condition::Or(items) => items
                .iter()
                .any(|item| item.never_false_when_null(null_fields)),
            Condition::Not(inner) => inner.never_true_when_null(null_fields),
        }
    }

    // get the fields use for search in datafusion(for add filter back logical)
    pub fn get_schema_fields(&self, fst_fields: &[String]) -> HashSet<String> {
        let mut fields = HashSet::new();
        match self {
            Condition::Equal(field, _)
            | Condition::NotEqual(field, _)
            | Condition::StrMatch(field, ..)
            | Condition::In(field, ..)
            | Condition::NumericCmp(field, ..)
            | Condition::Regex(field, _)
            | Condition::Prefix(field, _)
            | Condition::Like(field, _)
            | Condition::IsNotNull(field)
            | Condition::IsNull(field) => {
                fields.insert(field.clone());
            }
            Condition::MatchAll(_) | Condition::FuzzyMatchAll(..) => {
                fields.extend(fst_fields.iter().cloned());
            }
            Condition::All() => {}
            Condition::Or(items) | Condition::And(items) => {
                fields.extend(
                    items
                        .iter()
                        .flat_map(|item| item.get_schema_fields(fst_fields)),
                );
            }
            Condition::Not(condition) | Condition::NormalizedOr(condition) => {
                fields.extend(condition.get_schema_fields(fst_fields));
            }
        }
        fields
    }

    pub fn to_physical_expr(
        &self,
        schema: &arrow_schema::Schema,
        fst_fields: &[String],
    ) -> Result<Arc<dyn PhysicalExpr>, anyhow::Error> {
        let cfg = get_config();
        match self {
            Condition::NormalizedOr(inner) => inner.to_physical_expr(schema, fst_fields),
            Condition::Equal(name, value) => {
                let index = schema.index_of(name).unwrap();
                let left = Arc::new(Column::new(name, index));
                let field = schema.field(index);
                let right = get_scalar_value(value, field.data_type())?;
                Ok(Arc::new(BinaryExpr::new(left, Operator::Eq, right)))
            }
            Condition::NotEqual(name, value) => {
                let index = schema.index_of(name).unwrap();
                let left = Arc::new(Column::new(name, index));
                let field = schema.field(index);
                let right = get_scalar_value(value, field.data_type())?;
                Ok(Arc::new(BinaryExpr::new(left, Operator::NotEq, right)))
            }
            Condition::StrMatch(name, value, case_sensitive) => {
                create_str_match_expr(schema, name, value, *case_sensitive)
            }
            Condition::Prefix(name, value) => {
                let index = schema.index_of(name)?;
                let data_type = schema.field(index).data_type();
                if !pruning::string_type(data_type) {
                    anyhow::bail!("prefix field {name} has non-string scan type {data_type}");
                }
                Ok(Arc::new(LikeExpr::new(
                    false,
                    false,
                    Arc::new(Column::new(name, index)),
                    get_scalar_value(&pruning::prefix_pattern(value), data_type)?,
                )))
            }
            Condition::Like(name, pattern) => {
                let index = schema.index_of(name)?;
                let data_type = schema.field(index).data_type();
                if !pruning::string_type(data_type) {
                    anyhow::bail!("LIKE field {name} has non-string scan type {data_type}");
                }
                Ok(Arc::new(LikeExpr::new(
                    false,
                    false,
                    Arc::new(Column::new(name, index)),
                    get_scalar_value(pattern, data_type)?,
                )))
            }
            Condition::In(name, values, negated) => {
                let index = schema.index_of(name).unwrap();
                let left = Arc::new(Column::new(name, index));
                let field = schema.field(index);
                let values: Vec<Arc<dyn PhysicalExpr>> = values
                    .iter()
                    .map(|value| get_scalar_value(value, field.data_type()).map(|v| v as _))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Arc::new(InListExpr::try_new(
                    left, values, *negated, schema,
                )?))
            }
            // reconstructed with the scan schema's own type — the normalized
            // texts parse under every numeric/bool type they were built for
            Condition::NumericCmp(name, values, negated, _) => {
                let index = schema
                    .index_of(name)
                    .map_err(|e| anyhow::anyhow!("numeric field {name} not in schema: {e}"))?;
                let field = schema.field(index);
                let left = Arc::new(Column::new(name, index));
                if let [value] = values.as_slice()
                    && !negated
                {
                    let right = get_scalar_value(value, field.data_type())?;
                    return Ok(Arc::new(BinaryExpr::new(left, Operator::Eq, right)));
                }
                let values: Vec<Arc<dyn PhysicalExpr>> = values
                    .iter()
                    .map(|value| get_scalar_value(value, field.data_type()).map(|v| v as _))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Arc::new(InListExpr::try_new(
                    left, values, *negated, schema,
                )?))
            }
            Condition::Regex(field, ..) => {
                // Regex conditions are extracted only on the promql path,
                // which never reconstructs a physical filter; can_remove_
                // filter() is false, so this must be an error, not a panic —
                // a crafted/mixed plan otherwise aborts the process.
                Err(anyhow::anyhow!(
                    "Condition::Regex({field}) cannot be reconstructed as a physical expression \
                     (regex conditions are only supported for promql)"
                ))?
            }
            Condition::IsNull(name) => {
                let index = schema.index_of(name)?;
                Ok(Arc::new(IsNullExpr::new(Arc::new(Column::new(
                    name, index,
                )))))
            }
            Condition::IsNotNull(name) => {
                let index = schema
                    .index_of(name)
                    .map_err(|e| anyhow::anyhow!("IS NOT NULL field {name} not in schema: {e}"))?;
                Ok(Arc::new(IsNotNullExpr::new(Arc::new(Column::new(
                    name, index,
                )))))
            }
            Condition::MatchAll(value) => {
                let value = value
                    .trim_start_matches("re:") // regex
                    .trim_start_matches('*') // contains
                    .trim_end_matches('*') // prefix or contains
                    .to_string();
                let pattern = format!("%{value}%");
                let default_term: Arc<dyn PhysicalExpr> = if cfg.common.utf8_view_enabled {
                    Arc::new(Literal::new(ScalarValue::Utf8View(Some(pattern.clone()))))
                } else {
                    Arc::new(Literal::new(ScalarValue::Utf8(Some(pattern.clone()))))
                };
                let mut expr_list: Vec<Arc<dyn PhysicalExpr>> =
                    Vec::with_capacity(fst_fields.len());
                for field in fst_fields.iter() {
                    // Always match the column's actual physical DataType so residual evaluation
                    // over legacy Utf8 or native Utf8View batches never fails with
                    // `Invalid string/binary operation: Utf8 ILIKE Utf8View`.
                    let term: Arc<dyn PhysicalExpr> = if let Some((_idx, schema_field)) =
                        schema.column_with_name(field)
                    {
                        match schema_field.data_type() {
                            DataType::Utf8View => {
                                Arc::new(Literal::new(ScalarValue::Utf8View(Some(pattern.clone()))))
                            }
                            DataType::LargeUtf8 => {
                                Arc::new(Literal::new(ScalarValue::LargeUtf8(Some(pattern.clone()))))
                            }
                            DataType::Utf8 => {
                                Arc::new(Literal::new(ScalarValue::Utf8(Some(pattern.clone()))))
                            }
                            _ => default_term.clone(),
                        }
                    } else {
                        default_term.clone()
                    };
                    expr_list.push(create_like_expr_with_not_null(field, term, schema));
                }
                if expr_list.is_empty() {
                    return Err(anyhow::anyhow!(
                        "Using match_all() function in a stream that don't have full text search field"
                    )); // already check this in sql.rs
                }
                Ok(disjunction(expr_list))
            }
            Condition::FuzzyMatchAll(value, distance) => {
                let fuzzy_expr = Arc::new(fuzzy_match_udf::FUZZY_MATCH_UDF.clone());
                let default_term: Arc<dyn PhysicalExpr> = if cfg.common.utf8_view_enabled {
                    Arc::new(Literal::new(ScalarValue::Utf8View(Some(value.to_string()))))
                } else {
                    Arc::new(Literal::new(ScalarValue::Utf8(Some(value.to_string()))))
                };
                let distance = Arc::new(Literal::new(ScalarValue::Int64(Some(*distance as i64))));
                let mut expr_list: Vec<Arc<dyn PhysicalExpr>> =
                    Vec::with_capacity(fst_fields.len());
                for field in fst_fields.iter() {
                    let term: Arc<dyn PhysicalExpr> = if let Some((_idx, schema_field)) =
                        schema.column_with_name(field)
                    {
                        match schema_field.data_type() {
                            DataType::Utf8View => {
                                Arc::new(Literal::new(ScalarValue::Utf8View(Some(value.to_string()))))
                            }
                            DataType::LargeUtf8 => {
                                Arc::new(Literal::new(ScalarValue::LargeUtf8(Some(value.to_string()))))
                            }
                            DataType::Utf8 => {
                                Arc::new(Literal::new(ScalarValue::Utf8(Some(value.to_string()))))
                            }
                            _ => default_term.clone(),
                        }
                    } else {
                        default_term.clone()
                    };
                    let new_expr = Arc::new(ScalarFunctionExpr::try_new(
                        fuzzy_expr.clone(),
                        vec![
                            Arc::new(Column::new(field, schema.index_of(field).unwrap())),
                            term,
                            distance.clone(),
                        ],
                        schema,
                        Arc::new(ConfigOptions::default()),
                    )?);
                    expr_list.push(new_expr);
                }
                if expr_list.is_empty() {
                    return Err(anyhow::anyhow!(
                        "Using fuzzy_match_all() function in a stream that don't have full text search field"
                    )); // already check this in sql.rs
                }
                Ok(disjunction(expr_list))
            }
            Condition::All() => Ok(Arc::new(Literal::new(ScalarValue::Boolean(Some(true))))),
            Condition::Or(items) => {
                let exprs = items
                    .iter()
                    .map(|item| item.to_physical_expr(schema, fst_fields))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(disjunction(exprs))
            }
            Condition::And(items) => {
                let exprs = items
                    .iter()
                    .map(|item| item.to_physical_expr(schema, fst_fields))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(conjunction_all(exprs))
            }
            Condition::Not(condition) => {
                let expr = condition.to_physical_expr(schema, fst_fields)?;
                Ok(Arc::new(NotExpr::new(expr)))
            }
        }
    }

    pub fn can_remove_filter(&self) -> bool {
        match self {
            Condition::NormalizedOr(inner) => inner.can_remove_filter(),
            Condition::Equal(..) => true,
            // exact: to_vix_query conjoins KeyExists(field), so the bitmap
            // matches SQL three-valued logic (null rows excluded). Files
            // where the field is not term-indexed skip the condition and
            // get the filter re-applied instead.
            Condition::NotEqual(..) => true,
            Condition::StrMatch(..) => true,
            // negated In carries the same KeyExists conjunction as NotEqual
            Condition::In(..) => true,
            // positive numeric probes are exact (every probed form coerces
            // to the compared value under the scan's json_get projection);
            // the NEGATED shape keeps the filter — rows whose stored value
            // does not coerce (a non-numeric string under a float field)
            // are UNKNOWN in SQL but pass the bitmap's KeyExists guard
            Condition::NumericCmp(_, _, negated, _) => !negated,
            Condition::Regex(..) => false,
            Condition::Prefix(..) => false,
            Condition::Like(..) => false,
            // exact on core files (key term present == non-null); files without
            // key terms skip the condition and get the filter re-applied
            Condition::IsNotNull(..) => true,
            // exact: writers omit nulls from _source and key terms, so
            // no-key-term <=> NULL — the bitmap needs no re-filter
            Condition::IsNull(..) => true,
            Condition::MatchAll(v) => is_alphanumeric(v),
            Condition::FuzzyMatchAll(..) => false,
            Condition::All() => true,
            Condition::Or(items) | Condition::And(items) => {
                items.iter().all(Condition::can_remove_filter)
            }
            // general negation gets no KeyExists guard in to_vix_query: its
            // bitmap wrongly matches null rows, keep the filter (SQL
            // three-valued logic)
            Condition::Not(..) => false,
        }
    }
}

/// Prefix indexes are raw string lookups, never token prefixes. Casts and
/// non-string registry fields have different semantics and stay on the scan.
pub(crate) fn index_like_prefix(
    expr: &LikeExpr,
    index_fields: &HashMap<String, DataType>,
) -> Option<String> {
    if !get_config().common.vix_like_prefix_pruning_enabled
        || expr.negated()
        || expr.case_insensitive()
    {
        return None;
    }
    let column = expr.expr().downcast_ref::<Column>()?;
    if !index_fields
        .get(column.name())
        .is_some_and(pruning::string_type)
    {
        return None;
    }
    let literal = expr.pattern().downcast_ref::<Literal>()?;
    pruning::like_prefix(pruning::string_literal(literal.value())?)
}

/// Extract a superset-only indexable `LIKE` predicate for case-sensitive,
/// non-negated patterns containing `_`, `\` escapes, or interior `%` that
/// still contain at least one indexable literal segment (e.g. `%sub_1UcJ...%`,
/// `%invoice_submission_failed%`, `%ipcheck-ufkf7d5t%scheduled%`).
/// The DataFusion `LikeExpr` is ALWAYS re-applied (`can_remove_filter() == false`).
pub(crate) fn index_like_superset(
    expr: &LikeExpr,
    index_fields: &HashMap<String, DataType>,
) -> Option<(String, String)> {
    if !get_config().common.vix_like_prefix_pruning_enabled
        || expr.negated()
        || expr.case_insensitive()
    {
        return None;
    }
    let column = expr.expr().downcast_ref::<Column>()?;
    if !index_fields
        .get(column.name())
        .is_some_and(pruning::string_type)
    {
        return None;
    }
    let pattern = pruning::string_literal(expr.pattern().downcast_ref::<Literal>()?.value())?;
    let segments = pruning::like_literal_segments(pattern)?;
    let min_len = min_token_len();
    if !segments
        .iter()
        .any(|seg| str_match_token_superset(seg, min_len).is_some())
    {
        return None;
    }
    Some((column.name().to_string(), pattern.to_string()))
}

// TODO: duplication with datafusion/optimizer/physical_optimizer/utils.rs
fn is_physical_column(expr: &Arc<dyn PhysicalExpr>) -> bool {
    if expr.downcast_ref::<Column>().is_some() {
        true
    } else if let Some(expr) = expr.downcast_ref::<CastExpr>() {
        is_physical_column(expr.expr())
    } else {
        false
    }
}

// TODO: duplication with datafusion/optimizer/physical_optimizer/utils.rs
fn get_physical_column_name(expr: &Arc<dyn PhysicalExpr>) -> &str {
    if let Some(expr) = expr.downcast_ref::<Column>() {
        expr.name()
    } else if let Some(expr) = expr.downcast_ref::<CastExpr>() {
        get_physical_column_name(expr.expr())
    } else {
        UNKNOWN_NAME
    }
}

fn is_physical_value(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<Literal>().is_some()
}

/// If `values` contains only `"true"` (or only `"false"`), return its boolean
/// complement. Multi-value or empty sets return `None`.
fn flip_single_bool_value(values: &[String]) -> Option<&'static str> {
    if values.is_empty() {
        return None;
    }
    if values.iter().all(|v| v == "true") {
        Some("false")
    } else if values.iter().all(|v| v == "false") {
        Some("true")
    } else {
        None
    }
}

/// Normalize negated single-value boolean comparisons into their exact positive
/// counterpart (`ok != true` / `ok NOT IN (true)` -> `ok = false`, and
/// symmetrically for `false`). Under `json_get_bool`, uncoercible drift values
/// project to `NULL`, so SQL 3VL makes `col != true` identical to `col = false`.
fn normalize_numeric_cmp(
    field: String,
    values: Vec<String>,
    negated: bool,
    kind: NumericKind,
) -> Condition {
    if negated
        && kind == NumericKind::Bool
        && let Some(flipped) = flip_single_bool_value(&values)
    {
        return Condition::NumericCmp(
            field,
            vec![flipped.to_string()],
            false,
            NumericKind::Bool,
        );
    }
    Condition::NumericCmp(field, values, negated, kind)
}

fn get_physical_value(expr: &Arc<dyn PhysicalExpr>) -> String {
    match try_physical_value(expr) {
        Some(value) => value,
        None => unimplemented!("get_physical_value not support {:?}", expr),
    }
}

/// Total variant of [`get_physical_value`]: `None` for literal shapes with
/// no text image (used by the extraction GATE, which must reject instead of
/// panic).
pub(crate) fn try_physical_value(expr: &Arc<dyn PhysicalExpr>) -> Option<String> {
    let literal = expr.downcast_ref::<Literal>()?;
    Some(match literal.value() {
        ScalarValue::Boolean(Some(b)) => b.to_string(),
        ScalarValue::Int8(Some(i)) => i.to_string(),
        ScalarValue::Int16(Some(i)) => i.to_string(),
        ScalarValue::Int32(Some(i)) => i.to_string(),
        ScalarValue::Int64(Some(i)) => i.to_string(),
        ScalarValue::UInt8(Some(i)) => i.to_string(),
        ScalarValue::UInt16(Some(i)) => i.to_string(),
        ScalarValue::UInt32(Some(i)) => i.to_string(),
        ScalarValue::UInt64(Some(i)) => i.to_string(),
        ScalarValue::Float32(Some(f)) => f.to_string(),
        ScalarValue::Float64(Some(f)) => f.to_string(),
        ScalarValue::Utf8(Some(s)) => s.clone(),
        ScalarValue::LargeUtf8(Some(s)) => s.clone(),
        ScalarValue::Utf8View(Some(s)) => s.clone(),
        ScalarValue::Binary(Some(b)) => String::from_utf8_lossy(b).to_string(),
        _ => return None,
    })
}

/// The index-servable shapes of a **case-sensitive, non-negated** `LIKE`
/// pattern; `None` for everything else, which stays on the scan path.
/// `_` (any-single-char wildcard) and `\` (kernel escape) make the pattern
/// more than a plain substring, and a `%` anywhere but the ends imposes an
/// ordering the term index cannot express — all rejected. The servable
/// shapes map onto existing EXACT conditions (filter removable): no
/// wildcard at all is string equality, `%needle%` is exactly
/// `str_match(field, needle)`, and a pattern of only `%`s matches every
/// non-null string, i.e. `IS NOT NULL`.
pub(crate) enum LikePatternShape<'a> {
    Equal(&'a str),
    Contains(&'a str),
    NotNull,
}

pub(crate) fn like_pattern_shape(pattern: &str) -> Option<LikePatternShape<'_>> {
    if pattern.contains('_') || pattern.contains('\\') {
        return None;
    }
    if !pattern.contains('%') {
        return Some(LikePatternShape::Equal(pattern));
    }
    if !(pattern.starts_with('%') && pattern.ends_with('%')) {
        return None; // prefix/suffix anchor
    }
    let needle = pattern.trim_matches('%');
    if needle.contains('%') {
        return None; // interior wildcard: ordered multi-substring
    }
    if needle.is_empty() {
        return Some(LikePatternShape::NotNull);
    }
    Some(LikePatternShape::Contains(needle))
}

// combine all exprs with the OR operator
fn disjunction(exprs: Vec<Arc<dyn PhysicalExpr>>) -> Arc<dyn PhysicalExpr> {
    balanced_binary(exprs, Operator::Or)
}

// combine all exprs with the AND operator
fn conjunction_all(exprs: Vec<Arc<dyn PhysicalExpr>>) -> Arc<dyn PhysicalExpr> {
    balanced_binary(exprs, Operator::And)
}

/// Pairwise merge keeps evaluate/display/drop of a long chain at O(log n)
/// depth — a left-deep chain of 5,000 terms is a 5,000-frame drop on the
/// scan thread, which overflows anything but a huge stack (#14469).
fn balanced_binary(mut exprs: Vec<Arc<dyn PhysicalExpr>>, op: Operator) -> Arc<dyn PhysicalExpr> {
    if exprs.is_empty() {
        return Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));
    }
    while exprs.len() > 1 {
        let mut merged = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut iter = exprs.into_iter();
        while let Some(left) = iter.next() {
            merged.push(match iter.next() {
                Some(right) => Arc::new(BinaryExpr::new(left, op, right)) as _,
                None => left,
            });
        }
        exprs = merged;
    }
    exprs
        .pop()
        .expect("balanced_binary needs at least one expression")
}

/// Normalize a comparison literal for a [`NumericKind`] field into the
/// canonical text stored in [`Condition::NumericCmp`]. `None` = the literal
/// cannot be served by the index for this kind and the predicate must stay a
/// plan filter:
///
/// - `Int`: integral values only. A fractional literal (`int_field = 38.5`) or one outside the
///   i64/u64 ranges is unservable — deliberately NOT mapped to "matches nothing", since the stored
///   JSON may drift (safer to scan than to guess);
/// - `Float`: any finite f64 (normalized to ryu shortest text);
/// - `Bool`: exactly `true`/`false`;
/// - text that does not parse as a number at all (schema-type vs stored-JSON drift can make
///   DataFusion hand us one) is unservable for every kind.
pub fn normalize_numeric_literal(kind: NumericKind, literal: &str) -> Option<String> {
    match kind {
        NumericKind::Bool => matches!(literal, "true" | "false").then(|| literal.to_string()),
        NumericKind::Int => {
            if let Ok(value) = literal.parse::<u64>() {
                return Some(canonical_u64_text(value));
            }
            if let Ok(value) = literal.parse::<i64>() {
                return Some(canonical_i64_text(value));
            }
            // an integral float spelling ("38.0", "1e3") still compares
            // equal to integer-projected rows after DataFusion's cast
            let value = literal.parse::<f64>().ok()?;
            integral_int_text(value)
        }
        NumericKind::Float => {
            let value = literal.parse::<f64>().ok()?;
            canonical_f64_text(value)
        }
    }
}

/// The canonical INTEGER text of an integral, in-range f64; `None` when the
/// value is fractional, non-finite or outside the u64/i64 ranges. Integral
/// f64 values inside those ranges convert exactly.
fn integral_int_text(value: f64) -> Option<String> {
    if !value.is_finite() || value.fract() != 0.0 {
        return None;
    }
    if (0.0..18446744073709551616.0).contains(&value) {
        Some(canonical_u64_text(value as u64))
    } else if (-9223372036854775808.0..0.0).contains(&value) {
        Some(canonical_i64_text(value as i64))
    } else {
        None
    }
}

/// The dictionary tokens one normalized [`Condition::NumericCmp`] value
/// probes: every canonical form the same JSON value can take (int and float
/// spellings are distinct terms), each as the TAGGED numeric term and as the
/// raw string term — string-stored rows in canonical spelling coerce to the
/// same value under the scan's `json_get_*` projection, so they must match
/// too. `Int` deliberately probes no float form (`json_get_int` maps
/// float-stored rows to NULL).
/// Build a superset of dictionary tokens covering a string literal that could
/// match a numeric or boolean value after DataFusion's `CAST(col AS VARCHAR)`.
///
/// Returns `None` for non-finite float spellings (`NaN`, `inf`, `-inf`,
/// `Infinity`) which carry no tagged value term in `.vxi` (caller fails open).
/// Returns `Some((tokens, is_superset))`: for non-scalar strings this is just
/// the single raw string token (`is_superset = false`); for finite numbers or
/// booleans it includes both the raw string and every canonical tagged numeric/
/// bool token (`is_superset = true`, so DataFusion re-applies the exact filter).
fn string_or_scalar_probe_tokens(value: &str) -> Option<(Vec<Vec<u8>>, bool)> {
    if !pruning::may_match_scalar_text(value, false) {
        return Some((vec![value.as_bytes().to_vec()], false));
    }
    if value.parse::<f64>().is_ok_and(|f| !f.is_finite()) {
        return None;
    }
    let mut tokens: Vec<Vec<u8>> = vec![value.as_bytes().to_vec()];
    if value.eq_ignore_ascii_case("true") {
        tokens.push(numeric_value_token("true"));
    } else if value.eq_ignore_ascii_case("false") {
        tokens.push(numeric_value_token("false"));
    }
    if let Ok(u) = value.parse::<u64>() {
        tokens.push(numeric_value_token(&canonical_u64_text(u)));
    }
    if let Ok(i) = value.parse::<i64>() {
        tokens.push(numeric_value_token(&canonical_i64_text(i)));
    }
    if let Ok(f) = value.parse::<f64>()
        && f.is_finite()
    {
        if let Some(txt) = canonical_f64_text(f) {
            tokens.push(numeric_value_token(&txt));
        }
        if f == 0.0 {
            for z in ["0", "0.0", "-0.0"] {
                tokens.push(numeric_value_token(z));
            }
        }
        if let Some(int_txt) = integral_int_text(f) {
            tokens.push(numeric_value_token(&int_txt));
        }
    }
    if let Ok(f32_val) = value.parse::<f32>()
        && let Some(txt) = canonical_f32_text(f32_val)
    {
        tokens.push(numeric_value_token(&txt));
    }
    tokens.sort_unstable();
    tokens.dedup();
    Some((tokens, true))
}

enum OrArmVix {
    AlwaysFalse,
    Matched(VixQuery, ConjunctVerdict),
    Unservable,
}

fn is_internal_or_field(field: &str) -> bool {
    matches!(field, "" | "_timestamp" | "_source" | "_original" | "_id")
}

const MAX_PER_ARM_OR_ARMS: usize = 1024;

/// Iteratively flatten nested `Condition::Or` trees without recursion (deep
/// left-skewed OR chains must never overflow the stack). Returns `false` if the
/// flattened arm count exceeds `max_arms`.
fn flatten_positive_or_arms<'a>(
    cond: &'a Condition,
    max_arms: usize,
    out: &mut Vec<&'a Condition>,
) -> bool {
    let mut stack = vec![cond];
    while let Some(cur) = stack.pop() {
        match cur {
            Condition::Or(items) => {
                for item in items.iter().rev() {
                    stack.push(item);
                }
            }
            other => {
                if out.len() >= max_arms {
                    return false;
                }
                out.push(other);
            }
        }
    }
    true
}

fn convert_single_or_arm(
    arm: &Condition,
    field_cap: &dyn Fn(&str) -> FieldCap,
    tokenize: &dyn Fn(&str) -> Vec<String>,
    drop_absent_or_arms: bool,
    arm_safe: &dyn Fn(&Condition, FieldCap) -> bool,
) -> OrArmVix {
    let inner = match arm {
        Condition::NormalizedOr(inner) => inner.as_ref(),
        other => other,
    };

    // Positive single-field predicate shapes safe to evaluate independently in a WHERE OR.
    let field = match inner {
        Condition::Equal(f, _) => f,
        Condition::In(f, values, false) if !values.is_empty() => f,
        Condition::NumericCmp(f, values, false, _) if !values.is_empty() => f,
        Condition::StrMatch(f, ..) | Condition::Prefix(f, _) | Condition::Like(f, _) => f,
        _ => return OrArmVix::Unservable,
    };
    if is_internal_or_field(field) {
        return OrArmVix::Unservable;
    }

    let cap = field_cap(field);
    match cap {
        FieldCap::Absent => {
            if !drop_absent_or_arms {
                return OrArmVix::Unservable;
            }
            let mut single = HashSet::with_capacity(1);
            single.insert(field.clone());
            if inner.never_true_when_null(&single) && arm_safe(arm, FieldCap::Absent) {
                OrArmVix::AlwaysFalse
            } else {
                OrArmVix::Unservable
            }
        }
        FieldCap::Tokens => {
            if !arm_safe(arm, FieldCap::Tokens) {
                return OrArmVix::Unservable;
            }
            match inner.fts_superset_query(field, tokenize) {
                Some(q) => OrArmVix::Matched(q, ConjunctVerdict::Superset),
                None => OrArmVix::Unservable,
            }
        }
        FieldCap::Term => {
            if !arm_safe(arm, FieldCap::Term) {
                return OrArmVix::Unservable;
            }
            match inner {
                Condition::Equal(f, value) => {
                    let Some((tokens, is_superset)) = string_or_scalar_probe_tokens(value) else {
                        return OrArmVix::Unservable;
                    };
                    let q = if tokens.len() == 1 {
                        VixQuery::Exact {
                            field: f.clone(),
                            token: tokens.into_iter().next().unwrap(),
                        }
                    } else {
                        VixQuery::Or(
                            tokens
                                .into_iter()
                                .map(|token| VixQuery::Exact {
                                    field: f.clone(),
                                    token,
                                })
                                .collect(),
                        )
                    };
                    let verdict = if is_superset {
                        ConjunctVerdict::Superset
                    } else {
                        ConjunctVerdict::Exact
                    };
                    OrArmVix::Matched(q, verdict)
                }
                Condition::In(f, values, false) => {
                    let mut all_queries = Vec::with_capacity(values.len());
                    let mut any_superset = false;
                    for value in values {
                        let Some((tokens, is_superset)) = string_or_scalar_probe_tokens(value)
                        else {
                            return OrArmVix::Unservable;
                        };
                        any_superset |= is_superset;
                        for token in tokens {
                            all_queries.push(VixQuery::Exact {
                                field: f.clone(),
                                token,
                            });
                        }
                    }
                    let q = if all_queries.len() == 1 {
                        all_queries.pop().unwrap()
                    } else {
                        VixQuery::Or(all_queries)
                    };
                    let verdict = if any_superset {
                        ConjunctVerdict::Superset
                    } else {
                        ConjunctVerdict::Exact
                    };
                    OrArmVix::Matched(q, verdict)
                }
                _ => match inner.to_vix_query(tokenize) {
                    Ok(q) => {
                        let verdict = if inner.contains_superset_like() {
                            ConjunctVerdict::Superset
                        } else if inner.can_remove_filter() {
                            ConjunctVerdict::Exact
                        } else {
                            ConjunctVerdict::Phrase
                        };
                        OrArmVix::Matched(q, verdict)
                    }
                    Err(_) => OrArmVix::Unservable,
                },
            }
        }
        FieldCap::Partial | FieldCap::Unservable => OrArmVix::Unservable,
    }
}

/// Convert a top-level positive `Condition::Or` arm-by-arm.
/// Returns `None` if the shape is unsupported or any arm is `Unservable`,
/// preserving full fail-open soundness.
fn convert_positive_or_per_arm(
    condition: &Condition,
    field_cap: &dyn Fn(&str) -> FieldCap,
    tokenize: &dyn Fn(&str) -> Vec<String>,
    drop_absent_or_arms: bool,
    arm_safe: &dyn Fn(&Condition, FieldCap) -> bool,
) -> Option<(VixQuery, ConjunctVerdict)> {
    let Condition::Or(_) = condition else {
        return None;
    };
    let mut flat_arms = Vec::new();
    if !flatten_positive_or_arms(condition, MAX_PER_ARM_OR_ARMS, &mut flat_arms)
        || flat_arms.len() < 2
    {
        return None;
    }

    let mut surviving = Vec::with_capacity(flat_arms.len());
    let mut verdict = ConjunctVerdict::Exact;
    for arm in flat_arms {
        match convert_single_or_arm(
            arm,
            field_cap,
            tokenize,
            drop_absent_or_arms,
            arm_safe,
        ) {
            OrArmVix::AlwaysFalse => {}
            OrArmVix::Matched(q, v) => {
                surviving.push(q);
                verdict = match (verdict, v) {
                    (ConjunctVerdict::Superset, _) | (_, ConjunctVerdict::Superset) => {
                        ConjunctVerdict::Superset
                    }
                    (ConjunctVerdict::Phrase, _) | (_, ConjunctVerdict::Phrase) => {
                        ConjunctVerdict::Phrase
                    }
                    _ => ConjunctVerdict::Exact,
                };
            }
            OrArmVix::Unservable => return None,
        }
    }
    match surviving.len() {
        0 => Some((VixQuery::Nothing, ConjunctVerdict::Exact)),
        1 => Some((surviving.pop().unwrap(), verdict)),
        _ => Some((VixQuery::Or(surviving), verdict)),
    }
}

fn numeric_probe_tokens(kind: NumericKind, value: &str) -> Vec<Vec<u8>> {
    let mut texts: Vec<String> = vec![value.to_string()];
    match kind {
        NumericKind::Bool | NumericKind::Int => {}
        NumericKind::Float => {
            if let Ok(parsed) = value.parse::<f64>() {
                if let Some(int_form) = integral_int_text(parsed) {
                    texts.push(int_form);
                }
                if parsed == 0.0 {
                    // ±0.0 compare equal but are distinct canonical terms
                    for zero in ["0.0", "-0.0", "0"] {
                        texts.push(zero.to_string());
                    }
                }
            }
        }
    }
    texts.sort_unstable();
    texts.dedup();
    let mut tokens = Vec::with_capacity(texts.len() * 2);
    for text in texts {
        tokens.push(numeric_value_token(&text));
        tokens.push(text.into_bytes());
    }
    tokens
}

fn get_scalar_value(value: &str, data_type: &DataType) -> Result<Arc<Literal>, anyhow::Error> {
    Ok(match data_type {
        DataType::Boolean => Arc::new(Literal::new(ScalarValue::Boolean(Some(value.parse()?)))),
        DataType::Int8 => Arc::new(Literal::new(ScalarValue::Int8(Some(value.parse()?)))),
        DataType::Int16 => Arc::new(Literal::new(ScalarValue::Int16(Some(value.parse()?)))),
        DataType::Int32 => Arc::new(Literal::new(ScalarValue::Int32(Some(value.parse()?)))),
        DataType::Int64 => Arc::new(Literal::new(ScalarValue::Int64(Some(value.parse()?)))),
        DataType::UInt8 => Arc::new(Literal::new(ScalarValue::UInt8(Some(value.parse()?)))),
        DataType::UInt16 => Arc::new(Literal::new(ScalarValue::UInt16(Some(value.parse()?)))),
        DataType::UInt32 => Arc::new(Literal::new(ScalarValue::UInt32(Some(value.parse()?)))),
        DataType::UInt64 => Arc::new(Literal::new(ScalarValue::UInt64(Some(value.parse()?)))),
        DataType::Float32 => Arc::new(Literal::new(ScalarValue::Float32(Some(value.parse()?)))),
        DataType::Float64 => Arc::new(Literal::new(ScalarValue::Float64(Some(value.parse()?)))),
        DataType::Utf8 => Arc::new(Literal::new(ScalarValue::Utf8(Some(value.to_string())))),
        DataType::LargeUtf8 => Arc::new(Literal::new(ScalarValue::LargeUtf8(Some(
            value.to_string(),
        )))),
        DataType::Utf8View => {
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(value.to_string()))))
        }
        DataType::Binary => Arc::new(Literal::new(ScalarValue::Binary(Some(
            value.as_bytes().to_vec(),
        )))),
        _ => unimplemented!(),
    })
}

fn create_like_expr_with_not_null(
    field: &str,
    term: Arc<dyn PhysicalExpr>,
    schema: &arrow_schema::Schema,
) -> Arc<dyn PhysicalExpr> {
    let column = Arc::new(Column::new(field, schema.index_of(field).unwrap()));
    Arc::new(BinaryExpr::new(
        Arc::new(IsNotNullExpr::new(column.clone())),
        Operator::And,
        Arc::new(LikeExpr::new(false, true, column, term.clone())),
    ))
}

fn create_str_match_expr(
    schema: &arrow_schema::Schema,
    name: &str,
    value: &str,
    case_sensitive: bool,
) -> Result<Arc<dyn PhysicalExpr>, anyhow::Error> {
    let index = schema.index_of(name)?;
    let field = schema.field(index);
    if !pruning::string_type(field.data_type()) {
        anyhow::bail!(
            "str_match field {name} has non-string scan type {}",
            field.data_type()
        );
    }
    let left: Arc<dyn PhysicalExpr> = Arc::new(Column::new(name, index));
    let right = get_scalar_value(value, field.data_type())?;
    let udf = if case_sensitive {
        Arc::new(str_match_udf::STR_MATCH_UDF.clone())
    } else {
        Arc::new(str_match_udf::STR_MATCH_IGNORE_CASE_UDF.clone())
    };

    // Built directly over the checked native string column, like the SQL
    // planner does for the types the registered signature lists.
    let udf_expr = Arc::new(ScalarFunctionExpr::new(
        udf.name(),
        udf.clone(),
        vec![left, right],
        Arc::new(arrow_schema::Field::new(
            udf.name(),
            DataType::Boolean,
            true,
        )),
        Arc::new(ConfigOptions::default()),
    ));
    Ok(udf_expr)
}

fn is_alphanumeric(s: &str) -> bool {
    s.chars().all(|c| c.is_ascii_alphanumeric())
}

fn _is_blank_or_alphanumeric(s: &str) -> bool {
    s.chars()
        .all(|c| c.is_ascii_whitespace() || c.is_ascii_alphanumeric())
}

/// The configured minimum full-text token length, clamped to the tokenizer's
/// floor of 2 bytes (shorter runs are never indexed).
fn min_token_len() -> usize {
    get_config().limit.inverted_index_min_token_length.max(2)
}

/// The part of a `LIKE 'prefix%'` literal whose index tokens every matching
/// row carries: the prefix without its trailing ASCII alphanumeric run.
///
/// A matching value is the prefix followed by anything. The tokenizer
/// (`vortex_index::o2_tokenize`) reads left to right and ends a token at the
/// first char that is not ASCII alphanumeric, so a token that ends inside
/// the prefix is cut identically in the value: tokenizing this part yields
/// tokens the row was indexed with (a non-ASCII alphanumeric char is always
/// a whole token, so it is never trimmed). The trailing run is different:
/// the value may continue it, so the row's token is the run plus more — not
/// the run. It is left out rather than required as a token prefix, because
/// a continued token that reaches the tokenizer's length cap is not indexed
/// at all and the row would be lost.
///
/// Tokenizing this part with the writer's tokenizer also applies the
/// writer's length filter, so a run the writer never indexed (shorter than
/// the minimum, or at the cap) is never required.
fn like_prefix_complete_part(prefix: &str) -> &str {
    prefix.trim_end_matches(|ch: char| ch.is_ascii_alphanumeric())
}

/// The token-level SUPERSET of `str_match(field, needle)` on a full-text
/// (token-indexed) field: an AND of leaves over the needle's runs — maximal
/// ASCII alphanumeric segments — mirroring exactly how the writer's
/// tokenizer splits the row's value:
///
/// - an interior run (bounded on both sides by a delimiter inside the needle, or by any non-ASCII
///   alphanumeric char, which is always its own standalone token) must appear as an exact token of
///   the row: [`VixQuery::TokenAnyField`];
/// - the first run, when the needle STARTS with an ASCII alphanumeric char (the row's token may
///   extend to the left), is a substring of the row's first token: [`VixQuery::Contains`] over the
///   token dictionary;
/// - the last run, when the needle ENDS with an ASCII alphanumeric char (the row's token may extend
///   to the right), prefixes the row's last token: [`VixQuery::Prefix`], a cheap dictionary range;
/// - a single-run needle is one `Contains`.
///
/// A row whose value contains the needle contains it inside a contiguous
/// run of the row's tokens, so each leaf matches — the AND is a superset
/// of the SQL substring predicate and the caller re-applies the exact
/// filter. The one exception is the token index's own: a row whose
/// covering token the tokenizer dropped for length (64+ bytes) is missed,
/// exactly as `match_all` misses it (owner call 2026-10-07: inexact
/// full-text results are accepted; the cap stays for index-build
/// throughput). Runs shorter than `min_token_len` bytes are never indexed
/// and are DROPPED from the requirements (they match nothing in the index,
/// but requiring them would lose rows whose only trace is a short token);
/// long runs are kept as written — a row that indexed them matches, one
/// that dropped them is the accepted miss. Lowercase with
/// `str::to_lowercase` (the tokenizer lowercases survivors); case
/// sensitivity does not change the superset. `None` when no leaf remains
/// (a needle of only delimiters or only sub-minimum runs): the caller
/// keeps the plain skip.
fn str_match_token_superset(needle: &str, min_token_len: usize) -> Option<VixQuery> {
    fn push_ascii(
        leaves: &mut Vec<VixQuery>,
        run: &str,
        starts_needle: bool,
        ends_needle: bool,
        min_token_len: usize,
    ) {
        if run.len() < min_token_len {
            // never indexed (the tokenizer's length floor): requiring it
            // would lose rows whose only trace of the needle is the short
            // run, so drop the requirement entirely
            return;
        }
        let token = run.to_lowercase().into_bytes();
        // a run at the needle's start may extend LEFT inside the row's
        // token (a dictionary Contains); a run at the needle's end may
        // extend RIGHT (a cheap dictionary Prefix range); an interior run
        // is delimited inside the needle, so the row tokenizes it exactly
        leaves.push(if starts_needle {
            VixQuery::Contains {
                field: None,
                needle: token,
                case_insensitive: false,
            }
        } else if ends_needle {
            VixQuery::Prefix {
                field: None,
                prefix: token,
            }
        } else {
            VixQuery::TokenAnyField { token }
        });
    }

    // carve the needle into runs exactly like o2_tokenize splits the row's
    // value: maximal ASCII alphanumeric segments, every non-ASCII
    // alphanumeric char a standalone run, everything else a delimiter
    let mut leaves: Vec<VixQuery> = Vec::new();
    let mut run_start: Option<usize> = None;
    for (index, ch) in needle.char_indices() {
        if ch.is_ascii_alphanumeric() {
            if run_start.is_none() {
                run_start = Some(index);
            }
            continue;
        }
        if let Some(start) = run_start.take() {
            push_ascii(
                &mut leaves,
                &needle[start..index],
                start == 0,
                false,
                min_token_len,
            );
        }
        if !ch.is_ascii() && ch.is_alphanumeric() {
            // a non-ASCII alphanumeric char is its own complete token
            // wherever it sits — even at the needle's boundaries
            let run = &needle[index..index + ch.len_utf8()];
            if run.len() >= min_token_len {
                leaves.push(VixQuery::TokenAnyField {
                    token: run.to_lowercase().into_bytes(),
                });
            }
        }
    }
    if let Some(start) = run_start.take() {
        push_ascii(
            &mut leaves,
            &needle[start..],
            start == 0,
            true,
            min_token_len,
        );
    }
    match leaves.len() {
        0 => None,
        1 => leaves.pop(),
        _ => Some(VixQuery::And(leaves)),
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn test_condition_term_index_fields_equal() {
        let condition = Condition::Equal("field1".to_string(), "value1".to_string());
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 1);
        assert!(fields.contains("field1"));
    }

    #[test]
    fn test_condition_term_index_fields_in() {
        let condition = Condition::In(
            "field2".to_string(),
            vec![
                "value1".to_string(),
                "value2".to_string(),
                "value3".to_string(),
            ],
            false,
        );
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 1);
        assert!(fields.contains("field2"));
    }

    #[test]
    fn test_condition_term_index_fields_regex() {
        let condition = Condition::Regex("field3".to_string(), "pattern.*".to_string());
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 1);
        assert!(fields.contains("field3"));
    }

    #[test]
    fn test_condition_term_index_fields_match_all() {
        // match_all scans tokens across every field: no specific field needed
        let condition = Condition::MatchAll("search_term".to_string());
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 0);
    }

    #[test]
    fn test_condition_term_index_fields_fuzzy_match_all() {
        // fuzzy_match_all scans tokens across every field: no specific field needed
        let condition = Condition::FuzzyMatchAll("search_term".to_string(), 2);
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 0);
    }

    #[test]
    fn test_condition_term_index_fields_all() {
        let condition = Condition::All();
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 0);
    }

    #[test]
    fn test_condition_term_index_fields_or_simple() {
        let left = Condition::Equal("field1".to_string(), "value1".to_string());
        let right = Condition::Equal("field2".to_string(), "value2".to_string());
        let condition = Condition::Or(vec![left, right]);
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 2);
        assert!(fields.contains("field1"));
        assert!(fields.contains("field2"));
    }

    #[test]
    fn test_condition_term_index_fields_and_simple() {
        let left = Condition::Equal("field1".to_string(), "value1".to_string());
        let right = Condition::In("field2".to_string(), vec!["value1".to_string()], false);
        let condition = Condition::And(vec![left, right]);
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 2);
        assert!(fields.contains("field1"));
        assert!(fields.contains("field2"));
    }

    #[test]
    fn test_condition_term_index_fields_or_with_overlap() {
        let left = Condition::Equal("field1".to_string(), "value1".to_string());
        let right = Condition::Equal("field1".to_string(), "value2".to_string());
        let condition = Condition::Or(vec![left, right]);
        let fields = condition.term_index_fields();

        // Should only have one field since both conditions use the same field
        assert_eq!(fields.len(), 1);
        assert!(fields.contains("field1"));
    }

    #[test]
    fn test_condition_term_index_fields_and_with_overlap() {
        let left = Condition::Equal("field1".to_string(), "value1".to_string());
        let right = Condition::Regex("field1".to_string(), "pattern.*".to_string());
        let condition = Condition::And(vec![left, right]);
        let fields = condition.term_index_fields();

        // Should only have one field since both conditions use the same field
        assert_eq!(fields.len(), 1);
        assert!(fields.contains("field1"));
    }

    #[test]
    fn test_condition_term_index_fields_nested_complex() {
        // Create a complex nested condition: (field1 = value1 OR field2 = value2) AND (field3 =
        // value3 OR match_all(term))
        let left_or = Condition::Or(vec![
            Condition::Equal("field1".to_string(), "value1".to_string()),
            Condition::Equal("field2".to_string(), "value2".to_string()),
        ]);
        let right_or = Condition::Or(vec![
            Condition::Equal("field3".to_string(), "value3".to_string()),
            Condition::MatchAll("search_term".to_string()),
        ]);
        let condition = Condition::And(vec![left_or, right_or]);
        let fields = condition.term_index_fields();

        // match_all contributes no specific field
        assert_eq!(fields.len(), 3);
        assert!(fields.contains("field1"));
        assert!(fields.contains("field2"));
        assert!(fields.contains("field3"));
    }

    #[test]
    fn test_condition_term_index_fields_all_types_mixed() {
        // Test with all different condition types mixed together
        let equal_cond = Condition::Equal("equal_field".to_string(), "value".to_string());
        let in_cond = Condition::In("in_field".to_string(), vec!["val1".to_string()], false);
        let regex_cond = Condition::Regex("regex_field".to_string(), "pattern.*".to_string());
        let match_all_cond = Condition::MatchAll("search_term".to_string());
        let fuzzy_match_cond = Condition::FuzzyMatchAll("fuzzy_term".to_string(), 1);
        let all_cond = Condition::All();

        // Create nested structure: ((equal OR in) AND (regex OR match_all)) OR (fuzzy_match_all AND
        // all)
        let left_or = Condition::Or(vec![equal_cond, in_cond]);
        let right_or = Condition::Or(vec![regex_cond, match_all_cond]);
        let left_and = Condition::And(vec![left_or, right_or]);
        let right_and = Condition::And(vec![fuzzy_match_cond, all_cond]);
        let condition = Condition::Or(vec![left_and, right_and]);

        let fields = condition.term_index_fields();

        // equal_field, in_field, regex_field (match_all and fuzzy_match_all
        // need no specific field)
        assert_eq!(fields.len(), 3);
        assert!(fields.contains("equal_field"));
        assert!(fields.contains("in_field"));
        assert!(fields.contains("regex_field"));
    }

    #[test]
    fn test_condition_term_index_fields_empty_field_names() {
        let condition = Condition::Equal("".to_string(), "value".to_string());
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 1);
        assert!(fields.contains(""));
    }

    #[test]
    fn test_condition_term_index_fields_special_characters() {
        let condition = Condition::Equal("field.with.dots".to_string(), "value".to_string());
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 1);
        assert!(fields.contains("field.with.dots"));
    }

    #[test]
    fn test_condition_term_index_fields_unicode_field_names() {
        let condition = Condition::Equal("поле".to_string(), "значение".to_string());
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 1);
        assert!(fields.contains("поле"));
    }

    #[test]
    fn test_like_pattern_shape() {
        assert!(matches!(
            like_pattern_shape("%err%"),
            Some(LikePatternShape::Contains("err"))
        ));
        assert!(matches!(
            like_pattern_shape("%%err%%"),
            Some(LikePatternShape::Contains("err"))
        ));
        assert!(matches!(
            like_pattern_shape("bar"),
            Some(LikePatternShape::Equal("bar"))
        ));
        assert!(matches!(
            like_pattern_shape(""),
            Some(LikePatternShape::Equal(""))
        ));
        assert!(matches!(
            like_pattern_shape("%"),
            Some(LikePatternShape::NotNull)
        ));
        assert!(matches!(
            like_pattern_shape("%%"),
            Some(LikePatternShape::NotNull)
        ));
        for rejected in [
            "err%", "%err", "a%b", "%a%b%", "%a_b%", "_", "%a\\%b%", "a_b", "a\\b",
        ] {
            assert!(
                like_pattern_shape(rejected).is_none(),
                "{rejected:?} must stay on the scan path"
            );
        }
    }

    #[test]
    fn test_from_physical_expr_like() {
        let index_fields = HashMap::new();
        let like = |pattern: &str| -> Arc<dyn PhysicalExpr> {
            Arc::new(LikeExpr::new(
                false,
                false,
                Arc::new(Column::new("field1", 0)),
                Arc::new(Literal::new(ScalarValue::Utf8(Some(pattern.to_string())))),
            ))
        };
        assert_eq!(
            Condition::from_physical_expr(&like("%err%"), &index_fields),
            Condition::StrMatch("field1".to_string(), "err".to_string(), true)
        );
        assert_eq!(
            Condition::from_physical_expr(&like("bar"), &index_fields),
            Condition::Equal("field1".to_string(), "bar".to_string())
        );
        assert_eq!(
            Condition::from_physical_expr(&like("%"), &index_fields),
            Condition::IsNotNull("field1".to_string())
        );
    }

    // add some test for str_match
    #[test]
    fn test_str_match() {
        let condition = Condition::StrMatch("field1".to_string(), "value1".to_string(), true);
        let fields = condition.term_index_fields();

        assert_eq!(fields.len(), 1);
        assert!(fields.contains("field1"));
    }

    #[test]
    fn test_is_alphanumeric() {
        assert!(is_alphanumeric("123"));
        assert!(is_alphanumeric("123abc"));
        assert!(!is_alphanumeric("123 abc"));
        assert!(!is_alphanumeric("123 abc 123"));
    }

    #[test]
    fn test_is_blank_or_alphanumeric() {
        assert!(_is_blank_or_alphanumeric("123"));
        assert!(_is_blank_or_alphanumeric("123abc"));
        assert!(_is_blank_or_alphanumeric("123 abc"));
        assert!(_is_blank_or_alphanumeric("123 abc 123"));
    }

    #[test]
    fn test_index_condition_new() {
        let condition = IndexCondition::new();
        assert!(condition.conditions.is_empty());
    }

    #[test]
    fn test_index_condition_add_condition() {
        let mut index_condition = IndexCondition::new();
        let condition = Condition::Equal("field1".to_string(), "value1".to_string());

        index_condition.add_condition(condition.clone());

        assert_eq!(index_condition.conditions.len(), 1);
        assert!(matches!(
            index_condition.conditions[0],
            Condition::Equal(ref field, ref value) if field == "field1" && value == "value1"
        ));
    }

    #[test]
    fn test_index_condition_to_query() {
        let mut index_condition = IndexCondition::new();
        index_condition.add_condition(Condition::Equal("field1".to_string(), "value1".to_string()));
        index_condition.add_condition(Condition::Equal("field2".to_string(), "value2".to_string()));

        let query_string = index_condition.to_query();
        assert_eq!(query_string, "field1=value1 AND field2=value2");
    }

    #[test]
    fn test_index_condition_to_query_empty() {
        let index_condition = IndexCondition::new();
        let query_string = index_condition.to_query();
        assert_eq!(query_string, "");
    }

    #[test]
    fn test_index_condition_is_empty() {
        let mut index_condition = IndexCondition::new();
        assert!(index_condition.is_empty());

        index_condition.add_condition(Condition::Equal("field1".to_string(), "value1".to_string()));
        assert!(!index_condition.is_empty());
    }

    #[test]
    fn test_index_condition_is_condition_all() {
        let mut index_condition = IndexCondition::new();
        index_condition.add_condition(Condition::All());

        assert!(index_condition.is_condition_all());

        index_condition.add_condition(Condition::Equal("field1".to_string(), "value1".to_string()));
        assert!(!index_condition.is_condition_all());
    }

    #[test]
    fn test_condition_to_query_equal() {
        let condition = Condition::Equal("field1".to_string(), "value1".to_string());
        assert_eq!(condition.to_query(), "field1=value1");
    }

    #[test]
    fn test_condition_to_query_not_equal() {
        let condition = Condition::NotEqual("field1".to_string(), "value1".to_string());
        assert_eq!(condition.to_query(), "field1!=value1");
    }

    #[test]
    fn test_condition_to_query_str_match() {
        let condition = Condition::StrMatch("field1".to_string(), "value1".to_string(), true);
        assert_eq!(condition.to_query(), "str_match(field1, 'value1')");

        let condition = Condition::StrMatch("field1".to_string(), "value1".to_string(), false);
        assert_eq!(
            condition.to_query(),
            "str_match_ignore_case(field1, 'value1')"
        );
    }

    #[test]
    fn test_condition_to_query_in() {
        let condition = Condition::In(
            "field1".to_string(),
            vec!["value1".to_string(), "value2".to_string()],
            false,
        );
        assert_eq!(condition.to_query(), "field1 IN (value1,value2)");

        let condition = Condition::In("field1".to_string(), vec!["value1".to_string()], true);
        assert_eq!(condition.to_query(), "field1 NOT IN (value1)");
    }

    #[test]
    fn test_condition_to_query_regex() {
        let condition = Condition::Regex("field1".to_string(), "pattern.*".to_string());
        assert_eq!(condition.to_query(), "field1=~pattern.*");
    }

    #[test]
    fn test_condition_to_query_match_all() {
        let condition = Condition::MatchAll("search_term".to_string());
        assert_eq!(
            condition.to_query(),
            "(_all:search_term):([\"search\", \"term\"])"
        );
    }

    #[test]
    fn test_condition_to_query_fuzzy_match_all() {
        let condition = Condition::FuzzyMatchAll("search_term".to_string(), 2);
        assert_eq!(condition.to_query(), "_all:fuzzy(search_term, 2)");
    }

    #[test]
    fn test_condition_to_query_all() {
        let condition = Condition::All();
        assert_eq!(condition.to_query(), "ALL");
    }

    #[test]
    fn test_condition_to_query_or() {
        let left = Condition::Equal("field1".to_string(), "value1".to_string());
        let right = Condition::Equal("field2".to_string(), "value2".to_string());
        let condition = Condition::Or(vec![left, right]);
        assert_eq!(condition.to_query(), "(field1=value1 OR field2=value2)");
    }

    #[test]
    fn test_condition_to_query_and() {
        let left = Condition::Equal("field1".to_string(), "value1".to_string());
        let right = Condition::Equal("field2".to_string(), "value2".to_string());
        let condition = Condition::And(vec![left, right]);
        assert_eq!(condition.to_query(), "(field1=value1 AND field2=value2)");
    }

    #[test]
    fn test_condition_to_query_not() {
        let inner = Condition::Equal("field1".to_string(), "value1".to_string());
        let condition = Condition::Not(Box::new(inner));
        assert_eq!(condition.to_query(), "NOT(field1=value1)");
    }

    #[test]
    fn test_condition_can_remove_filter_equal() {
        let condition = Condition::Equal("field1".to_string(), "value1".to_string());
        assert!(condition.can_remove_filter());
    }

    #[test]
    fn test_condition_can_remove_filter_regex() {
        let condition = Condition::Regex("field1".to_string(), "pattern.*".to_string());
        assert!(!condition.can_remove_filter());
    }

    #[test]
    fn test_condition_can_remove_filter_match_all_alphanumeric() {
        let condition = Condition::MatchAll("test123".to_string());
        assert!(condition.can_remove_filter());
    }

    #[test]
    fn test_condition_can_remove_filter_match_all_non_alphanumeric() {
        let condition = Condition::MatchAll("test 123".to_string());
        assert!(!condition.can_remove_filter());
    }

    #[test]
    fn test_condition_can_remove_filter_fuzzy_match_all() {
        let condition = Condition::FuzzyMatchAll("test".to_string(), 2);
        assert!(!condition.can_remove_filter());
    }

    /// Negated conditions: NotEqual / negated-In stay removable (their vix
    /// query carries the KeyExists non-null guard), while a general NOT(..)
    /// gets no guard and must keep the scan-side filter.
    #[test]
    fn test_condition_can_remove_filter_negations() {
        assert!(Condition::NotEqual("f".into(), "v".into()).can_remove_filter());
        assert!(Condition::In("f".into(), vec!["v".into()], true).can_remove_filter());
        assert!(
            !Condition::Not(Box::new(Condition::Equal("f".into(), "v".into()))).can_remove_filter()
        );
        assert!(
            !Condition::Not(Box::new(Condition::StrMatch("f".into(), "v".into(), true)))
                .can_remove_filter()
        );
    }

    /// Regex conditions cannot be reconstructed as physical filters — that
    /// must be an error (a mixed plan would otherwise abort the process).
    #[test]
    fn test_regex_physical_expr_is_error_not_panic() {
        let schema =
            arrow_schema::Schema::new(vec![arrow_schema::Field::new("f", DataType::Utf8, true)]);
        let err = Condition::Regex("f".into(), "err.*".into())
            .to_physical_expr(&schema, &[])
            .expect_err("regex reconstruction must error");
        assert!(err.to_string().contains("promql"), "{err}");
    }

    #[test]
    fn test_condition_can_remove_filter_or() {
        let left = Condition::Equal("field1".to_string(), "value1".to_string());
        let right = Condition::Equal("field2".to_string(), "value2".to_string());
        let condition = Condition::Or(vec![left, right]);
        assert!(condition.can_remove_filter());

        let left = Condition::Equal("field1".to_string(), "value1".to_string());
        let right = Condition::Regex("field2".to_string(), "pattern.*".to_string());
        let condition = Condition::Or(vec![left, right]);
        assert!(!condition.can_remove_filter());
    }

    #[test]
    fn test_disjunction_single() {
        use datafusion::{physical_expr::expressions::Literal, scalar::ScalarValue};

        let expr = Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));
        let result = disjunction(vec![expr.clone()]);
        assert_eq!(result.as_ref() as *const _, expr.as_ref() as *const _);
    }

    #[test]
    fn test_get_scalar_value_boolean() {
        let result = get_scalar_value("true", &DataType::Boolean);
        assert!(result.is_ok());
    }

    #[test]
    fn test_get_scalar_value_int64() {
        let result = get_scalar_value("123", &DataType::Int64);
        assert!(result.is_ok());
    }

    #[test]
    fn test_get_scalar_value_utf8() {
        let result = get_scalar_value("test", &DataType::Utf8);
        assert!(result.is_ok());
    }

    #[test]
    fn test_get_scalar_value_error() {
        let result = get_scalar_value("not_a_number", &DataType::Int64);
        assert!(result.is_err());
    }

    /// A per-file capability check over a fixed list of term-indexed
    /// fields; everything else reports [`FieldCap::Unservable`] (carried by
    /// the file but not raw-value servable — the skip + filter-back path, the
    /// exact behavior of the old boolean closure).
    fn indexed(fields: &'static [&'static str]) -> impl Fn(&str) -> FieldCap {
        move |name: &str| {
            if fields.contains(&name) {
                FieldCap::Term
            } else {
                FieldCap::Unservable
            }
        }
    }

    /// A per-file capability check over a fixed list of term-indexed
    /// fields; everything else reports [`FieldCap::Absent`] (no document of
    /// the file carries the field — provably NULL everywhere).
    fn absent_unless(fields: &'static [&'static str]) -> impl Fn(&str) -> FieldCap {
        move |name: &str| {
            if fields.contains(&name) {
                FieldCap::Term
            } else {
                FieldCap::Absent
            }
        }
    }

    /// Stand-in for the per-file match_all tokenizer in tests.
    fn tok(value: &str) -> Vec<String> {
        o2_collect_search_tokens(value)
    }

    fn exact(field: &str, token: &str) -> VixQuery {
        VixQuery::Exact {
            field: field.to_string(),
            token: token.as_bytes().to_vec(),
        }
    }

    #[test]
    fn test_to_vix_query_all_fields_present() {
        // File has both A and B.
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::Equal("A".into(), "a".into()));
        cond.add_condition(Condition::Equal("B".into(), "b".into()));

        let (query, has_skipped) = cond
            .to_vix_query("test", &indexed(&["A", "B"]), &tok, true)
            .expect("query build should succeed");
        assert!(!has_skipped, "no field is missing, should not skip");
        assert_eq!(query, VixQuery::And(vec![exact("A", "a"), exact("B", "b")]));
    }

    #[test]
    fn test_is_not_null_condition_maps_to_key_exists() {
        // IS NOT NULL → KeyExists over the flattened path
        assert_eq!(
            Condition::IsNotNull("http.status".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::KeyExists {
                path: "http.status".to_string()
            }
        );
        // the field is looked up in the key terms, not the value term index:
        // per-file term coverage must not gate it
        assert!(
            Condition::IsNotNull("f".into())
                .term_index_fields()
                .is_empty()
        );
        // exact on core files, so the scan-side filter can be dropped
        assert!(Condition::IsNotNull("f".into()).can_remove_filter());
        // the filter-back projection must include the field
        assert_eq!(
            Condition::IsNotNull("f".into()).get_schema_fields(&[]),
            HashSet::from(["f".to_string()])
        );
        assert_eq!(
            Condition::IsNotNull("f".into()).to_query(),
            "f IS NOT NULL".to_string()
        );
    }

    #[test]
    fn test_to_vix_query_is_not_null_builds_key_exists() {
        // IS NOT NULL evaluates through key terms even when the field has no
        // value terms in the file (an absent key term is a correct
        // all-zeros, not a missing field) — per-file term coverage must not
        // gate it
        let mut lone = IndexCondition::new();
        lone.add_condition(Condition::IsNotNull("B".into()));
        let (query, has_skipped) = lone
            .to_vix_query("test", &indexed(&["A"]), &tok, true)
            .unwrap();
        assert!(!has_skipped);
        assert_eq!(
            query,
            VixQuery::KeyExists {
                path: "B".to_string()
            }
        );
    }

    #[test]
    fn test_is_not_null_physical_expr_roundtrip() {
        use datafusion::physical_expr::expressions::IsNotNullExpr;

        let schema = arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_timestamp", DataType::Int64, false),
            arrow_schema::Field::new("f", DataType::Utf8, true),
        ]);
        let expr: Arc<dyn PhysicalExpr> = Arc::new(IsNotNullExpr::new(Arc::new(Column::new(
            "f",
            schema.index_of("f").unwrap(),
        ))));

        // physical → condition
        let condition = Condition::from_physical_expr(
            &expr,
            &HashMap::from([("f".to_string(), DataType::Utf8)]),
        );
        assert_eq!(condition, Condition::IsNotNull("f".to_string()));

        // condition → physical (the add-filter-back reconstruction)
        let rebuilt = condition.to_physical_expr(&schema, &[]).unwrap();
        assert_eq!(format!("{rebuilt}"), format!("{expr}"));

        // IS NULL round-trips the same way and maps to the key-term
        // complement (exact: writers omit nulls from _source AND key terms)
        let null_expr: Arc<dyn PhysicalExpr> = Arc::new(IsNullExpr::new(Arc::new(Column::new(
            "f",
            schema.index_of("f").unwrap(),
        ))));
        let null_condition = Condition::from_physical_expr(
            &null_expr,
            &HashMap::from([("f".to_string(), DataType::Utf8)]),
        );
        assert_eq!(null_condition, Condition::IsNull("f".to_string()));
        let rebuilt = null_condition.to_physical_expr(&schema, &[]).unwrap();
        assert_eq!(format!("{rebuilt}"), format!("{null_expr}"));
        assert!(
            null_condition.can_remove_filter(),
            "IS NULL bitmap is exact"
        );
        assert_eq!(
            null_condition.to_vix_query(&|_| vec![]).unwrap(),
            VixQuery::Not(Box::new(VixQuery::KeyExists {
                path: "f".to_string()
            }))
        );
        // three-valued logic over a file where `f` is all-null: IS NULL is
        // genuinely TRUE for every row — it must NEVER prune to Nothing
        // (the 2026-07-26 "IS NULL on absent field returns no rows"
        // suspicion), and it is never FALSE (so NOT(f IS NULL) prunes)
        let nulls = HashSet::from(["f".to_string()]);
        assert!(!null_condition.never_true_when_null(&nulls));
        assert!(null_condition.never_false_when_null(&nulls));
        assert!(
            Condition::Not(Box::new(null_condition.clone())).never_true_when_null(&nulls),
            "NOT(f IS NULL) on an all-null file matches nothing"
        );

        // a field missing from the schema is an error, not a panic
        let missing = Condition::IsNotNull("missing".to_string());
        assert!(missing.to_physical_expr(&schema, &[]).is_err());
    }

    #[test]
    fn test_to_vix_query_missing_field_is_skipped() {
        // File only indexes A; condition references B (a field added after
        // this file was written, so it has no index data here).
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::Equal("A".into(), "a".into()));
        cond.add_condition(Condition::Equal("B".into(), "b".into()));

        let (query, has_skipped) = cond
            .to_vix_query("test", &indexed(&["A"]), &tok, true)
            .expect("query build should succeed even when a field is missing");
        assert!(has_skipped, "missing field B should be reported as skipped");
        // Only A should be referenced; B was dropped.
        assert_eq!(query, exact("A", "a"));
    }

    #[test]
    fn test_to_vix_query_all_fields_missing_returns_error() {
        // File indexes none of the referenced fields.
        // Should return an error so the caller falls back to parquet scan.
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::Equal("A".into(), "a".into()));
        cond.add_condition(Condition::Equal("B".into(), "b".into()));

        let result = cond.to_vix_query("test", &indexed(&["other_field"]), &tok, true);
        assert!(
            result.is_err(),
            "should return error when all fields are missing"
        );
    }

    #[test]
    fn test_to_vix_query_single_condition_missing_field() {
        // Single condition whose field is missing — should return an error.
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::Equal("B".into(), "b".into()));

        let result = cond.to_vix_query("test", &indexed(&["A"]), &tok, true);
        assert!(
            result.is_err(),
            "should return error when the only field is missing"
        );
    }

    #[test]
    fn test_to_vix_query_missing_field_inside_nested_condition() {
        // A missing field anywhere inside a nested condition skips the
        // whole top-level condition.
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::Or(vec![
            Condition::Equal("A".into(), "a".into()),
            Condition::Equal("B".into(), "b".into()),
        ]));
        cond.add_condition(Condition::Equal("A".into(), "a2".into()));

        let (query, has_skipped) = cond
            .to_vix_query("test", &indexed(&["A"]), &tok, true)
            .unwrap();
        assert!(has_skipped);
        assert_eq!(query, exact("A", "a2"));
    }

    /// Absent fields (no document of the file carries the key): a condition
    /// that can never be TRUE on all-NULL input becomes [`VixQuery::Nothing`]
    /// — an exact empty result, never a skip. This is the fix for the
    /// absent-field full-scan cascade: the lone `Equal` used to leave
    /// `queries` empty (AllConditionsSkipped → file fully scanned).
    #[test]
    fn test_to_vix_query_absent_field_becomes_nothing() {
        // lone Equal on an absent field: evaluates (to nothing), no skip
        let mut lone = IndexCondition::new();
        lone.add_condition(Condition::Equal("B".into(), "b".into()));
        let (query, has_skipped) = lone
            .to_vix_query("test", &absent_unless(&["A"]), &tok, true)
            .expect("absent-field conditions must evaluate, not error");
        assert!(!has_skipped, "an absent field is exact, not a skip");
        assert_eq!(query, VixQuery::Nothing);

        // the other never-TRUE-on-NULL single-leaf shapes follow suit:
        // SQL three-valued logic (NULL != 'x' is UNKNOWN, not TRUE)
        for condition in [
            Condition::NotEqual("B".into(), "b".into()),
            Condition::In("B".into(), vec!["b".into()], false),
            Condition::In("B".into(), vec!["b".into()], true),
            Condition::StrMatch("B".into(), "b".into(), true),
            Condition::Regex("B".into(), "b.*".into()),
            // NOT over a pure comparison on the absent field is UNKNOWN
            // everywhere — never TRUE (must NOT become Not(Nothing) = all)
            Condition::Not(Box::new(Condition::Equal("B".into(), "b".into()))),
            // AND with a servable predicate can still never be TRUE
            Condition::And(vec![
                Condition::Equal("B".into(), "b".into()),
                Condition::Equal("A".into(), "a".into()),
            ]),
        ] {
            let cond = IndexCondition {
                conditions: vec![condition.clone()],
            };
            let (query, has_skipped) = cond
                .to_vix_query("test", &absent_unless(&["A"]), &tok, true)
                .unwrap_or_else(|e| panic!("{condition:?} must evaluate: {e}"));
            assert!(!has_skipped, "{condition:?} must not skip");
            assert_eq!(query, VixQuery::Nothing, "{condition:?}");
        }
    }

    /// An AND-list mixing an absent-field condition with a servable one:
    /// the absent one contributes `Nothing`, the servable one its term
    /// query — exact, no skip (the empty AND removes the file).
    #[test]
    fn test_to_vix_query_and_of_absent_and_term_conditions() {
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::Equal("B".into(), "b".into()));
        cond.add_condition(Condition::Equal("A".into(), "a".into()));
        let (query, has_skipped) = cond
            .to_vix_query("test", &absent_unless(&["A"]), &tok, true)
            .unwrap();
        assert!(!has_skipped);
        assert_eq!(
            query,
            VixQuery::And(vec![VixQuery::Nothing, exact("A", "a")])
        );
    }

    /// Shapes whose truth does not hinge on the absent field alone keep
    /// today's skip + filter-back (mapping them to `Nothing` would lose
    /// rows the servable side matches).
    #[test]
    fn test_to_vix_query_absent_field_mixed_shapes_still_skip() {
        for condition in [
            // OR with a servable predicate can be TRUE on its other side
            Condition::Or(vec![
                Condition::Equal("B".into(), "b".into()),
                Condition::Equal("A".into(), "a".into()),
            ]),
            // NOT(absent AND servable) is TRUE where the servable side is
            // genuinely FALSE
            Condition::Not(Box::new(Condition::And(vec![
                Condition::Equal("B".into(), "b".into()),
                Condition::Equal("A".into(), "a".into()),
            ]))),
        ] {
            let lone = IndexCondition {
                conditions: vec![condition.clone()],
            };
            let result = lone.to_vix_query("test", &absent_unless(&["A"]), &tok, true);
            assert!(
                result.is_err(),
                "{condition:?} alone must skip (AllConditionsSkipped)"
            );

            let mut with_term = IndexCondition::new();
            with_term.add_condition(condition.clone());
            with_term.add_condition(Condition::Equal("A".into(), "a2".into()));
            let (query, has_skipped) = with_term
                .to_vix_query("test", &absent_unless(&["A"]), &tok, true)
                .unwrap();
            assert!(has_skipped, "{condition:?} must report the skip");
            assert_eq!(query, exact("A", "a2"));
        }
    }

    /// A token-indexed field inside a nested shape (OR with an absent
    /// field) still skips the whole condition: a token superset exists
    /// only for a condition on the token-indexed field alone, and the file
    /// carries the fts field's rows, so the scan must re-check it even when
    /// the other referenced field is absent.
    #[test]
    fn test_to_vix_query_tokens_in_nested_shape_beats_absent_within_a_condition() {
        let caps = |name: &str| match name {
            "F" => FieldCap::Tokens,
            "B" => FieldCap::Absent,
            _ => FieldCap::Term,
        };
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::Or(vec![
            Condition::Equal("F".into(), "f".into()),
            Condition::Equal("B".into(), "b".into()),
        ]));
        assert!(cond.to_vix_query("test", &caps, &tok, true).is_err());

        cond.add_condition(Condition::Equal("A".into(), "a".into()));
        let (query, has_skipped) = cond.to_vix_query("test", &caps, &tok, true).unwrap();
        assert!(has_skipped);
        assert_eq!(query, exact("A", "a"));
    }

    /// Equality / positive IN on a token-indexed field narrows to the
    /// field-scoped AND of the value's tokens — a superset (`has_skipped`
    /// stays set) that still eliminates files lacking a token. Every other
    /// shape on the field, and a value with no index tokens, keeps the plain
    /// skip.
    #[test]
    fn test_to_vix_query_tokens_field_equality_narrows_to_token_superset() {
        // the canonical index tokenizer (what prod wires in), so the
        // expectations below are the real prod shapes
        let tok = |value: &str| vortex_index::o2_tokenize(value, 2, 64).collect::<Vec<_>>();
        let caps = |name: &str| match name {
            "body" => FieldCap::Tokens,
            _ => FieldCap::Term,
        };
        let scoped = |query: VixQuery| VixQuery::FullText {
            fields: vec!["body".to_string()],
            query: Box::new(query),
        };
        let token = |value: &str| VixQuery::TokenAnyField {
            token: value.as_bytes().to_vec(),
        };

        // body = 'Sending deploy callback' AND svc = 'x': tokens, sorted and
        // deduplicated, scoped to body; the exact conjunct stays
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::Equal(
            "body".into(),
            "Sending deploy deploy callback".into(),
        ));
        cond.add_condition(Condition::Equal("svc".into(), "x".into()));
        let (query, has_skipped) = cond.to_vix_query("test", &caps, &tok, true).unwrap();
        assert!(has_skipped, "a token superset is not the exact predicate");
        assert_eq!(
            query,
            VixQuery::And(vec![
                scoped(VixQuery::And(vec![
                    token("callback"),
                    token("deploy"),
                    token("sending"),
                ])),
                exact("svc", "x"),
            ])
        );

        // a lone equality is served (no AllConditionsSkipped): the file
        // is eliminated when its tokens are absent
        let mut lone = IndexCondition::new();
        lone.add_condition(Condition::Equal("body".into(), "needle".into()));
        let (query, has_skipped) = lone.to_vix_query("test", &caps, &tok, true).unwrap();
        assert!(has_skipped);
        assert_eq!(query, scoped(token("needle")));

        // IN: OR of the per-value shapes
        let mut list = IndexCondition::new();
        list.add_condition(Condition::In(
            "body".into(),
            vec!["aa bb".into(), "cc".into()],
            false,
        ));
        let (query, has_skipped) = list.to_vix_query("test", &caps, &tok, true).unwrap();
        assert!(has_skipped);
        assert_eq!(
            query,
            scoped(VixQuery::Or(vec![
                VixQuery::And(vec![token("aa"), token("bb")]),
                token("cc"),
            ]))
        );

        // shapes without a superset keep the skip: NOT IN, !=, regex, a
        // value that tokenizes to nothing (punctuation only, or below the
        // minimum token length), an IN with such a value (str_match has its
        // own token decomposition, tested below)
        for condition in [
            Condition::In("body".into(), vec!["aa".into()], true),
            Condition::NotEqual("body".into(), "aa".into()),
            Condition::Regex("body".into(), "aa.*".into()),
            Condition::Equal("body".into(), "!!".into()),
            Condition::Equal("body".into(), "a".into()),
            Condition::In("body".into(), vec!["aa".into(), "!!".into()], false),
        ] {
            let mut cond = IndexCondition::new();
            cond.add_condition(condition.clone());
            assert!(
                cond.to_vix_query("test", &caps, &tok, true).is_err(),
                "{condition:?} alone must skip (AllConditionsSkipped)"
            );
            cond.add_condition(Condition::Equal("svc".into(), "x".into()));
            let (query, has_skipped) = cond.to_vix_query("test", &caps, &tok, true).unwrap();
            assert!(has_skipped, "{condition:?} must report the skip");
            assert_eq!(query, exact("svc", "x"), "{condition:?}");
        }
    }

    /// The token-level decomposition of a `str_match` needle
    /// ([`str_match_token_superset`]): the needle's ASCII runs carved
    /// exactly like the writer's tokenizer, boundary runs relaxed
    /// (Contains / Prefix), interior runs and non-ASCII alphanumeric chars
    /// exact tokens, sub-minimum runs dropped, everything lowercased.
    #[test]
    fn test_str_match_token_superset_decomposition() {
        let token = |value: &str| VixQuery::TokenAnyField {
            token: value.as_bytes().to_vec(),
        };
        let contains = |value: &str| VixQuery::Contains {
            field: None,
            needle: value.as_bytes().to_vec(),
            case_insensitive: false,
        };
        let prefix = |value: &str| VixQuery::Prefix {
            field: None,
            prefix: value.as_bytes().to_vec(),
        };
        let and = |leaves: Vec<VixQuery>| VixQuery::And(leaves);

        // one bare run: a plain Contains (the row's token may extend both
        // ways)
        assert_eq!(
            str_match_token_superset("asagent1", 2),
            Some(contains("asagent1"))
        );

        // interior run bounded both sides: exact token; first run
        // (needle starts alphanumeric): Contains; last run (needle ends
        // alphanumeric): Prefix
        assert_eq!(
            str_match_token_superset("deploy callback", 2),
            Some(and(vec![contains("deploy"), prefix("callback")]))
        );
        assert_eq!(
            str_match_token_superset("Sending deploy callback.", 2),
            Some(and(vec![
                contains("sending"),
                token("deploy"),
                // the trailing `.` bounds the last run, so it is an
                // exact token, not a Prefix
                token("callback"),
            ]))
        );

        // a non-ASCII alphanumeric char is a standalone token wherever it
        // sits, so it makes BOTH neighboring ASCII runs interior
        assert_eq!(
            str_match_token_superset("用户admin", 2),
            Some(and(vec![token("用"), token("户"), prefix("admin"),]))
        );

        // short runs are dropped from the requirements (they are not
        // indexed): " x" leaves nothing, "as x y1" keeps the two long runs
        assert_eq!(str_match_token_superset(" x", 2), None);
        assert_eq!(
            str_match_token_superset("as x y1", 2),
            Some(and(vec![contains("as"), prefix("y1")]))
        );

        // case-insensitive by construction: the needle is lowercased like
        // the indexed tokens; a needle of only delimiters narrows nothing
        assert_eq!(
            str_match_token_superset("Deploy CALLBACK", 2),
            Some(and(vec![contains("deploy"), prefix("callback"),]))
        );
        assert_eq!(str_match_token_superset(" !! ", 2), None);

        // a custom minimum token length drops longer runs too
        assert_eq!(str_match_token_superset("ab cde", 3), Some(prefix("cde")));
        // long runs are kept as written: a row that indexed them matches,
        // one whose tokenizer dropped them is the accepted miss
        let long = "x".repeat(70);
        assert_eq!(str_match_token_superset(&long, 2), Some(contains(&long)));
    }

    /// A `str_match` on a token-indexed field narrows to the needle's
    /// decomposed token leaves (verdict `Superset`, filter re-applied); a
    /// needle with no indexable run keeps the plain skip.
    #[test]
    fn test_to_vix_query_tokens_field_str_match_narrows() {
        let caps = |name: &str| match name {
            "body" => FieldCap::Tokens,
            _ => FieldCap::Term,
        };
        let scoped = |query: VixQuery| VixQuery::FullText {
            fields: vec!["body".to_string()],
            query: Box::new(query),
        };

        // the decomposition scoped to the field, Superset verdict
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::StrMatch(
            "body".into(),
            "deploy callback".into(),
            true,
        ));
        cond.add_condition(Condition::Equal("svc".into(), "x".into()));
        let (query, verdicts) = cond
            .to_vix_query_detailed("test", &caps, &tok, true)
            .unwrap();
        assert_eq!(
            query,
            VixQuery::And(vec![
                scoped(VixQuery::And(vec![
                    VixQuery::Contains {
                        field: None,
                        needle: b"deploy".to_vec(),
                        case_insensitive: false,
                    },
                    VixQuery::Prefix {
                        field: None,
                        prefix: b"callback".to_vec(),
                    },
                ])),
                exact("svc", "x"),
            ])
        );
        assert_eq!(
            verdicts,
            vec![ConjunctVerdict::Superset, ConjunctVerdict::Exact]
        );

        // case sensitivity does not change the leaves (verification
        // re-applies the exact predicate)
        let mut insensitive = IndexCondition::new();
        insensitive.add_condition(Condition::StrMatch(
            "body".into(),
            "Deploy CALLBACK".into(),
            false,
        ));
        let (query, verdicts) = insensitive
            .to_vix_query_detailed("test", &caps, &tok, true)
            .unwrap();
        assert_eq!(
            query,
            scoped(VixQuery::And(vec![
                VixQuery::Contains {
                    field: None,
                    needle: b"deploy".to_vec(),
                    case_insensitive: false,
                },
                VixQuery::Prefix {
                    field: None,
                    prefix: b"callback".to_vec(),
                },
            ]))
        );
        assert_eq!(verdicts, vec![ConjunctVerdict::Superset]);

        // a needle whose runs are all sub-minimum: no narrowing possible
        let mut short = IndexCondition::new();
        short.add_condition(Condition::StrMatch("body".into(), " x".into(), true));
        assert!(
            short
                .to_vix_query_detailed("test", &caps, &tok, true)
                .is_err(),
            "a needle with no indexable runs skips (AllConditionsSkipped)"
        );
        let mut short_and = IndexCondition::new();
        short_and.add_condition(Condition::StrMatch("body".into(), " x".into(), true));
        short_and.add_condition(Condition::Equal("svc".into(), "x".into()));
        let (query, verdicts) = short_and
            .to_vix_query_detailed("test", &caps, &tok, true)
            .unwrap();
        assert_eq!(query, exact("svc", "x"));
        assert_eq!(
            verdicts,
            vec![ConjunctVerdict::Skipped, ConjunctVerdict::Exact]
        );
    }

    /// The canonical index tokenizer with default limits — matching
    /// `vix::index_match_all_tokens` so token superset expectations match
    /// the engine.
    fn index_tok(value: &str) -> Vec<String> {
        vortex_index::o2_tokenize(value, 2, 64).collect()
    }

    /// `body` is token-indexed only, every other field term-indexed.
    fn body_is_tokens(name: &str) -> FieldCap {
        match name {
            "body" => FieldCap::Tokens,
            _ => FieldCap::Term,
        }
    }

    fn body_scoped(query: VixQuery) -> VixQuery {
        VixQuery::FullText {
            fields: vec!["body".to_string()],
            query: Box::new(query),
        }
    }

    fn token(value: &str) -> VixQuery {
        VixQuery::TokenAnyField {
            token: value.as_bytes().to_vec(),
        }
    }

    fn token_contains(value: &str) -> VixQuery {
        VixQuery::Contains {
            field: None,
            needle: value.as_bytes().to_vec(),
            case_insensitive: false,
        }
    }

    fn token_prefix(value: &str) -> VixQuery {
        VixQuery::Prefix {
            field: None,
            prefix: value.as_bytes().to_vec(),
        }
    }

    fn body_prefix(prefix: &str) -> Condition {
        Condition::Prefix("body".into(), prefix.into())
    }

    fn body_str_match(needle: &str) -> Condition {
        Condition::StrMatch("body".into(), needle.into(), true)
    }

    /// `condition` must be served as a token superset: alone it is the
    /// scoped `leaves` with the `Superset` verdict (never `Exact`, so the
    /// filter is re-applied), and next to an exact conjunct it is ANDed
    /// with it.
    fn assert_token_superset(condition: Condition, leaves: VixQuery) {
        let expected = body_scoped(leaves);
        let mut cond = IndexCondition::new();
        cond.add_condition(condition.clone());
        let (query, verdicts) = cond
            .to_vix_query_detailed("test", &body_is_tokens, &index_tok, true)
            .unwrap_or_else(|e| panic!("{condition:?} must be served: {e}"));
        assert_eq!(query, expected, "{condition:?}");
        assert_eq!(verdicts, vec![ConjunctVerdict::Superset], "{condition:?}");
        let (_, has_skipped) = cond
            .to_vix_query("test", &body_is_tokens, &index_tok, true)
            .unwrap();
        assert!(
            has_skipped,
            "{condition:?}: a superset re-applies the filter"
        );

        cond.add_condition(Condition::Equal("svc".into(), "x".into()));
        let (query, verdicts) = cond
            .to_vix_query_detailed("test", &body_is_tokens, &index_tok, true)
            .unwrap();
        assert_eq!(
            query,
            VixQuery::And(vec![expected, exact("svc", "x")]),
            "{condition:?}"
        );
        assert_eq!(
            verdicts,
            vec![ConjunctVerdict::Superset, ConjunctVerdict::Exact],
            "{condition:?}"
        );
    }

    /// `condition` must stay unservable: alone the file has no query at
    /// all (`AllConditionsSkipped`), and next to an exact conjunct it
    /// contributes nothing to the query and is reported `Skipped`.
    fn assert_token_skip(condition: Condition) {
        let mut cond = IndexCondition::new();
        cond.add_condition(condition.clone());
        let error = cond
            .to_vix_query_detailed("test", &body_is_tokens, &index_tok, true)
            .expect_err(&format!("{condition:?} alone must skip"));
        assert!(error.is::<AllConditionsSkipped>(), "{condition:?}: {error}");

        cond.add_condition(Condition::Equal("svc".into(), "x".into()));
        let (query, verdicts) = cond
            .to_vix_query_detailed("test", &body_is_tokens, &index_tok, true)
            .unwrap();
        assert_eq!(query, exact("svc", "x"), "{condition:?}");
        assert_eq!(
            verdicts,
            vec![ConjunctVerdict::Skipped, ConjunctVerdict::Exact],
            "{condition:?}"
        );
    }

    /// `LIKE 'prefix%'` on a token-indexed field narrows to the tokens
    /// that are COMPLETE inside the prefix (ended by a delimiter the prefix
    /// itself contains), sorted and deduplicated like an equality's. The
    /// trailing run is open — the row may continue it into a longer token —
    /// so it is never a required token.
    #[test]
    fn test_to_vix_query_tokens_field_like_prefix_narrows_to_complete_tokens() {
        // `widget` may continue (`widgets`), while `archive` and `pending`
        // are complete tokens of every matching row
        assert_token_superset(
            body_prefix("Archive pending widget"),
            VixQuery::And(vec![token("archive"), token("pending")]),
        );
        // a prefix ending in a delimiter closes its last run too
        assert_token_superset(
            body_prefix("Archive pending widget "),
            VixQuery::And(vec![token("archive"), token("pending"), token("widget")]),
        );
        // one complete token: a bare leaf; any non-alphanumeric char is a
        // delimiter; duplicates collapse
        assert_token_superset(body_prefix("deploy: start"), token("deploy"));
        assert_token_superset(body_prefix("[ERROR] ERROR error co"), token("error"));
        // complete runs the writer does not index (below the minimum token
        // length) are not required; the others still are
        assert_token_superset(
            body_prefix("GET /a/v2/users/4"),
            VixQuery::And(vec![token("get"), token("users"), token("v2")]),
        );
        // the writer drops a 64-byte run (the cap is exclusive) and keeps a
        // 63-byte one: the superset requires exactly what was indexed
        let (kept, dropped) = ("y".repeat(63), "z".repeat(64));
        assert_token_superset(
            body_prefix(&format!("ok {kept} {dropped} tail")),
            VixQuery::And(vec![token("ok"), token(&kept)]),
        );
    }

    /// A prefix with no complete index token narrows nothing and keeps
    /// today's skip: a single open run, only delimiters, only runs below
    /// the minimum token length, only a run at the tokenizer's length cap.
    #[test]
    fn test_to_vix_query_tokens_field_like_prefix_without_complete_token_skips() {
        for prefix in [
            "Archive",
            "widget42",
            "!!",
            " - ",
            "[",
            "a b c",
            "x-y",
            "a ",
            "/a/b/widget",
            "🚀🎉 go",
        ] {
            assert_token_skip(body_prefix(prefix));
        }
        // the only complete run sits at the length cap: never indexed
        assert_token_skip(body_prefix(&format!("{} tail", "z".repeat(64))));
    }

    /// Non-ASCII prefixes follow the tokenizer exactly: a non-ASCII
    /// alphanumeric char is a token of its own wherever it sits (so it is
    /// complete even as the last char of the prefix) and it ends the ASCII
    /// run before it; other non-ASCII chars are delimiters.
    #[test]
    fn test_to_vix_query_tokens_field_like_prefix_non_ascii() {
        // the trailing ASCII run is open, the CJK chars before it are
        // complete tokens (sorted by bytes)
        assert_token_superset(
            body_prefix("用户admin"),
            VixQuery::And(vec![token("户"), token("用")]),
        );
        // a CJK char after the ASCII run closes it and is itself complete
        assert_token_superset(
            body_prefix("用户admin登"),
            VixQuery::And(vec![token("admin"), token("户"), token("用"), token("登")]),
        );
        // an accented letter splits the run: `caf` is closed by `é`, which
        // is a 2-byte token; uppercase folds like the indexed tokens
        assert_token_superset(
            body_prefix("café"),
            VixQuery::And(vec![token("caf"), token("é")]),
        );
        assert_token_superset(body_prefix("É"), token("é"));
        // an emoji is a delimiter: it closes `go`, and is never a token
        assert_token_superset(body_prefix("go🚀now"), token("go"));
        // the same letters without the closing char: one open run
        assert_token_skip(body_prefix("caf"));
        assert_token_skip(body_prefix("🚀now"));
    }

    /// An OR of conditions on one token-indexed field is the OR of its
    /// arms' supersets: `str_match` arms, and equality / IN / prefix arms
    /// mixed with them.
    #[test]
    fn test_to_vix_query_tokens_field_or_combines_arm_supersets() {
        // OR of two str_match (case sensitivity does not change the leaves)
        assert_token_superset(
            Condition::Or(vec![
                body_str_match("sync webhook"),
                Condition::StrMatch("body".into(), "WORKER42".into(), false),
            ]),
            VixQuery::Or(vec![
                VixQuery::And(vec![token_contains("sync"), token_prefix("webhook")]),
                token_contains("worker42"),
            ]),
        );
        // equality, str_match, prefix and IN arms mixed
        assert_token_superset(
            Condition::Or(vec![
                Condition::Equal("body".into(), "Sending sync".into()),
                body_str_match("worker42"),
                body_prefix("Archive pending widget"),
                Condition::In("body".into(), vec!["aa bb".into(), "cc".into()], false),
            ]),
            VixQuery::Or(vec![
                VixQuery::And(vec![token("sending"), token("sync")]),
                token_contains("worker42"),
                VixQuery::And(vec![token("archive"), token("pending")]),
                VixQuery::Or(vec![
                    VixQuery::And(vec![token("aa"), token("bb")]),
                    token("cc"),
                ]),
            ]),
        );
        // a nested OR is the OR of its own arms
        assert_token_superset(
            Condition::Or(vec![
                Condition::Or(vec![body_str_match("alpha"), body_str_match("beta")]),
                Condition::Equal("body".into(), "needle".into()),
            ]),
            VixQuery::Or(vec![
                VixQuery::Or(vec![token_contains("alpha"), token_contains("beta")]),
                token("needle"),
            ]),
        );
    }

    /// ONE arm without a superset disables the whole OR: the rows only
    /// that arm matches carry none of the other arms' tokens, so any
    /// narrowing would lose them.
    #[test]
    fn test_to_vix_query_tokens_field_or_with_an_unservable_arm_skips() {
        for arm in [
            // no index token at all
            body_str_match(" x"),
            Condition::Equal("body".into(), "!!".into()),
            body_prefix("Archive"),
            Condition::In("body".into(), vec!["aa".into(), "!!".into()], false),
            // shapes that never have a token superset
            Condition::Regex("body".into(), "aa.*".into()),
            Condition::NotEqual("body".into(), "aa".into()),
            Condition::In("body".into(), vec!["aa".into()], true),
            Condition::IsNull("body".into()),
            Condition::IsNotNull("body".into()),
            Condition::MatchAll("deploy".into()),
            Condition::All(),
            Condition::Not(Box::new(body_str_match("webhook"))),
            // a nested AND whose arms all lack one
            Condition::And(vec![
                Condition::NotEqual("body".into(), "aa".into()),
                body_str_match(" x"),
            ]),
            // a nested OR that itself has an unservable arm
            Condition::Or(vec![body_str_match("webhook"), body_prefix("Archive")]),
        ] {
            assert_token_skip(Condition::Or(vec![body_str_match("deploy"), arm.clone()]));
            // the position of the arm does not matter
            assert_token_skip(Condition::Or(vec![arm, body_str_match("deploy")]));
        }
    }

    /// An AND of conditions on one token-indexed field is the AND of the
    /// supersets of the arms that have one (dropping an arm only widens an
    /// AND), also nested inside an OR — where an AND without any superset
    /// counts as an unservable arm.
    #[test]
    fn test_to_vix_query_tokens_field_nested_and_or_trees() {
        // AND nested inside OR
        assert_token_superset(
            Condition::Or(vec![
                Condition::And(vec![
                    body_str_match("sync webhook"),
                    body_prefix("Archive pending widget"),
                ]),
                Condition::Equal("body".into(), "needle".into()),
            ]),
            VixQuery::Or(vec![
                VixQuery::And(vec![
                    VixQuery::And(vec![token_contains("sync"), token_prefix("webhook")]),
                    VixQuery::And(vec![token("archive"), token("pending")]),
                ]),
                token("needle"),
            ]),
        );
        // the AND arm keeps only the members that have a superset: the
        // negation and the token-less needle narrow nothing
        assert_token_superset(
            Condition::Or(vec![
                Condition::And(vec![
                    Condition::NotEqual("body".into(), "aa".into()),
                    body_str_match("deploy"),
                    body_str_match(" x"),
                ]),
                Condition::Equal("body".into(), "needle".into()),
            ]),
            VixQuery::Or(vec![token_contains("deploy"), token("needle")]),
        );
        // a single AND conjunct (not split into conjuncts by the caller)
        assert_token_superset(
            Condition::And(vec![
                body_str_match("sync"),
                body_prefix("Archive pending widget"),
            ]),
            VixQuery::And(vec![
                token_contains("sync"),
                VixQuery::And(vec![token("archive"), token("pending")]),
            ]),
        );
        // OR nested inside AND: the OR with an unservable arm contributes
        // nothing, the other member still narrows
        assert_token_superset(
            Condition::And(vec![
                Condition::Or(vec![body_str_match("deploy"), body_str_match(" x")]),
                Condition::Equal("body".into(), "needle".into()),
            ]),
            token("needle"),
        );
        // an AND none of whose members has a superset stays skipped
        assert_token_skip(Condition::And(vec![
            Condition::NotEqual("body".into(), "aa".into()),
            body_str_match(" x"),
        ]));
    }

    /// Negations never gain a superset: the complement of a superset is
    /// not a superset of the complement. This holds for every newly served
    /// shape, also under a double negation and inside an AND of negations.
    #[test]
    fn test_to_vix_query_tokens_field_negated_forms_gain_no_superset() {
        let or = Condition::Or(vec![body_str_match("deploy"), body_str_match("webhook")]);
        let not = |condition: Condition| Condition::Not(Box::new(condition));
        for condition in [
            not(body_prefix("Archive pending widget")),
            not(body_str_match("deploy")),
            not(Condition::Equal("body".into(), "needle".into())),
            not(or.clone()),
            not(Condition::And(vec![
                body_str_match("deploy"),
                body_prefix("Archive pending widget"),
            ])),
            not(not(body_str_match("deploy"))),
            Condition::NotEqual("body".into(), "needle".into()),
            Condition::In("body".into(), vec!["needle".into()], true),
            Condition::And(vec![
                not(body_str_match("deploy")),
                not(body_prefix("Archive pending widget")),
            ]),
            Condition::Or(vec![not(body_str_match("deploy")), or]),
        ] {
            assert!(
                condition.fts_superset_query("body", &index_tok).is_none(),
                "{condition:?}"
            );
            assert_token_skip(condition);
        }
    }

    /// The token superset belongs to ONE token-indexed field: a tree that
    /// also names another field is skipped whole, whatever that field's
    /// capability, and the builder asked for one field ignores conditions
    /// on another.
    #[test]
    fn test_to_vix_query_tokens_field_superset_is_single_field() {
        // Positive multi-field OR combining a token-indexed arm with a
        // term-indexed arm is evaluated arm-by-arm as a Superset OR.
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::Or(vec![
            body_str_match("deploy"),
            Condition::Equal("svc".into(), "x".into()),
        ]));
        let (query, verdicts) = cond
            .to_vix_query_detailed("test", &body_is_tokens, &index_tok, true)
            .unwrap();
        assert_eq!(
            query,
            VixQuery::Or(vec![body_scoped(token_contains("deploy")), exact("svc", "x")])
        );
        assert_eq!(verdicts, vec![ConjunctVerdict::Superset]);

        // A nested AND over two fields still skips whole.
        assert_token_skip(Condition::And(vec![
            body_str_match("deploy"),
            Condition::Equal("svc".into(), "x".into()),
        ]));

        // Two token-indexed fields: positive OR evaluates per arm as Superset,
        // while a nested AND over two token-indexed fields still skips.
        let both_tokens = |name: &str| match name {
            "body" | "message" => FieldCap::Tokens,
            _ => FieldCap::Term,
        };
        let mut or_two = IndexCondition::new();
        or_two.add_condition(Condition::Or(vec![
            body_str_match("deploy"),
            Condition::StrMatch("message".into(), "deploy".into(), true),
        ]));
        let (query, verdicts) = or_two
            .to_vix_query_detailed("test", &both_tokens, &index_tok, true)
            .unwrap();
        assert_eq!(
            query,
            VixQuery::Or(vec![
                body_scoped(token_contains("deploy")),
                VixQuery::FullText {
                    fields: vec!["message".to_string()],
                    query: Box::new(token_contains("deploy")),
                },
            ])
        );
        assert_eq!(verdicts, vec![ConjunctVerdict::Superset]);

        let mut and_two = IndexCondition::new();
        and_two.add_condition(Condition::And(vec![
            body_prefix("Archive pending widget"),
            Condition::Equal("message".into(), "needle".into()),
        ]));
        let error = and_two
            .to_vix_query_detailed("test", &both_tokens, &index_tok, true)
            .expect_err("an AND over two token-indexed fields must skip");
        assert!(error.is::<AllConditionsSkipped>(), "{error}");

        // the builder itself: nothing for a field the condition is not on
        assert!(
            Condition::Prefix("other".into(), "aa bb cc".into())
                .fts_superset_query("body", &index_tok)
                .is_none()
        );
        assert!(
            Condition::Or(vec![
                body_str_match("deploy"),
                Condition::StrMatch("other".into(), "deploy".into(), true),
            ])
            .fts_superset_query("body", &index_tok)
            .is_none()
        );
    }

    #[test]
    fn test_flatten_positive_or_arms_iterative_handles_deep_chain_and_cap() {
        // 5,000-deep left-skewed nested OR must not overflow the stack.
        let mut deep = Condition::Equal("a".into(), "0".into());
        for i in 1..5000 {
            deep = Condition::Or(vec![deep, Condition::Equal("a".into(), i.to_string())]);
        }
        let mut out = Vec::new();
        assert!(!flatten_positive_or_arms(&deep, MAX_PER_ARM_OR_ARMS, &mut out));
        assert_eq!(out.len(), MAX_PER_ARM_OR_ARMS);
        // Iterative drop so debug test thread doesn't recurse on Drop.
        let mut stack = vec![deep];
        while let Some(c) = stack.pop() {
            if let Condition::Or(items) = c {
                stack.extend(items);
            }
        }
    }

    /// A file whose active full-text scope is only partly token-indexed
    /// cannot evaluate ANY full-text predicate (its index would miss rows
    /// matching in the unindexed column): with `fulltext_servable = false`
    /// every condition using match_all — bare, nested in OR/NOT, fuzzy — is
    /// skipped with `has_skipped`, the exact conjuncts still build the
    /// query, and a lone full-text condition is AllConditionsSkipped.
    /// Token supersets of fts-field equalities are not full-text predicates
    /// and stay.
    #[test]
    fn test_to_vix_query_unservable_fulltext_skips_only_fulltext_conditions() {
        let caps = |name: &str| match name {
            "body" => FieldCap::Tokens,
            _ => FieldCap::Term,
        };
        let mut cond = IndexCondition::new();
        cond.add_condition(Condition::MatchAll("deploy status".into()));
        cond.add_condition(Condition::Or(vec![
            Condition::MatchAll("xyz".into()),
            Condition::Equal("svc".into(), "y".into()),
        ]));
        cond.add_condition(Condition::Not(Box::new(Condition::FuzzyMatchAll(
            "abc".into(),
            1,
        ))));
        cond.add_condition(Condition::Equal("svc".into(), "x".into()));
        cond.add_condition(Condition::Equal("body".into(), "needle".into()));
        let (query, has_skipped) = cond.to_vix_query("test", &caps, &tok, false).unwrap();
        assert!(has_skipped);
        assert_eq!(
            query,
            VixQuery::And(vec![
                exact("svc", "x"),
                VixQuery::FullText {
                    fields: vec!["body".to_string()],
                    query: Box::new(VixQuery::TokenAnyField {
                        token: b"needle".to_vec(),
                    }),
                },
            ])
        );
        // the same conditions evaluate full text when the scope is servable
        let (query, _) = cond.to_vix_query("test", &caps, &tok, true).unwrap();
        assert!(matches!(&query, VixQuery::And(subs) if subs.len() == 5));

        let mut lone = IndexCondition::new();
        lone.add_condition(Condition::MatchAll("deploy".into()));
        assert!(lone.to_vix_query("test", &caps, &tok, false).is_err());
        // `match_all('*')` / empty are condition-all, never full text
        let mut all = IndexCondition::new();
        all.add_condition(Condition::MatchAll("*".into()));
        let (query, has_skipped) = all.to_vix_query("test", &caps, &tok, false).unwrap();
        assert!(!has_skipped);
        assert_eq!(query, VixQuery::All);
    }

    #[test]
    fn test_condition_to_vix_query_equal_and_not_equal() {
        assert_eq!(
            Condition::Equal("f".into(), "v".into())
                .to_vix_query(&tok)
                .unwrap(),
            exact("f", "v")
        );
        // != carries the non-null guard (SQL three-valued logic)
        assert_eq!(
            Condition::NotEqual("f".into(), "v".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::And(vec![
                VixQuery::Not(Box::new(exact("f", "v"))),
                VixQuery::KeyExists {
                    path: "f".to_string()
                },
            ])
        );
    }

    #[test]
    fn test_condition_to_vix_query_in() {
        let cond = Condition::In("f".into(), vec!["a".into(), "b".into()], false);
        assert_eq!(
            cond.to_vix_query(&tok).unwrap(),
            VixQuery::Or(vec![exact("f", "a"), exact("f", "b")])
        );

        // NOT IN carries the non-null guard (SQL three-valued logic)
        let negated = Condition::In("f".into(), vec!["a".into()], true);
        assert_eq!(
            negated.to_vix_query(&tok).unwrap(),
            VixQuery::And(vec![
                VixQuery::Not(Box::new(VixQuery::Or(vec![exact("f", "a")]))),
                VixQuery::KeyExists {
                    path: "f".to_string()
                },
            ])
        );
    }

    #[test]
    fn test_condition_to_vix_query_str_match_and_regex() {
        assert_eq!(
            Condition::StrMatch("f".into(), "Err".into(), true)
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::Contains {
                field: Some("f".to_string()),
                needle: b"Err".to_vec(),
                case_insensitive: false,
            }
        );
        assert_eq!(
            Condition::StrMatch("f".into(), "Err".into(), false)
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::Contains {
                field: Some("f".to_string()),
                needle: b"Err".to_vec(),
                case_insensitive: true,
            }
        );
        assert_eq!(
            Condition::Regex("f".into(), "err.*".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::Regex {
                field: Some("f".to_string()),
                pattern: "err.*".to_string(),
            }
        );
    }

    #[test]
    fn test_condition_to_vix_query_fuzzy_clamps_distance() {
        assert_eq!(
            Condition::FuzzyMatchAll("test".into(), 1)
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::Fuzzy {
                token: "test".to_string(),
                distance: 1,
            }
        );
        // distances above 2 are clamped (levenshtein automaton limit)
        assert_eq!(
            Condition::FuzzyMatchAll("test".into(), 5)
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::Fuzzy {
                token: "test".to_string(),
                distance: 2,
            }
        );
        assert!(
            Condition::FuzzyMatchAll(String::new(), 1)
                .to_vix_query(&tok)
                .is_err()
        );
    }

    #[test]
    fn test_condition_to_vix_query_bool_combinators() {
        let a = Condition::Equal("a".into(), "1".into());
        let b = Condition::Equal("b".into(), "2".into());
        assert_eq!(
            Condition::And(vec![a.clone(), b.clone()])
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::And(vec![exact("a", "1"), exact("b", "2")])
        );
        assert_eq!(
            Condition::Or(vec![a.clone(), b.clone()])
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::Or(vec![exact("a", "1"), exact("b", "2")])
        );
        assert_eq!(
            Condition::Not(Box::new(a)).to_vix_query(&tok).unwrap(),
            VixQuery::Not(Box::new(exact("a", "1")))
        );
        assert_eq!(Condition::All().to_vix_query(&tok).unwrap(), VixQuery::All);
    }

    // MatchAll translation table:
    //   ""/"*"        -> All
    //   plain token   -> TokenAnyField (lowercased by the tokenizer)
    //   trailing `x*` -> Prefix
    //   `*x*`         -> Contains (case-insensitive)
    //   leading `*x`  -> Regex `.*x` (regex-escaped token)
    //   multi token   -> And of the per-token queries
    #[test]
    fn test_condition_to_vix_query_match_all_empty_and_star() {
        assert_eq!(
            Condition::MatchAll(String::new())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::All
        );
        assert_eq!(
            Condition::MatchAll("*".into()).to_vix_query(&tok).unwrap(),
            VixQuery::All
        );
    }

    #[test]
    fn test_condition_to_vix_query_match_all_plain_token() {
        assert_eq!(
            Condition::MatchAll("error".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::TokenAnyField {
                token: b"error".to_vec(),
            }
        );
        // the search tokenizer lowercases, matching build-time tokens
        assert_eq!(
            Condition::MatchAll("Error".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::TokenAnyField {
                token: b"error".to_vec(),
            }
        );
    }

    #[test]
    fn test_condition_to_vix_query_match_all_trailing_star() {
        assert_eq!(
            Condition::MatchAll("err*".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::Prefix {
                field: None,
                prefix: b"err".to_vec(),
            }
        );
    }

    #[test]
    fn test_condition_to_vix_query_match_all_contains() {
        assert_eq!(
            Condition::MatchAll("*err*".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::Contains {
                field: None,
                needle: b"err".to_vec(),
                case_insensitive: true,
            }
        );
    }

    #[test]
    fn test_condition_to_vix_query_match_all_leading_star() {
        assert_eq!(
            Condition::MatchAll("*err".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::Regex {
                field: None,
                pattern: ".*err".to_string(),
            }
        );
    }

    #[test]
    fn test_condition_to_vix_query_match_all_multi_token() {
        assert_eq!(
            Condition::MatchAll("search term".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::And(vec![
                VixQuery::TokenAnyField {
                    token: b"search".to_vec(),
                },
                VixQuery::TokenAnyField {
                    token: b"term".to_vec(),
                },
            ])
        );
        // trailing star applies to the last token only
        assert_eq!(
            Condition::MatchAll("search term*".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::And(vec![
                VixQuery::TokenAnyField {
                    token: b"search".to_vec(),
                },
                VixQuery::Prefix {
                    field: None,
                    prefix: b"term".to_vec(),
                },
            ])
        );
        // leading star applies to the first token only
        assert_eq!(
            Condition::MatchAll("*search term".into())
                .to_vix_query(&tok)
                .unwrap(),
            VixQuery::And(vec![
                VixQuery::TokenAnyField {
                    token: b"term".to_vec(),
                },
                VixQuery::Regex {
                    field: None,
                    pattern: ".*search".to_string(),
                },
            ])
        );
    }

    #[test]
    fn test_condition_to_vix_query_match_all_no_tokens_is_error() {
        // wildcards with no token content cannot be translated
        assert!(Condition::MatchAll("**".into()).to_vix_query(&tok).is_err());
    }

    // ---- numeric/bool comparisons (Condition::NumericCmp) ----

    fn probe(field: &str, token: Vec<u8>) -> VixQuery {
        VixQuery::Exact {
            field: field.to_string(),
            token,
        }
    }

    #[test]
    fn test_normalize_numeric_literal_per_kind() {
        use NumericKind::*;
        // Int: integral texts only, normalized through the value
        assert_eq!(normalize_numeric_literal(Int, "38"), Some("38".into()));
        assert_eq!(normalize_numeric_literal(Int, "+38"), Some("38".into()));
        assert_eq!(normalize_numeric_literal(Int, "-5"), Some("-5".into()));
        assert_eq!(normalize_numeric_literal(Int, "38.0"), Some("38".into()));
        assert_eq!(normalize_numeric_literal(Int, "1e3"), Some("1000".into()));
        assert_eq!(
            normalize_numeric_literal(Int, "18446744073709551615"),
            Some("18446744073709551615".into())
        );
        assert_eq!(normalize_numeric_literal(Int, "38.5"), None);
        assert_eq!(normalize_numeric_literal(Int, "abc"), None);
        assert_eq!(normalize_numeric_literal(Int, "NaN"), None);
        // Float: any finite f64, ryu shortest text
        assert_eq!(normalize_numeric_literal(Float, "38"), Some("38.0".into()));
        assert_eq!(
            normalize_numeric_literal(Float, "38.50"),
            Some("38.5".into())
        );
        assert_eq!(
            normalize_numeric_literal(Float, "1e20"),
            Some("1e20".into())
        );
        assert_eq!(normalize_numeric_literal(Float, "NaN"), None);
        assert_eq!(normalize_numeric_literal(Float, "inf"), None);
        assert_eq!(normalize_numeric_literal(Float, "abc"), None);
        // Bool: exactly true/false
        assert_eq!(normalize_numeric_literal(Bool, "true"), Some("true".into()));
        assert_eq!(
            normalize_numeric_literal(Bool, "false"),
            Some("false".into())
        );
        assert_eq!(normalize_numeric_literal(Bool, "TRUE"), None);
        assert_eq!(normalize_numeric_literal(Bool, "1"), None);
    }

    #[test]
    fn test_numeric_cmp_probes_the_union_of_forms() {
        // Float kind, integral value: tagged {ryu, itoa} + the same raw
        // spellings (string-stored drift rows coerce under json_get_float)
        let cond = Condition::NumericCmp(
            "credit".into(),
            vec!["38.0".into()],
            false,
            NumericKind::Float,
        );
        let query = cond.to_vix_query(&tok).unwrap();
        assert_eq!(
            query,
            VixQuery::Or(vec![
                probe("credit", numeric_value_token("38")),
                probe("credit", b"38".to_vec()),
                probe("credit", numeric_value_token("38.0")),
                probe("credit", b"38.0".to_vec()),
            ])
        );

        // Int kind: NO float form — json_get_int maps float-stored rows to
        // NULL, so probing "38.0" would over-match
        let cond = Condition::NumericCmp("code".into(), vec!["38".into()], false, NumericKind::Int);
        assert_eq!(
            cond.to_vix_query(&tok).unwrap(),
            VixQuery::Or(vec![
                probe("code", numeric_value_token("38")),
                probe("code", b"38".to_vec()),
            ])
        );

        // fractional float: no int form
        let cond = Condition::NumericCmp(
            "credit".into(),
            vec!["38.5".into()],
            false,
            NumericKind::Float,
        );
        assert_eq!(
            cond.to_vix_query(&tok).unwrap(),
            VixQuery::Or(vec![
                probe("credit", numeric_value_token("38.5")),
                probe("credit", b"38.5".to_vec()),
            ])
        );

        // zero probes both signed float forms
        let cond = Condition::NumericCmp(
            "credit".into(),
            vec!["0.0".into()],
            false,
            NumericKind::Float,
        );
        let VixQuery::Or(probes) = cond.to_vix_query(&tok).unwrap() else {
            panic!("expected an Or of probes");
        };
        for text in ["0", "0.0", "-0.0"] {
            assert!(
                probes.contains(&probe("credit", numeric_value_token(text))),
                "missing tagged zero form {text:?}"
            );
        }

        // bool
        let cond =
            Condition::NumericCmp("ok".into(), vec!["true".into()], false, NumericKind::Bool);
        assert_eq!(
            cond.to_vix_query(&tok).unwrap(),
            VixQuery::Or(vec![
                probe("ok", numeric_value_token("true")),
                probe("ok", b"true".to_vec()),
            ])
        );

        // negated: KeyExists-guarded negation (SQL three-valued logic)
        let cond = Condition::NumericCmp("code".into(), vec!["38".into()], true, NumericKind::Int);
        assert_eq!(
            cond.to_vix_query(&tok).unwrap(),
            VixQuery::And(vec![
                VixQuery::Not(Box::new(VixQuery::Or(vec![
                    probe("code", numeric_value_token("38")),
                    probe("code", b"38".to_vec()),
                ]))),
                VixQuery::KeyExists {
                    path: "code".into()
                },
            ])
        );
    }

    #[test]
    fn test_numeric_cmp_semantics_flags() {
        let positive =
            Condition::NumericCmp("code".into(), vec!["38".into()], false, NumericKind::Int);
        let negated =
            Condition::NumericCmp("code".into(), vec!["38".into()], true, NumericKind::Int);
        // positive probes are exact; the negated bitmap may include rows
        // whose stored value does not coerce (UNKNOWN in SQL) — keep the
        // scan filter for it
        assert!(positive.can_remove_filter());
        assert!(!negated.can_remove_filter());
        // three-valued logic on an all-NULL (absent) field: comparisons are
        // never TRUE and never genuinely FALSE
        let absent: HashSet<String> = ["code".to_string()].into_iter().collect();
        assert!(positive.never_true_when_null(&absent));
        assert!(negated.never_true_when_null(&absent));
        assert!(positive.never_false_when_null(&absent));
        // field bookkeeping matches the other per-field comparisons
        assert!(positive.term_index_fields().contains("code"));
        assert!(positive.get_schema_fields(&[]).contains("code"));
    }

    #[test]
    fn test_numeric_cmp_physical_expr_reconstruction() {
        let schema = arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("code", DataType::Int64, true),
            arrow_schema::Field::new("credit", DataType::Float64, true),
            arrow_schema::Field::new("ok", DataType::Boolean, true),
        ]);
        // single positive value -> plain equality on the schema's own type
        let cond = Condition::NumericCmp("code".into(), vec!["38".into()], false, NumericKind::Int);
        assert_eq!(
            format!("{}", cond.to_physical_expr(&schema, &[]).unwrap()),
            "code@0 = 38"
        );
        let cond = Condition::NumericCmp(
            "credit".into(),
            vec!["38.5".into()],
            false,
            NumericKind::Float,
        );
        assert_eq!(
            format!("{}", cond.to_physical_expr(&schema, &[]).unwrap()),
            "credit@1 = 38.5"
        );
        let cond =
            Condition::NumericCmp("ok".into(), vec!["true".into()], false, NumericKind::Bool);
        assert_eq!(
            format!("{}", cond.to_physical_expr(&schema, &[]).unwrap()),
            "ok@2 = true"
        );
        // negated / multi-value -> IN list (negated keeps the filter, so the
        // reconstruction must round-trip)
        let cond = Condition::NumericCmp(
            "code".into(),
            vec!["38".into(), "40".into()],
            true,
            NumericKind::Int,
        );
        let expr = format!("{}", cond.to_physical_expr(&schema, &[]).unwrap());
        assert!(expr.contains("code@0 NOT IN"), "got {expr}");
        // a field missing from the scan schema is an error, not a panic
        let cond = Condition::NumericCmp("gone".into(), vec!["38".into()], false, NumericKind::Int);
        assert!(cond.to_physical_expr(&schema, &[]).is_err());
    }

    #[test]
    fn test_from_physical_expr_builds_numeric_cmp_by_registry_type() {
        let fields: HashMap<String, DataType> = [
            ("code".to_string(), DataType::Int64),
            ("credit".to_string(), DataType::Float64),
            ("ok".to_string(), DataType::Boolean),
            ("svc".to_string(), DataType::Utf8),
        ]
        .into_iter()
        .collect();
        let eq = |field: &str, index: usize, value: ScalarValue| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new(field, index)),
                Operator::Eq,
                Arc::new(Literal::new(value)),
            ))
        };

        // numeric-typed comparisons become NumericCmp with normalized texts
        assert_eq!(
            Condition::from_physical_expr(&eq("code", 0, ScalarValue::Int64(Some(38))), &fields),
            Condition::NumericCmp("code".into(), vec!["38".into()], false, NumericKind::Int)
        );
        // DataFusion's f.to_string() renders 38.0 as "38"; normalization
        // restores the canonical float text and the probe union covers both
        // JSON forms
        assert_eq!(
            Condition::from_physical_expr(
                &eq("credit", 1, ScalarValue::Float64(Some(38.0))),
                &fields
            ),
            Condition::NumericCmp(
                "credit".into(),
                vec!["38.0".into()],
                false,
                NumericKind::Float
            )
        );
        assert_eq!(
            Condition::from_physical_expr(&eq("ok", 2, ScalarValue::Boolean(Some(true))), &fields),
            Condition::NumericCmp("ok".into(), vec!["true".into()], false, NumericKind::Bool)
        );
        // string fields keep string semantics
        assert_eq!(
            Condition::from_physical_expr(
                &eq("svc", 3, ScalarValue::Utf8(Some("38".into()))),
                &fields
            ),
            Condition::Equal("svc".into(), "38".into())
        );
    }

    #[test]
    fn test_from_physical_expr_normalizes_negated_bool_to_positive_probe() {
        let fields: HashMap<String, DataType> = [
            ("ok".to_string(), DataType::Boolean),
            ("code".to_string(), DataType::Int64),
            ("svc".to_string(), DataType::Utf8),
        ]
        .into_iter()
        .collect();
        let ok_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new("ok", 0));
        let bin = |op: Operator, val: bool| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::clone(&ok_col),
                op,
                Arc::new(Literal::new(ScalarValue::Boolean(Some(val)))),
            ))
        };
        let schema = arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("ok", DataType::Boolean, true),
            arrow_schema::Field::new("code", DataType::Int64, true),
            arrow_schema::Field::new("svc", DataType::Utf8, true),
        ]);
        let in_list = |vals: &[bool], negated: bool| -> Arc<dyn PhysicalExpr> {
            let list: Vec<Arc<dyn PhysicalExpr>> = vals
                .iter()
                .map(|&v| Arc::new(Literal::new(ScalarValue::Boolean(Some(v)))) as _)
                .collect();
            Arc::new(InListExpr::try_new(Arc::clone(&ok_col), list, negated, &schema).unwrap())
        };

        let expected_false =
            Condition::NumericCmp("ok".into(), vec!["false".into()], false, NumericKind::Bool);
        let expected_true =
            Condition::NumericCmp("ok".into(), vec!["true".into()], false, NumericKind::Bool);

        // DataFusion's simplification of `ok = false` (`NotExpr(Column)`)
        let not_ok: Arc<dyn PhysicalExpr> = Arc::new(NotExpr::new(Arc::clone(&ok_col)));
        let cond = Condition::from_physical_expr(&not_ok, &fields);
        assert_eq!(cond, expected_false);
        assert!(cond.can_remove_filter());
        assert_eq!(
            format!("{}", cond.to_physical_expr(&schema, &[]).unwrap()),
            "ok@0 = false"
        );
        let tok = |_: &str| Vec::<String>::new();
        assert_eq!(
            cond.to_vix_query(&tok).unwrap(),
            VixQuery::Or(vec![
                VixQuery::Exact {
                    field: "ok".into(),
                    token: numeric_value_token("false"),
                },
                VixQuery::Exact {
                    field: "ok".into(),
                    token: b"false".to_vec(),
                },
            ])
        );

        // `ok != true`, `ok != false`, `ok NOT IN (true)`, `ok NOT IN (false)`, duplicates
        assert_eq!(
            Condition::from_physical_expr(&bin(Operator::NotEq, true), &fields),
            expected_false
        );
        assert_eq!(
            Condition::from_physical_expr(&bin(Operator::NotEq, false), &fields),
            expected_true
        );
        assert_eq!(
            Condition::from_physical_expr(&in_list(&[true], true), &fields),
            expected_false
        );
        assert_eq!(
            Condition::from_physical_expr(&in_list(&[true, true], true), &fields),
            expected_false
        );
        assert_eq!(
            Condition::from_physical_expr(&in_list(&[false], true), &fields),
            expected_true
        );

        // Explicit `NOT (ok = true)`, `NOT (ok = false)`, `NOT (ok != true)`, `NOT NOT ok`
        let not_expr = |arg: Arc<dyn PhysicalExpr>| -> Arc<dyn PhysicalExpr> {
            Arc::new(NotExpr::new(arg))
        };
        assert_eq!(
            Condition::from_physical_expr(&not_expr(bin(Operator::Eq, true)), &fields),
            expected_false
        );
        assert_eq!(
            Condition::from_physical_expr(&not_expr(bin(Operator::Eq, false)), &fields),
            expected_true
        );
        assert_eq!(
            Condition::from_physical_expr(&not_expr(bin(Operator::NotEq, true)), &fields),
            expected_true
        );
        assert_eq!(
            Condition::from_physical_expr(&not_expr(not_ok), &fields),
            expected_true
        );

        // Multi-value negated bool (`ok NOT IN (true, false)`) stays negated
        let both_neg = Condition::from_physical_expr(&in_list(&[true, false], true), &fields);
        assert_eq!(
            both_neg,
            Condition::NumericCmp(
                "ok".into(),
                vec!["true".into(), "false".into()],
                true,
                NumericKind::Bool
            )
        );
        assert!(!both_neg.can_remove_filter());

        // `NotExpr` over `CastExpr(Column)` does not normalize blindly
        let cast_ok: Arc<dyn PhysicalExpr> =
            Arc::new(CastExpr::new(Arc::clone(&ok_col), DataType::Boolean, None));
        let not_cast: Arc<dyn PhysicalExpr> = Arc::new(NotExpr::new(cast_ok));
        assert!(matches!(
            Condition::from_physical_expr(&not_cast, &fields),
            Condition::Not(_)
        ));

        // Non-boolean `!=` keeps negated NumericCmp / NotEqual semantics
        let code_neq: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("code", 1)),
            Operator::NotEq,
            Arc::new(Literal::new(ScalarValue::Int64(Some(38)))),
        ));
        assert_eq!(
            Condition::from_physical_expr(&code_neq, &fields),
            Condition::NumericCmp("code".into(), vec!["38".into()], true, NumericKind::Int)
        );
    }

    /// Regression for the deep-chain stack-overflow class (#14469): a
    /// 5,000-term `x = v_i OR …` chain must flatten into ONE n-ary `Or`
    /// without recursing per term, and rebuild as a balanced physical tree
    /// whose drop is O(log n) deep. Runs on a 256 KiB stack so the
    /// pre-n-ary binary `Condition` (one frame per term in
    /// from_physical_expr) would overflow here.
    #[test]
    fn deep_or_chain_flattens_and_rebuilds_without_recursion() {
        let leaf = |i: usize| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("field1", 0)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Utf8(Some(format!("v{i}"))))),
            ))
        };
        // left-deep, exactly as DataFusion emits an OR chain
        let expr: Arc<dyn PhysicalExpr> = (1..5_000).fold(leaf(0), |acc, i| {
            Arc::new(BinaryExpr::new(acc, Operator::Or, leaf(i)))
        });

        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let condition = Condition::from_physical_expr(&expr, &HashMap::new());
                // the left-deep INPUT tree drops one Arc frame per level —
                // 5,000 frames would overflow this small stack on its own;
                // leaking it keeps the test about OUR recursion only
                std::mem::forget(expr);
                let Condition::Or(items) = &condition else {
                    panic!("expected a flattened Or, got {condition:?}");
                };
                assert_eq!(items.len(), 5_000);
                assert_eq!(items[0], Condition::Equal("field1".into(), "v0".into()));
                assert_eq!(
                    items[4_999],
                    Condition::Equal("field1".into(), "v4999".into())
                );
                assert_eq!(
                    condition.to_query().matches("v0").count(),
                    1,
                    "every term must appear in the display form"
                );
                assert!(condition.can_remove_filter());
                assert_eq!(condition.term_index_fields().len(), 1);
                assert!(condition.uses_full_text() == false);
                // round-trip back to a physical expr: balanced, so the
                // tree's own depth is O(log n)
                let arrow_schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "field1",
                    DataType::Utf8,
                    true,
                )]);
                let rebuilt = condition
                    .to_physical_expr(&arrow_schema, &[])
                    .expect("all Equal leaves rebuild");
                // the balanced tree of 5,000 leaves is ~⌈log2(5,000)⌉
                // binary levels deep; a left-deep rebuild would be 4,999
                fn binary_depth(expr: &Arc<dyn PhysicalExpr>) -> usize {
                    match expr.downcast_ref::<BinaryExpr>() {
                        Some(bin) => 1 + binary_depth(bin.left()).max(binary_depth(bin.right())),
                        None => 0,
                    }
                }
                let depth = binary_depth(&rebuilt);
                assert!(
                    (12..=15).contains(&depth),
                    "pairwise merge must be O(log n) deep, got {depth}"
                );
                // and the vix translation aggregates the children
                assert!(matches!(
                    condition.to_vix_query(&|_| vec![]),
                    Ok(VixQuery::Or(queries)) if queries.len() == 5_000
                ));
            })
            .expect("spawn small-stack thread")
            .join()
            .expect("deep OR chain must not overflow the stack");
    }

    #[test]
    fn test_match_all_residual_handles_utf8_and_utf8view_mixed_schemas() {
        use datafusion::arrow::array::{BooleanArray, RecordBatch, StringArray, StringViewArray};
        use datafusion::arrow::datatypes::{Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("legacy_utf8", DataType::Utf8, true),
            Field::new("native_view", DataType::Utf8View, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("ok"),
                    Some("upstream ERROR happened"),
                    None,
                ])),
                Arc::new(StringViewArray::from(vec![
                    Some("another error line"),
                    Some("healthy"),
                    Some("healthy"),
                ])),
            ],
        )
        .unwrap();
        let cond = Condition::MatchAll("error".to_string());
        let expr = cond
            .to_physical_expr(&schema, &["legacy_utf8".to_string(), "native_view".to_string()])
            .expect("MatchAll expr builds cleanly for mixed Utf8 + Utf8View schema");
        let col_val = expr
            .evaluate(&batch)
            .expect("ILIKE residual must never fail with Utf8 ILIKE Utf8View");
        let arr = col_val.into_array(batch.num_rows()).unwrap();
        let flags = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(flags.len(), 3);
        assert!(flags.value(0)); // matched in native_view
        assert!(flags.value(1)); // matched in legacy_utf8
        assert!(!flags.value(2)); // neither matched
    }
}

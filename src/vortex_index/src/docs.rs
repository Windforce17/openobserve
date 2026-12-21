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

//! Lightweight scan access to the `docs` blob of a `.vix` core file.
//!
//! [`VixDocs`] is the scan-path counterpart of [`crate::VixReader`]: it
//! parses only the puffin envelope and the `docs` blob footer — the term
//! dictionary (FSTs) is never touched — so opening a file for a table scan
//! stays cheap. The embedded `docs` blob is a complete Vortex file; scans
//! support column projection, row-index selection (the output of an
//! inverted-index match) and a `_timestamp` range filter pushed down to the
//! Vortex layer (zone-map pruned).
//!
//! [`VixDocs::open_ranged`] opens the same structure over a
//! [`VixRangeSource`] instead of complete bytes: one tail fetch parses the
//! puffin footer, one more the docs-blob Vortex footer (cached for the
//! scans), and scans then fetch only the chunks their projection/selection
//! touches — a point read of a few rows never downloads the object.

use std::sync::Arc;

use arrow::{array::Array, datatypes::SchemaRef, record_batch::RecordBatch};
use bytes::Bytes;
use vortex::{
    buffer::Buffer,
    expr::{and, get_item, gt_eq, lit, lt, root},
    scan::selection::Selection,
};

/// A numeric literal for pushed-down column bounds ([`ColumnBound`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum NumScalar {
    I64(i64),
    F64(f64),
}

/// One bound value of a pushed-down range conjunct. Numeric values push
/// into the vortex row filter AND prune chunks through the O2 stats blob;
/// string values conservatively prune chunks/files. Only an explicitly selected
/// native string-equality strategy also applies eligible stored-string equality
/// as a row filter; the engine's FilterExec still re-applies the predicate.
#[derive(Debug, Clone, PartialEq)]
pub enum BoundValue {
    I64(i64),
    U64(u64),
    F64(f64),
    Str(String),
}

impl BoundValue {
    /// The vortex literal for the ROW-FILTER push, gated on the stored
    /// column type family (a family mismatch pushes nothing — the bound
    /// still prunes through the stats blob, and the engine re-filters).
    fn to_row_filter_lit(
        &self,
        stored: &arrow::datatypes::DataType,
    ) -> Option<vortex::expr::Expression> {
        use arrow::datatypes::DataType;
        match (self, stored) {
            (
                BoundValue::I64(v),
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            ) => Some(lit(*v)),
            (
                BoundValue::U64(v),
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            ) => Some(lit(*v)),
            (BoundValue::F64(v), DataType::Float32 | DataType::Float64) => Some(lit(*v)),
            _ => None,
        }
    }
}

/// One range conjunct pushed into a docs scan: optional min/max, each with
/// an inclusive flag. Composes `>`, `>=`, `<`, `<=`, `=` (min==max
/// inclusive) and BETWEEN. The extraction site guarantees the represented
/// predicate is NULL-REJECTING (a NULL cell can never satisfy it), which is
/// what lets zero-presence chunks prune.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnBound {
    pub column: String,
    pub min: Option<(BoundValue, bool)>,
    pub max: Option<(BoundValue, bool)>,
}

use crate::{
    container::{
        BlobHandle, PROP_COLUMNS, PROP_ROW_COUNT, PROP_ROW_GROUP_SIZE, PROP_ROW_ORDER,
        PROP_ZONE_MAP, RowOrder, RowSelection, VixContainer, blob_arrow_schema_owned,
        parse_container, require_supported_data_format,
        scan_blob_encoded_chunks, scan_blob_streaming,
    },
    docs_eq_ahead::{EQ_AHEAD_MAX_BYTES, EqReadAhead},
    error::{Result, VixError},
    reader::{RETAINED_BYTES_OVERHEAD, ReaderMemory, schema_memory_size, stats_memory_size},
    source::{VixRangeSource, compact_bytes, current_reader_memory, enter_reader_memory},
    stats::SpliceableStats,
    writer::TIMESTAMP_COL_NAME,
};

/// A bounded, allocation-free preflight for a fragmented zone selection.
struct PrunedSelectionPlan {
    exclude: bool,
    bytes: usize,
}

impl PrunedSelectionPlan {
    const MAX_BYTES: u64 = 64 * 1024 * 1024;

    fn new(ranges: &[std::ops::Range<u64>], range_capacity: usize) -> Option<Self> {
        if ranges.len() < 2 {
            return None;
        }
        let metadata = u64::try_from(range_capacity).ok()?.checked_mul(2048)?;
        if metadata > Self::MAX_BYTES {
            return None;
        }
        let envelope = ranges.first()?.start..ranges.last()?.end;
        let span = envelope.end.checked_sub(envelope.start)?;
        let mut included = (0u64, 0u64);
        let mut excluded = (0u64, 0u64);
        let mut previous = envelope.start;
        for range in ranges {
            if range.start < previous || range.start >= range.end {
                return None;
            }
            if previous < range.start {
                excluded.0 = excluded.0.checked_add(range.start.checked_sub(previous)?)?;
                excluded.1 = excluded
                    .1
                    .checked_add(Self::containers(previous, range.start)?)?;
            }
            included.0 = included
                .0
                .checked_add(range.end.checked_sub(range.start)?)?;
            included.1 = included
                .1
                .checked_add(Self::containers(range.start, range.end)?)?;
            previous = range.end;
        }
        if included.0.checked_add(excluded.0)? != span {
            return None;
        }
        // Conservative selection heap/workspace bound, not serialized size:
        // - 32 KiB per touched 64Ki-row container visit covers the retained roaring store and a
        //   native intersection, array/run growth and conversion, container-vector slack and high32
        //   BTree nodes.
        // - 1 KiB per envelope container covers the native temporary range treemap (one run per
        //   container, including tree/vector overhead).
        // - twice the envelope bitmap bytes covers mask buffers and growth.
        // - 16 bytes per included row covers index-vector capacity for either representation:
        //   IncludeRoaring can build indices directly, while ExcludeRoaring's mixed bit masks can
        //   lazily cache the same indices in downstream filtering kernels.
        // - 2 KiB per input range capacity covers the existing range Vec, mixed-mask
        //   objects/alignment and range/interval metadata. Natural splits are disjoint: each
        //   retained mixed mask crosses a membership boundary, so there are at most twice as many
        //   as input ranges.
        // All-true/all-false masks retain no buffer. Temporary range treemaps
        // and intersections are constructed serially by native task planning.
        // Counting visits, not just distinct containers, also caps insert_range
        // work when many intervals touch the same container.
        let common = Self::containers(envelope.start, envelope.end)?
            .checked_mul(1024)?
            .checked_add(span.checked_add(7)?.checked_div(8)?.checked_mul(2)?)?
            .checked_add(metadata)?
            .checked_add(included.0.checked_mul(16)?)?
            .checked_add(4096)?;
        let cost = |(_, visits): (u64, u64)| {
            common
                .checked_add(visits.checked_mul(32 * 1024)?)
                .filter(|bytes| *bytes <= Self::MAX_BYTES)
        };
        let include_cost = cost(included);
        let exclude_cost = cost(excluded);
        let (exclude, bytes) = match (include_cost, exclude_cost) {
            (Some(a), Some(b)) if a < b => (false, a),
            (_, Some(b)) => (true, b),
            (Some(a), None) => (false, a),
            (None, None) => return None,
        };
        Some(Self {
            exclude,
            bytes: usize::try_from(bytes).ok()?,
        })
    }

    fn supports_type(dtype: &arrow::datatypes::DataType) -> bool {
        use arrow::datatypes::DataType;

        match dtype {
            DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Timestamp(..)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(..)
            | DataType::Time64(..)
            | DataType::Duration(..)
            | DataType::Interval(..)
            | DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView => true,
            DataType::Struct(fields) => fields
                .iter()
                .all(|field| Self::supports_type(field.data_type())),
            // Lists can expand a parent-row selection into an element-domain
            // mask. Its size is not bounded by the row-count reservation.
            _ => false,
        }
    }

    fn containers(start: u64, end: u64) -> Option<u64> {
        (end.checked_sub(1)? >> 16)
            .checked_sub(start >> 16)?
            .checked_add(1)
    }

    fn selection(&self, ranges: &[std::ops::Range<u64>]) -> Result<Selection> {
        let mut selected = roaring::RoaringTreemap::new();
        let mut previous = ranges[0].start;
        for range in ranges {
            crate::check_read_cancelled()?;
            if self.exclude {
                if previous < range.start {
                    selected.insert_range(previous..range.start);
                }
            } else {
                selected.insert_range(range.clone());
            }
            previous = range.end;
        }
        Ok(if self.exclude {
            Selection::ExcludeRoaring(selected)
        } else {
            Selection::IncludeRoaring(selected)
        })
    }
}

/// One already-encoded docs chunk streamed by
/// [`VixDocs::scan_docs_encoded_chunks`] (#51c): a vortex struct array in
/// the docs blob's stored (compressed) form — opaque to callers, consumed by
/// `VixWriter::push_docs_encoded_chunk`, which copies it into a merged file
/// without decoding or recompressing its columns.
pub struct EncodedDocsChunk {
    pub(crate) array: vortex::array::ArrayRef,
    rows: usize,
}

impl EncodedDocsChunk {
    /// Number of docs rows in the chunk.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Test constructor: wrap a hand-built encoded struct chunk (encoding
    /// fixtures the samplers refuse to produce on synthetic data).
    #[cfg(test)]
    pub(crate) fn for_tests(array: vortex::array::ArrayRef, rows: usize) -> Self {
        Self { array, rows }
    }
}

impl std::fmt::Debug for EncodedDocsChunk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncodedDocsChunk")
            .field("rows", &self.rows)
            .finish()
    }
}

/// Where one OUTPUT docs column of a widened chunk comes from.
enum WidenSource {
    /// The input column at this position, stored encoded form kept verbatim.
    Move(usize),
    /// The input column at this position, decoded and cast to the output's
    /// arrow type (a registry type widening: the input stored the field
    /// under a narrower type than the current stream schema). Only this
    /// column decodes; the re-encode happens in the writer's decoded-chunk
    /// path.
    Cast {
        index: usize,
        from: arrow::datatypes::DataType,
        to: arrow::datatypes::DataType,
    },
    /// Absent from the input: an all-null constant of the output dtype.
    Null,
}

/// M17 (gen-1 encode-once): how one passthrough input's encoded docs chunks
/// widen to the merge OUTPUT's docs schema.
///
/// v2 all-present-columns files carry per-file schema UNIONS, so a
/// multi-input merge's output schema is almost always a strict superset of
/// each input's — the historical passthrough required exact schema identity
/// and every gen-1 rebuild re-encoded every byte over it. A widen plan maps
/// each OUTPUT column to the input column holding it, or to a synthesized
/// all-null column (a [`vortex constant`] — it encodes to ~nothing).
/// [`Self::widen`] then rebuilds each scanned struct chunk in output shape:
/// moved field arrays stay in their stored encoded form (the whole point),
/// null columns are constants, and the writer's encoded-run dtype check
/// still guards the result.
///
/// A shared column whose STORED dtype differs from the output's is a
/// registry type widening (a field ingested as a number before the stream
/// schema widened it to a string, an integer that became a float). Such a
/// column takes a [`WidenSource::Cast`]: that one column decodes and casts
/// per chunk while every other column still copies — the same arrow cast
/// the decode path applies, so the two arms store identical values. Only a
/// dtype pair the cast allowlist ([`widening_cast_supported`]) rejects
/// refuses at construction; the caller then falls open to the decode path
/// for that input, counted in the merge summary.
pub struct DocsWidenPlan {
    /// Output field position -> source of that column.
    mapping: Vec<WidenSource>,
    /// Output struct shape for chunk reassembly.
    names: vortex::dtype::FieldNames,
    dtypes: Vec<vortex::dtype::DType>,
    /// Output field names, parallel to `mapping` (diagnostics).
    output_names: Vec<String>,
    /// Expected input struct field count (chunk sanity check).
    input_fields: usize,
    /// Input == output at the stored-dtype level: [`Self::widen`] is a
    /// zero-cost passthrough.
    identity: bool,
    /// Execution session for the cast columns' canonicalization; `None`
    /// when the plan casts nothing.
    cast_session: Option<vortex::session::VortexSession>,
}

impl std::fmt::Debug for DocsWidenPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DocsWidenPlan")
            .field("identity", &self.identity)
            .field("input_fields", &self.input_fields)
            .field("output_fields", &self.mapping.len())
            .field("null_synthesized", &self.null_columns())
            .field("cast", &self.cast_columns().collect::<Vec<_>>())
            .finish()
    }
}

/// Whether a stored column of arrow type `from` may be cast to the output
/// type `to` inside the docs passthrough. The allowlist mirrors the stream
/// schema's own widening rules — every conflict widens to a string, and
/// integers widen to floats — and nothing else: a cast that could lose or
/// reinterpret values (string → number, float → integer, anything → bool)
/// is refused, so the input takes the decode path exactly as before.
pub fn widening_cast_supported(
    from: &arrow::datatypes::DataType,
    to: &arrow::datatypes::DataType,
) -> bool {
    use arrow::datatypes::DataType;
    let integer = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        )
    };
    let float = |data_type: &DataType| matches!(data_type, DataType::Float32 | DataType::Float64);
    let string = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    };
    if from == to {
        return false;
    }
    let allowed = (string(to) && (integer(from) || float(from) || *from == DataType::Boolean))
        || (*to == DataType::Float64 && (integer(from) || *from == DataType::Float32))
        || (*to == DataType::Int64
            && matches!(
                from,
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
            ));
    allowed && arrow::compute::can_cast_types(from, to)
}

/// One column `input` and `output` both store under DIFFERENT stored
/// (vortex) dtypes — a field a merge writes at a widened type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocsTypeFlip {
    pub name: String,
    /// The input's stored arrow type.
    pub stored: arrow::datatypes::DataType,
    /// The output's arrow type.
    pub target: arrow::datatypes::DataType,
}

impl DocsTypeFlip {
    /// Whether the input's value terms cannot serve lookups against the
    /// widened column. Numeric widenings keep their canonical tagged terms
    /// query-compatible (`38` stays `38`; a float-typed probe covers both
    /// the `38` and `38.0` spellings), but a number or boolean widened to
    /// TEXT is probed as a raw string term the input dictionary never held.
    pub fn breaks_value_terms(&self) -> bool {
        let string = |data_type: &arrow::datatypes::DataType| {
            matches!(
                data_type,
                arrow::datatypes::DataType::Utf8
                    | arrow::datatypes::DataType::LargeUtf8
                    | arrow::datatypes::DataType::Utf8View
            )
        };
        string(&self.target) && !string(&self.stored)
    }
}

/// The columns `input` and `output` both store under DIFFERENT stored
/// (vortex) dtypes, in output field order.
pub fn docs_type_flips(
    input: &arrow::datatypes::Schema,
    output: &arrow::datatypes::Schema,
) -> Vec<DocsTypeFlip> {
    use vortex::arrow::ArrowSession;
    output
        .fields()
        .iter()
        .filter_map(|field| {
            let theirs = input.field_with_name(field.name()).ok()?;
            (!matches!((ArrowSession::default().from_arrow_field(theirs), ArrowSession::default().from_arrow_field(field.as_ref())), (Ok(a), Ok(b)) if a == b)).then(|| DocsTypeFlip {
                name: field.name().clone(),
                stored: theirs.data_type().clone(),
                target: field.data_type().clone(),
            })
        })
        .collect()
}

/// Build the widen plan from one input's docs schema to the output writer's
/// docs schema (see [`DocsWidenPlan`]). `Err` carries the human reason the
/// input must take the decode path instead:
///
/// - a shared column whose stored (vortex) dtype differs and is not a supported widening cast
///   ([`widening_cast_supported`]);
/// - an input column ABSENT from the output — impossible when the output schema is the union of the
///   inputs' (refused defensively);
/// - an output column missing from the input that is NOT nullable — nothing can null-fill it
///   (`_timestamp`/`_source` are always present in practice).
pub fn docs_widen_plan(
    input: &arrow::datatypes::Schema,
    output: &arrow::datatypes::Schema,
) -> std::result::Result<DocsWidenPlan, String> {
    use vortex::{VortexSessionDefault, arrow::ArrowSession, dtype::DType};
    let out_dtype = ArrowSession::default()
        .from_arrow_schema(output)
        .map_err(|e| format!("output docs schema: {e}"))?;
    let Some(struct_fields) = out_dtype.as_struct_fields_opt() else {
        return Err("output docs schema is not a struct dtype".to_string());
    };
    let names = struct_fields.names().clone();
    let dtypes: Vec<DType> = struct_fields.fields().collect();
    let output_names: Vec<String> = output
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let identity = ArrowSession::default()
        .from_arrow_schema(input)
        .map_err(|e| format!("input docs schema: {e}"))?
        == out_dtype;
    if identity {
        return Ok(DocsWidenPlan {
            mapping: (0..output.fields().len()).map(WidenSource::Move).collect(),
            names,
            dtypes,
            output_names,
            input_fields: input.fields().len(),
            identity: true,
            cast_session: None,
        });
    }
    // by-name mapping: input schemas keep writer order (_timestamp, sorted
    // cs fields, _source, _original) but the reassembly is positional in
    // OUTPUT order, so only name+dtype identity matters per column
    let mut mapping: Vec<WidenSource> = Vec::with_capacity(output.fields().len());
    let mut used = 0usize;
    let mut casts = 0usize;
    // first column of each name, as `Schema::index_of` resolves it; a miss
    // there formats every field name into its error, once per absent column
    let mut input_positions: std::collections::HashMap<&str, usize> =
        std::collections::HashMap::with_capacity(input.fields().len());
    for (index, field) in input.fields().iter().enumerate() {
        input_positions
            .entry(field.name().as_str())
            .or_insert(index);
    }
    for (position, field) in output.fields().iter().enumerate() {
        match input_positions.get(field.name().as_str()).copied() {
            Some(index) => {
                let stored = input.field(index);
                let theirs = ArrowSession::default()
                    .from_arrow_field(stored)
                    .map_err(|e| format!("stored docs field {:?}: {e}", stored.name()))?;
                used += 1;
                if theirs == dtypes[position] {
                    mapping.push(WidenSource::Move(index));
                } else if widening_cast_supported(stored.data_type(), field.data_type()) {
                    casts += 1;
                    mapping.push(WidenSource::Cast {
                        index,
                        from: stored.data_type().clone(),
                        to: field.data_type().clone(),
                    });
                } else {
                    return Err(format!(
                        "docs column {:?} stores dtype {} but the output stores {} — no \
                         supported widening cast, so the column is a re-encode, not a chunk \
                         copy",
                        field.name(),
                        theirs,
                        dtypes[position]
                    ));
                }
            }
            None => {
                if !dtypes[position].is_nullable() {
                    return Err(format!(
                        "output docs column {:?} is non-nullable but absent from the input — \
                         nothing can null-fill it",
                        field.name()
                    ));
                }
                mapping.push(WidenSource::Null);
            }
        }
    }
    if used != input.fields().len() {
        // an input column the output does not store would silently drop
        let extra: Vec<&str> = input
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .filter(|name| output.index_of(name).is_err())
            .collect();
        return Err(format!(
            "input docs column(s) {extra:?} are absent from the output schema — copying would \
             drop their values"
        ));
    }
    Ok(DocsWidenPlan {
        mapping,
        names,
        dtypes,
        output_names,
        input_fields: input.fields().len(),
        identity: false,
        cast_session: (casts > 0).then(vortex::session::VortexSession::default),
    })
}

impl DocsWidenPlan {
    /// Whether [`Self::widen`] is a zero-cost passthrough.
    pub fn is_identity(&self) -> bool {
        self.identity
    }

    /// Output columns synthesized as all-null constants (for the merge
    /// summary accounting).
    pub fn null_columns(&self) -> usize {
        self.mapping
            .iter()
            .filter(|source| matches!(source, WidenSource::Null))
            .count()
    }

    /// Output columns decoded and cast to a widened type per chunk (the
    /// input stored them under a narrower type than the output).
    pub fn cast_columns(&self) -> impl Iterator<Item = &str> + '_ {
        self.mapping
            .iter()
            .zip(&self.output_names)
            .filter_map(|(source, name)| {
                matches!(source, WidenSource::Cast { .. }).then_some(name.as_str())
            })
    }

    /// Rebuild one scanned encoded chunk in the OUTPUT struct shape: moved
    /// columns keep their stored encoded arrays verbatim, missing columns
    /// become all-null constants of the output dtype (encode to ~nothing),
    /// and cast columns decode + cast to the output type (the writer's
    /// decoded-chunk path re-encodes exactly those). No other column data is
    /// ever decoded here.
    pub fn widen(&self, chunk: EncodedDocsChunk) -> anyhow::Result<EncodedDocsChunk> {
        use vortex::{
            array::{
                IntoArray,
                arrays::{ConstantArray, Struct, StructArray, struct_::StructArraySlotsExt},
                validity::Validity,
            },
            scalar::Scalar,
        };
        if self.identity {
            return Ok(chunk);
        }
        let rows = chunk.rows;
        let sa = chunk.array.as_typed::<Struct>().ok_or_else(|| {
            VixError::Malformed("encoded docs chunk is not a struct array".to_string())
        })?;
        let input_fields = sa.fields();
        if input_fields.len() != self.input_fields {
            return Err(VixError::Malformed(format!(
                "encoded docs chunk carries {} fields but the widen plan mapped {}",
                input_fields.len(),
                self.input_fields
            ))
            .into());
        }
        let fields: Vec<vortex::array::ArrayRef> = self
            .mapping
            .iter()
            .zip(&self.dtypes)
            .zip(&self.output_names)
            .map(|((source, dtype), name)| {
                let field = match source {
                    WidenSource::Move(index) => input_fields[*index].clone(),
                    WidenSource::Cast { index, from, to } => {
                        self.cast_column(name, input_fields[*index].clone(), from, to, dtype)?
                    }
                    WidenSource::Null => {
                        return Ok(
                            ConstantArray::new(Scalar::null(dtype.clone()), rows).into_array()
                        );
                    }
                };
                if field.dtype() != dtype {
                    return Err(VixError::Malformed(format!(
                        "widen plan mapped column {name:?} of dtype {} into an output slot of \
                         dtype {dtype}",
                        field.dtype()
                    )));
                }
                Ok(field)
            })
            .collect::<Result<_>>()?;
        let array = StructArray::try_new(self.names.clone(), fields, rows, Validity::NonNullable)
            .map_err(|e| VixError::Malformed(format!("widen docs chunk: {e}")))?
            .into_array();
        Ok(EncodedDocsChunk { array, rows })
    }

    /// Decode one stored column window to arrow, cast it to the output
    /// arrow type and hand it back as a canonical (decoded-family) vortex
    /// array — the compress branch of the passthrough write strategy stores
    /// it exactly like a decoded push would.
    fn cast_column(
        &self,
        name: &str,
        field: vortex::array::ArrayRef,
        from: &arrow::datatypes::DataType,
        to: &arrow::datatypes::DataType,
        dtype: &vortex::dtype::DType,
    ) -> Result<vortex::array::ArrayRef> {
        use vortex::{array::VortexSessionExecute, arrow::ArrowSessionExt};
        let session = self.cast_session.as_ref().ok_or_else(|| {
            VixError::Malformed(format!(
                "widen plan casts column {name:?} without an execution session"
            ))
        })?;
        let mut ctx = session.create_execution_ctx();
        let target = arrow::datatypes::Field::new("", from.clone(), field.dtype().is_nullable());
        let decoded = session
            .arrow()
            .execute_arrow(field, Some(&target), &mut ctx)
            .map_err(|e| {
                VixError::Malformed(format!("decode docs column {name:?} for widening: {e}"))
            })?;
        let cast = arrow::compute::cast(decoded.as_ref(), to).map_err(|e| {
            VixError::Malformed(format!(
                "cast docs column {name:?} from {from} to {to} for widening: {e}"
            ))
        })?;
        session
            .arrow()
            .from_arrow_array(cast, dtype.is_nullable())
            .map_err(|e| {
                VixError::Malformed(format!(
                    "re-import cast docs column {name:?} as {dtype}: {e}"
                ))
            })
    }
}

/// Bounded exact top-N candidates. The heap root is always the weakest
/// retained row, so memory is O(limit) even for an unordered broad match.
enum CandidateHeap {
    Oldest {
        limit: usize,
        rows: std::collections::BinaryHeap<(i64, u32)>,
    },
    Newest {
        limit: usize,
        rows: std::collections::BinaryHeap<std::cmp::Reverse<(i64, u32)>>,
    },
}

impl CandidateHeap {
    fn new(limit: usize, ascend: bool) -> Self {
        if ascend {
            Self::Oldest {
                limit,
                rows: std::collections::BinaryHeap::with_capacity(limit),
            }
        } else {
            Self::Newest {
                limit,
                rows: std::collections::BinaryHeap::with_capacity(limit),
            }
        }
    }

    fn push(&mut self, candidate: (i64, u32)) {
        match self {
            Self::Oldest { limit, rows } => {
                if rows.len() < *limit {
                    rows.push(candidate);
                } else if rows.peek().is_some_and(|weakest| candidate < *weakest) {
                    rows.pop();
                    rows.push(candidate);
                }
            }
            Self::Newest { limit, rows } => {
                if rows.len() < *limit {
                    rows.push(std::cmp::Reverse(candidate));
                } else if rows.peek().is_some_and(|weakest| candidate > weakest.0) {
                    rows.pop();
                    rows.push(std::cmp::Reverse(candidate));
                }
            }
        }
    }

    fn into_best_first(self) -> Vec<(i64, u32)> {
        match self {
            Self::Oldest { rows, .. } => {
                let mut rows = rows.into_vec();
                rows.sort_unstable();
                rows
            }
            Self::Newest { rows, .. } => {
                let mut rows: Vec<_> = rows.into_iter().map(|row| row.0).collect();
                rows.sort_unstable_by(|a, b| b.cmp(a));
                rows
            }
        }
    }
}

/// Scan handle over the `docs` blob of one `.vix` core file — held fully
/// in memory or fetched by ranges on demand. Opening parses the puffin
/// footer and the blob's arrow schema only.
pub struct VixDocs {
    row_count: u64,
    row_group_size: usize,
    docs_blob: BlobHandle,
    /// Lazily populated for v4 files so opening 1,500+ wide 25k-column `logs/default` files
    /// does not materialize or pin 2.5 MB Arrow `Schema` objects in `V4_DOCS_CACHE`.
    schema: std::sync::OnceLock<SchemaRef>,
    /// Physical row order (`row_order` property, #51c-c). Missing ==
    /// [`RowOrder::TsDesc`] (every historical file is sorted).
    row_order: RowOrder,
    /// Exact file-level `_timestamp` bounds from the zone table, parsed at
    /// open ONLY for non-sorted (concat) files — the stats source replacing
    /// the first/last-row read, whose DESC assumption such files break.
    /// Always `None` on sorted files (their bounds come from the boundary
    /// rows as before) and on a concat file whose zone table is absent or
    /// untrustworthy (the caller then reports unknown bounds, fail-open).
    zone_ts_bounds: Option<(i64, i64)>,
    /// Per-column present-row counts from the `columns` property (`None`
    /// count = unknown, an M1 plain-name entry). Empty when the property is
    /// absent/unreadable (defensive; every v3 writer stamps it).
    /// Lazily materialized on v4 only if a caller explicitly requests the full slice;
    /// hot scan/pruning paths use O(log N) [`Self::column_non_null_count`].
    column_presence: std::sync::OnceLock<Vec<(String, Option<u64>)>>,
    /// The H2 per-column chunk-stats blob (absent on pre-stats and empty
    /// files — readers fail open).
    stats_blob: Option<BlobHandle>,
    /// §4 REGION table of a concat file (`row_regions` property, validated):
    /// per-region row counts in stored order, each region internally
    /// `_timestamp` DESC. `None` on ts_desc files (whole file = one region)
    /// and on concat files without a proven decomposition.
    row_regions: Option<Vec<u64>>,
    /// Full `_timestamp` zone table (`zone_map` property) with derived row
    /// offsets, validated to cover `row_count` — the chunk-pruning and
    /// region-merge granularity. `None` when absent/untrustworthy
    /// (fail-open: no chunk pruning, no region ts bounds).
    zone_chunks: Option<Vec<crate::reader::ZoneChunk>>,
    /// Lazily decoded per-column chunk stats (`stats` blob) for scan-side
    /// pruning. `None` inside = no blob or undecodable (fail-open).
    decoded_stats: std::sync::OnceLock<Option<crate::stats::FileColumnStats>>,
    /// §4: the file asserts the all-present-columns invariant
    /// (`columns_complete` property) — the license for absent-column file
    /// pruning. `false` when absent (fail-open).
    columns_complete: bool,
    /// One ownership domain for retained bytes and concurrent metadata opens.
    memory: Arc<ReaderMemory>,
    /// Present when this `.vix` file uses Format Version 4 (`cols_v4`/`source_v4`/`meta_v4`).
    v4: Option<Arc<crate::v4::VixDocsV4>>,
}

impl std::fmt::Debug for VixDocs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VixDocs")
            .field("row_count", &self.row_count)
            .field("row_group_size", &self.row_group_size)
            .field("docs_blob", &self.docs_blob)
            .field("schema", &self.schema)
            .field("row_order", &self.row_order)
            .field("zone_ts_bounds", &self.zone_ts_bounds)
            .field("column_presence", &self.column_presence)
            .field("stats_blob", &self.stats_blob)
            .field("row_regions", &self.row_regions)
            .field("zone_chunks", &self.zone_chunks)
            .field("decoded_stats", &self.decoded_stats)
            .field("columns_complete", &self.columns_complete)
            .finish()
    }
}

impl VixDocs {
    /// Open the `docs` blob of a core file from its complete bytes.
    pub fn open(data: Bytes) -> anyhow::Result<Self> {
        if is_v4_bytes(&data) {
            let v4 = Arc::new(crate::v4::VixDocsV4::open(data)?);
            return Ok(Self::from_v4(v4));
        }
        Ok(Self::open_inner(data)?)
    }

    /// Open the `docs` blob of a core file over a ranged source: the
    /// puffin footer comes from a tail fetch and the docs blob is opened as
    /// a Vortex file over its byte window — scans fetch only the chunks
    /// they touch. Blocks on fetches — call from a blocking thread, never
    /// on an async executor.
    pub fn open_ranged(source: Arc<dyn VixRangeSource>) -> anyhow::Result<Self> {
        Self::open_ranged_with_tail(source, crate::container::tail_fetch_size())
    }

    /// Open a data-only docs reader with the built-in compact tail probe.
    ///
    /// The process-wide eager-tail override is tuned for index sidecars,
    /// whose dictionary and bloom live next to their puffin footer. A data
    /// object has no such tail-resident index payload, so fetching more than
    /// the default footer probe only adds cold-read amplification.
    pub fn open_ranged_data_only(source: Arc<dyn VixRangeSource>) -> anyhow::Result<Self> {
        Self::open_ranged_with_tail(source, crate::container::DEFAULT_TAIL_FETCH_BYTES)
    }

    pub fn open_ranged_with_tail(
        source: Arc<dyn VixRangeSource>,
        tail_bytes: u64,
    ) -> anyhow::Result<Self> {
        let memory = Arc::new(ReaderMemory::new());
        let _scope = enter_reader_memory(Arc::clone(&memory));
        let _pending =
            memory.reserve(std::mem::size_of::<Self>().saturating_add(source.retained_bytes()))?;
        match crate::container::parse_docs_ranged_with_tail(&source, tail_bytes)? {
            crate::container::ParsedRangedDocs::V4 {
                puffin,
                total_len,
                tail_start,
                tail_bytes,
            } => {
                let v4 = Arc::new(crate::v4::VixDocsV4::from_ranged_tail(
                    puffin,
                    total_len,
                    source,
                    tail_start,
                    tail_bytes,
                )?);
                Ok(Self::from_v4(v4))
            }
            crate::container::ParsedRangedDocs::V3(container) => {
                Ok(Self::from_container(container, false)?)
            }
        }
    }

    /// Wrap an already-opened [`crate::v4::VixDocsV4`] handle with zero extra IO.
    pub fn from_v4(v4: Arc<crate::v4::VixDocsV4>) -> Self {
        let meta = v4.meta();
        let mut row_offset = 0u64;
        let zone_chunks: Vec<crate::reader::ZoneChunk> = meta
            .zones
            .iter()
            .map(|z| {
                let c = crate::reader::ZoneChunk {
                    row_offset,
                    row_count: u64::from(z.row_count),
                    ts_min: z.ts_min,
                    ts_max: z.ts_max,
                };
                row_offset += u64::from(z.row_count);
                c
            })
            .collect();
        let zone_ts_bounds = if v4.row_order().is_ts_desc() || zone_chunks.is_empty() {
            None
        } else {
            let lo = zone_chunks.iter().map(|c| c.ts_min).min().unwrap();
            let hi = zone_chunks.iter().map(|c| c.ts_max).max().unwrap();
            Some((lo, hi))
        };
        Self {
            row_count: v4.row_count(),
            row_group_size: meta.page_rows as usize,
            docs_blob: BlobHandle::Mem(Bytes::new()),
            schema: std::sync::OnceLock::new(),
            row_order: v4.row_order(),
            zone_ts_bounds,
            column_presence: std::sync::OnceLock::new(),
            stats_blob: None,
            row_regions: v4.row_regions().map(|r| r.to_vec()),
            zone_chunks: (!zone_chunks.is_empty()).then_some(zone_chunks),
            decoded_stats: std::sync::OnceLock::new(),
            columns_complete: meta.columns_complete,
            memory: Arc::new(ReaderMemory::new()),
            v4: Some(v4),
        }
    }

    /// Access the underlying Format Version 4 reader when this file is v4.
    pub fn as_v4(&self) -> Option<&Arc<crate::v4::VixDocsV4>> {
        self.v4.as_ref()
    }

    fn open_inner(data: Bytes) -> Result<Self> {
        let memory = Arc::new(ReaderMemory::new());
        let _scope = enter_reader_memory(Arc::clone(&memory));
        // A shared slice may need a compact copy. Retain the complete input
        // owner before the Puffin parser or native schema allocates anything.
        let pending = memory.reserve(
            data.len()
                .saturating_mul(2)
                .saturating_add(RETAINED_BYTES_OVERHEAD),
        )?;
        let data = compact_bytes(data);
        memory.add(data.len().saturating_add(RETAINED_BYTES_OVERHEAD));
        drop(pending);
        let container = parse_container(&data)?;
        Self::from_container(container, true)
    }

    fn from_container(mut container: VixContainer, whole_object: bool) -> Result<Self> {
        let memory = current_reader_memory();
        // Property-derived tables and native schema coexist with the cold
        // envelope. Transfer their ownership before releasing its admission.
        let _envelope = container.pending_memory.take();
        let properties = &container.properties;
        require_supported_data_format(properties)?;
        let row_count: u64 = properties
            .get(PROP_ROW_COUNT)
            .ok_or_else(|| {
                VixError::Malformed(format!("missing file property {PROP_ROW_COUNT:?}"))
            })?
            .parse()
            .map_err(|_| {
                VixError::Malformed(format!("property {PROP_ROW_COUNT:?} is not an integer"))
            })?;
        let row_group_size = match properties.get(PROP_ROW_GROUP_SIZE) {
            None => 0,
            Some(raw) => raw.parse().map_err(|_| {
                VixError::Malformed(format!(
                    "property {PROP_ROW_GROUP_SIZE:?} is not an integer: {raw:?}"
                ))
            })?,
        };
        let row_order = RowOrder::from_property(properties.get(PROP_ROW_ORDER).map(String::as_str));
        // Full zone table for every file (M4): the per-chunk row ranges are
        // the granularity of scan-side chunk pruning (per-column stats and
        // the pushed `_timestamp` range) and of the concat region merge.
        // The parse is footer-local and tiny (3 ints per chunk).
        let zone_chunks = crate::reader::parse_zone_map(
            properties.get(PROP_ZONE_MAP).map(String::as_str),
            row_count,
        );
        // Zone-derived ts bounds only for NON-sorted files: sorted files
        // keep their boundary-row read as the stats source.
        let zone_ts_bounds = if row_order.is_ts_desc() {
            None
        } else {
            zone_chunks.as_deref().and_then(|chunks| {
                let min = chunks.iter().map(|c| c.ts_min).min()?;
                let max = chunks.iter().map(|c| c.ts_max).max()?;
                Some((min, max))
            })
        };
        let row_regions = if row_order.is_ts_desc() {
            None
        } else {
            crate::container::parse_row_regions(
                properties
                    .get(crate::container::PROP_ROW_REGIONS)
                    .map(String::as_str),
                row_count,
            )
        };
        let column_presence = properties
            .get(PROP_COLUMNS)
            .map(|raw| crate::stats::parse_columns_prop(raw))
            .transpose()?
            .unwrap_or_default();
        let columns_complete = properties
            .get(crate::container::PROP_COLUMNS_COMPLETE)
            .is_some_and(|v| v == "true");
        let docs_blob = container
            .docs
            .ok_or_else(|| VixError::Malformed("missing docs blob".to_string()))?;
        let stats_blob = container.stats;
        let mut retained = std::mem::size_of::<Self>()
            + column_presence.capacity() * std::mem::size_of::<(String, Option<u64>)>()
            + column_presence
                .iter()
                .map(|(name, _)| name.capacity())
                .sum::<usize>()
            + row_regions
                .as_ref()
                .map_or(0, |rows| rows.capacity() * std::mem::size_of::<u64>())
            + zone_chunks.as_ref().map_or(0, |chunks| {
                chunks.capacity() * std::mem::size_of::<crate::reader::ZoneChunk>()
            });
        let mut source_identity = None;
        for blob in [Some(&docs_blob), stats_blob.as_ref()]
            .into_iter()
            .flatten()
        {
            match blob {
                BlobHandle::Mem(bytes) if !whole_object => {
                    retained += bytes.len() + RETAINED_BYTES_OVERHEAD;
                }
                BlobHandle::Mem(_) => {}
                BlobHandle::Ranged(blob) => {
                    let identity = Arc::as_ptr(&blob.source) as *const () as usize;
                    if source_identity != Some(identity) {
                        retained += blob.source.retained_bytes();
                        source_identity = Some(identity);
                    }
                    blob.track_memory(Arc::clone(&memory));
                }
            }
        }
        memory.add(retained);
        // Keep the native layout workspace alive until its Arrow schema has
        // been published, and charge subsequent opens to the same tracker.
        let (schema, _opening) = blob_arrow_schema_owned(&docs_blob)?;
        let schema = Arc::new(schema);
        memory.add(schema_memory_size(&schema));
        let _admitted = memory.reserve(0)?;
        Ok(Self {
            row_count,
            row_group_size,
            docs_blob,
            schema: std::sync::OnceLock::from(schema),
            row_order,
            zone_ts_bounds,
            column_presence: std::sync::OnceLock::from(column_presence),
            stats_blob,
            row_regions,
            zone_chunks,
            decoded_stats: std::sync::OnceLock::new(),
            columns_complete,
            memory,
            v4: None,
        })
    }

    fn enter_read(&self) -> Result<crate::source::ReaderMemoryScope> {
        let scope = enter_reader_memory(Arc::clone(&self.memory));
        // Includes retained ownership even when the operation returns without IO.
        self.memory.reserve(0)?;
        Ok(scope)
    }

    /// Per-column present-row counts (`columns` property; `None` count =
    /// unknown, an M1 plain-name entry).
    pub fn column_presence(&self) -> &[(String, Option<u64>)] {
        self.column_presence
            .get_or_init(|| match self.v4.as_ref() {
                Some(v4) => v4
                    .meta()
                    .columns
                    .iter()
                    .map(|c| (c.name.to_string(), Some(c.non_null_count)))
                    .collect(),
                None => Vec::new(),
            })
            .as_slice()
    }

    /// Whether this file carries per-column presence metadata (zero allocations on v4).
    pub fn has_column_presence(&self) -> bool {
        if let Some(v4) = &self.v4 {
            !v4.meta().columns.is_empty()
        } else {
            self.column_presence.get().is_some_and(|v| !v.is_empty())
        }
    }

    /// O(log N) presence lookup for a single column without materializing `column_presence`
    /// or `schema` on v4 files. Returns `Some(Some(n))` for known present count `n`,
    /// `Some(None)` for M1 plain-name entry (count unknown), or `None` if absent.
    pub fn column_non_null_count(&self, name: &str) -> Option<Option<u64>> {
        if let Some(v4) = &self.v4 {
            v4.meta()
                .find_column(name)
                .map(|(_, entry)| Some(entry.non_null_count))
        } else {
            self.column_presence
                .get()?
                .iter()
                .find(|(col, _)| col == name)
                .map(|(_, count)| *count)
        }
    }

    /// O(log N) single-column Arrow `Field` lookup without constructing the full Arrow `Schema`
    /// on v4 files.
    pub fn field_by_name(&self, name: &str) -> Option<arrow::datatypes::Field> {
        if let Some(v4) = &self.v4 {
            v4.field_by_name(name)
        } else {
            self.schema().field_with_name(name).ok().cloned()
        }
    }

    /// §4: whether the file asserts the all-present-columns invariant —
    /// every field present in any row's `_source` is a docs column, so a
    /// field ABSENT from [`Self::column_presence`] is provably all-NULL.
    /// `false` (absent property) forbids absent-column pruning (fail-open).
    pub fn columns_complete(&self) -> bool {
        self.columns_complete
    }

    /// The file's spliceable stats (H2, DESIGN §4): the per-column chunk
    /// table from the `stats` blob plus the file-level presence counts.
    /// `Ok(None)` when the file carries NO stats blob (pre-stats file, or
    /// empty file) — such an input cannot feed a stats-preserving
    /// passthrough and must decode.
    pub fn spliceable_stats(&self) -> anyhow::Result<Option<SpliceableStats>> {
        let _scope = self.enter_read()?;
        let Some(blob) = &self.stats_blob else {
            return Ok(None);
        };
        let presence = self.column_presence();
        let presence_bytes = presence.len() * std::mem::size_of::<(String, Option<u64>)>()
            + presence.iter().map(|(name, _)| name.capacity()).sum::<usize>();
        let _pending = self.memory.reserve(
            crate::container::stats_memory_bound(usize::try_from(blob.len()).unwrap_or(usize::MAX))
                .saturating_add(presence_bytes),
        )?;
        let bytes = blob.bytes()?;
        let chunks = crate::stats::decode_stats_blob(&bytes)?;
        Ok(Some(SpliceableStats {
            presence: presence.to_vec(),
            chunks,
        }))
    }

    /// Number of documents stored in the file (`row_count` property).
    /// Byte length of the `docs` blob alone (no fetch) — the verbatim-copy
    /// storage-parity comparisons want the data-bearing blob, not the
    /// container (per-file footer/stats overheads dominate small files).
    pub fn docs_blob_len(&self) -> u64 {
        self.docs_blob.len()
    }

    #[cfg(test)]
    pub(crate) fn docs_blob_handle(&self) -> &crate::container::BlobHandle {
        &self.docs_blob
    }

    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    /// Physical row order of the stored rows (`row_order` property, #51c-c):
    /// [`RowOrder::TsDesc`] for every historical file (missing property) and
    /// every sorted writer output; [`RowOrder::Concat`] for
    /// concatenation-order merge outputs (and unknown future values — the
    /// fail-safe reading). Callers deriving anything from stored order
    /// (newest == first row, per-file sort declarations) must check this
    /// first.
    pub fn row_order(&self) -> RowOrder {
        self.row_order
    }

    /// The validated per-chunk `_timestamp` zone table (`zone_map`
    /// property) with derived row offsets — the chunk-pruning granularity.
    /// `None` = untrustworthy/absent (fail-open: no pruning).
    pub fn zone_chunks(&self) -> Option<&[crate::reader::ZoneChunk]> {
        self.zone_chunks.as_deref()
    }

    /// §4: the file's internally-`_timestamp`-DESC row ranges, in stored
    /// order (the piecewise-order decomposition). One full-file range for a
    /// ts_desc file; the validated `row_regions` table for a concat file;
    /// `None` for a concat file without a proven decomposition (callers
    /// must not assume ANY order — full sort only).
    pub fn ts_desc_row_ranges(&self) -> Option<Vec<std::ops::Range<u64>>> {
        if self.row_order.is_ts_desc() {
            return Some(if self.row_count == 0 {
                Vec::new()
            } else {
                vec![0..self.row_count]
            });
        }
        self.row_regions
            .as_deref()
            .map(crate::container::region_row_ranges)
    }

    /// Exact per-file top-N candidates for `column = needle`, ordered by
    /// `_timestamp`. Only the predicate column, timestamp, and absolute row
    /// index are evaluated; `_source` is never projected.
    ///
    /// For proven timestamp-descending regions the scan is adaptive:
    /// descending queries stop after `limit` matches, while ascending
    /// queries read backward in growing row windows and stop once the
    /// oldest `limit` matches are known. A concat file with proven regions
    /// keeps `limit` candidates per region and reduces them through a
    /// bounded heap. Unknown physical order scans the two narrow columns
    /// once and retains only `limit` rows. Thus broad predicates are cheap
    /// without changing their SQL semantics, and memory stays O(limit).
    ///
    /// Over a ranged blob the windows of all regions advance together and
    /// the column leaves of one step are fetched in one batch ahead of its
    /// scans ([`EqReadAhead`]); no leaf is read twice while the evaluation
    /// stays within the read-ahead bound.
    ///
    /// `Ok(None)` means the native column is absent or not string-family;
    /// callers must keep the ordinary filtered scan for that file.
    pub fn eq_string_top_n(
        &self,
        column: &str,
        needle: &str,
        ts_range: Option<(i64, i64)>,
        limit: usize,
        ascend: bool,
    ) -> anyhow::Result<Option<Vec<(i64, u32)>>> {
        self.eq_string_top_n_ahead(column, needle, ts_range, limit, ascend, EQ_AHEAD_MAX_BYTES)
    }

    /// [`Self::eq_string_top_n`] holding at most `max_ahead` bytes ahead of
    /// its scans (`0` = no read-ahead: every scan reads through the bridge).
    pub(crate) fn eq_string_top_n_ahead(
        &self,
        column: &str,
        needle: &str,
        ts_range: Option<(i64, i64)>,
        limit: usize,
        ascend: bool,
        max_ahead: usize,
    ) -> anyhow::Result<Option<Vec<(i64, u32)>>> {
        if let Some(v4) = &self.v4 {
            return Ok(v4.eq_string_top_n(column, needle, ts_range, limit, ascend)?);
        }
        let _scope = self.enter_read()?;
        use arrow::datatypes::DataType;

        let Some(field) = self.field_by_name(column) else {
            return Ok(None);
        };
        if !matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            return Ok(None);
        }
        if limit == 0 || self.row_count == 0 {
            return Ok(Some(Vec::new()));
        }

        let mut winners = CandidateHeap::new(limit, ascend);
        match self.ts_desc_row_ranges() {
            Some(regions) => {
                // A descending lookup of ONE region is a single scan whose
                // reads already overlap and whose timestamp leaves are read
                // only where rows match; it stays as it is. Every other
                // shape is a sequence of scans, each waiting for the last.
                let serial = ascend || regions.iter().filter(|r| r.start < r.end).count() > 1;
                let mut ahead = if serial {
                    EqReadAhead::new(
                        &self.docs_blob,
                        &self.memory,
                        column,
                        needle,
                        ts_range,
                        max_ahead,
                    )?
                } else {
                    None
                };
                if let Some(ahead) = ahead.as_mut() {
                    self.eq_top_n_rounds(
                        ahead,
                        column,
                        needle,
                        ts_range,
                        limit,
                        ascend,
                        regions,
                        &mut winners,
                    )?;
                    return Ok(Some(winners.into_best_first()));
                }
                for region in regions {
                    if region.start >= region.end {
                        continue;
                    }
                    let mut local = Vec::with_capacity(limit);
                    if ascend {
                        // Stored rows are newest-first. Start at the tail of
                        // each region; grow the window only when selectivity
                        // is too low to fill the bounded candidate set.
                        const INITIAL_ROWS: u64 = 4 * 1024;
                        const MAX_ROWS: u64 = 256 * 1024;
                        let mut end = region.end;
                        let mut rows = INITIAL_ROWS;
                        while end > region.start && local.len() < limit {
                            let start = end.saturating_sub(rows).max(region.start);
                            let remaining = limit - local.len();
                            let mut tail = std::collections::VecDeque::with_capacity(remaining);
                            crate::container::scan_eq_string_candidates_range(
                                &self.docs_blob,
                                column,
                                needle,
                                start..end,
                                ts_range,
                                &mut |ts, row_id| {
                                    if tail.len() == remaining {
                                        tail.pop_front();
                                    }
                                    tail.push_back((ts, row_id));
                                    true
                                },
                            )?;
                            // Scan order is newest-first; reverse the last
                            // matches so this region remains oldest-first.
                            local.extend(tail.into_iter().rev());
                            end = start;
                            rows = rows.saturating_mul(2).min(MAX_ROWS);
                        }
                    } else {
                        crate::container::scan_eq_string_candidates_range(
                            &self.docs_blob,
                            column,
                            needle,
                            region,
                            ts_range,
                            &mut |ts, row_id| {
                                local.push((ts, row_id));
                                local.len() < limit
                            },
                        )?;
                    }
                    for candidate in local {
                        winners.push(candidate);
                    }
                }
            }
            None => {
                // No order proof: evaluate every match, but never retain an
                // unbounded row-id vector.
                crate::container::scan_eq_string_candidates_range(
                    &self.docs_blob,
                    column,
                    needle,
                    0..self.row_count,
                    ts_range,
                    &mut |ts, row_id| {
                        winners.push((ts, row_id));
                        true
                    },
                )?;
            }
        }
        Ok(Some(winners.into_best_first()))
    }

    /// Top-N over proven timestamp-descending regions with read-ahead: all
    /// unfinished regions take one window step per round, the leaves of the
    /// round are fetched together, then each window is scanned.
    ///
    /// Every region offers the heap the same candidates as the sequential
    /// walk: its newest `limit` matches (descending: scanned from its
    /// start) or its oldest `limit` (ascending: scanned in windows from its
    /// end, each window keeping its last still-missing matches).
    ///
    /// A window starts at 4,096 rows, widened as far as it needs no further
    /// leaf of either column (the leaves it ends in are fetched whole
    /// either way): a value dense at the scanned end stops after one round.
    /// The next window is twice the rows the match density seen so far
    /// predicts for the missing candidates, at least as many rows as were
    /// scanned already.
    ///
    /// Ascending, a window is at most eight times the rows scanned already,
    /// and exactly that when the last window matched nothing: the walk it
    /// replaces doubled, and the oldest matches may lie anywhere. A sparse
    /// value reaches the whole region in about three rounds.
    ///
    /// Descending, the scan this replaces read a region whole, so a region
    /// whose last window matched nothing, and every region in its third
    /// round, takes all its remaining rows: at most three rounds.
    #[allow(clippy::too_many_arguments)]
    fn eq_top_n_rounds(
        &self,
        ahead: &mut EqReadAhead<'_>,
        column: &str,
        needle: &str,
        ts_range: Option<(i64, i64)>,
        limit: usize,
        ascend: bool,
        regions: Vec<std::ops::Range<u64>>,
        winners: &mut CandidateHeap,
    ) -> Result<()> {
        const INITIAL_ROWS: u64 = 4 * 1024;
        const MAX_GROWTH: u64 = 8;
        struct Walk {
            /// The rows of the region not scanned yet.
            rest: std::ops::Range<u64>,
            scanned: u64,
            found: usize,
            /// Windows scanned, and whether the last of them matched.
            steps: u32,
            last_matched: bool,
        }
        let mut walks: Vec<Walk> = regions
            .into_iter()
            .filter(|region| region.start < region.end)
            .map(|rest| Walk {
                rest,
                scanned: 0,
                found: 0,
                steps: 0,
                last_matched: false,
            })
            .collect();
        loop {
            let mut wanted = Vec::new();
            let mut owners = Vec::new();
            for (index, walk) in walks.iter().enumerate() {
                if walk.found >= limit || walk.rest.start >= walk.rest.end {
                    continue;
                }
                let rows = if walk.steps == 0 {
                    INITIAL_ROWS
                } else {
                    let most = if ascend {
                        walk.scanned.saturating_mul(MAX_GROWTH)
                    } else {
                        u64::MAX
                    };
                    if !walk.last_matched || (!ascend && walk.steps >= 2) {
                        most
                    } else {
                        let missing = (limit - walk.found) as u128;
                        let predicted = missing
                            .saturating_mul(u128::from(walk.scanned))
                            .saturating_mul(2)
                            / walk.found as u128;
                        u64::try_from(predicted)
                            .unwrap_or(u64::MAX)
                            .clamp(walk.scanned, most)
                    }
                };
                let window = if ascend {
                    walk.rest.end.saturating_sub(rows).max(walk.rest.start)..walk.rest.end
                } else {
                    walk.rest.start..walk.rest.start.saturating_add(rows).min(walk.rest.end)
                };
                wanted.push(ahead.align(window, &walk.rest, ascend));
                owners.push(index);
            }
            if wanted.is_empty() {
                return Ok(());
            }
            let granted = ahead.admit(&wanted, ascend)?;
            for (window, &index) in granted.into_iter().zip(&owners) {
                let walk = &mut walks[index];
                // Without read-ahead a descending region is one scan that
                // stops at the limit, as it always was.
                let window = if ahead.is_off() && !ascend {
                    walk.rest.clone()
                } else {
                    window
                };
                if window.start >= window.end {
                    continue;
                }
                let missing = limit - walk.found;
                let rows = window.end - window.start;
                if ascend {
                    let room = missing.min(usize::try_from(rows).unwrap_or(usize::MAX));
                    let mut tail = std::collections::VecDeque::with_capacity(room);
                    ahead.scan(|| {
                        crate::container::scan_eq_string_candidates_range(
                            &self.docs_blob,
                            column,
                            needle,
                            window.clone(),
                            ts_range,
                            &mut |ts, row_id| {
                                if tail.len() == missing {
                                    tail.pop_front();
                                }
                                tail.push_back((ts, row_id));
                                true
                            },
                        )
                    })?;
                    walk.last_matched = !tail.is_empty();
                    walk.found += tail.len();
                    for candidate in tail {
                        winners.push(candidate);
                    }
                    walk.rest.end = window.start;
                } else {
                    let mut found = walk.found;
                    ahead.scan(|| {
                        crate::container::scan_eq_string_candidates_range(
                            &self.docs_blob,
                            column,
                            needle,
                            window.clone(),
                            ts_range,
                            &mut |ts, row_id| {
                                winners.push((ts, row_id));
                                found += 1;
                                found < limit
                            },
                        )
                    })?;
                    walk.last_matched = found > walk.found;
                    walk.found = found;
                    walk.rest.start = window.end;
                }
                walk.steps += 1;
                walk.scanned += rows;
            }
        }
    }

    /// Exact fixed-width `_timestamp` histogram for `column = needle`.
    /// Only the predicate column and timestamp are decoded; results stream
    /// into `num_buckets` counters, so memory is independent of match count.
    ///
    /// `Ok(None)` means the native column is absent or not string-family;
    /// callers must keep the ordinary filtered scan for that file.
    pub fn eq_string_histogram(
        &self,
        column: &str,
        needle: &str,
        ts_range: Option<(i64, i64)>,
        min_value: i64,
        bucket_width: u64,
        num_buckets: usize,
        ts_offset: i64,
    ) -> anyhow::Result<Option<Vec<u64>>> {
        if let Some(v4) = &self.v4 {
            return Ok(v4.eq_string_histogram(
                column,
                needle,
                ts_range,
                min_value,
                bucket_width,
                num_buckets,
                ts_offset,
            )?);
        }
        let _scope = self.enter_read()?;
        use arrow::datatypes::DataType;

        let Some(field) = self.field_by_name(column) else {
            return Ok(None);
        };
        if !matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            return Ok(None);
        }
        let mut counts = vec![0u64; num_buckets];
        if num_buckets == 0 || self.row_count == 0 {
            return Ok(Some(counts));
        }
        let width = i64::try_from(bucket_width.max(1))
            .map_err(|_| anyhow::anyhow!("histogram bucket width overflows i64: {bucket_width}"))?;
        let origin = min_value
            .checked_sub(ts_offset)
            .ok_or_else(|| anyhow::anyhow!("histogram bucket origin overflows i64"))?;
        crate::container::scan_eq_string_candidates_range(
            &self.docs_blob,
            column,
            needle,
            0..self.row_count,
            ts_range,
            &mut |timestamp, _row_id| {
                if let Some(offset) = timestamp.checked_sub(origin)
                    && offset >= 0
                {
                    let bucket = (offset / width) as usize;
                    if bucket < counts.len() {
                        counts[bucket] += 1;
                    }
                }
                true
            },
        )?;
        Ok(Some(counts))
    }

    /// Exact count for `column = needle`, optionally clamped to a half-open
    /// `_timestamp` range (the file-straddles-the-window case).
    ///
    /// This is the whole-file/single-histogram-bucket primitive: only the
    /// predicate column is needed (plus `_timestamp` when clamped) and the
    /// result stays constant-memory. `Ok(None)` means the native column is
    /// absent or not string-family.
    pub fn eq_string_count(
        &self,
        column: &str,
        needle: &str,
        ts_range: Option<(i64, i64)>,
    ) -> anyhow::Result<Option<u64>> {
        if let Some(v4) = &self.v4 {
            let Some((_, col_entry)) = v4.meta().find_column(column) else {
                return Ok(None);
            };
            if col_entry.dtype != crate::v4::meta::ColDType::Utf8 {
                return Ok(None);
            }
            if self.row_count == 0 {
                return Ok(Some(0));
            }
            let bound = ColumnBound {
                column: column.to_string(),
                min: Some((BoundValue::Str(needle.to_string()), true)),
                max: Some((BoundValue::Str(needle.to_string()), true)),
            };
            if v4.can_prune_file(ts_range, &[bound.clone()], &[]) {
                return Ok(Some(0));
            }
            let mut total = 0u64;
            let proj = if ts_range.is_some() {
                vec![column, TIMESTAMP_COL_NAME]
            } else {
                vec![column]
            };
            v4.scan_page_range(
                0..v4.page_count(),
                &proj,
                None,
                ts_range,
                &[bound],
                &[],
                &crate::v4::VixV4ScanOptions::configured(),
                &mut |batch| {
                    let col = batch.column(0);
                    let ts_arr = ts_range.map(|_| {
                        batch
                            .column(1)
                            .as_any()
                            .downcast_ref::<arrow::array::Int64Array>()
                            .unwrap()
                    });
                    if let Some(sa) = col.as_any().downcast_ref::<arrow::array::StringViewArray>() {
                        for i in 0..sa.len() {
                            if sa.is_valid(i) && sa.value(i) == needle {
                                if let (Some((lo, hi)), Some(ts)) = (ts_range, ts_arr) {
                                    let v = ts.value(i);
                                    if v < lo || v >= hi {
                                        continue;
                                    }
                                }
                                total += 1;
                            }
                        }
                    } else if let Some(sa) =
                        col.as_any().downcast_ref::<arrow::array::StringArray>()
                    {
                        for i in 0..sa.len() {
                            if sa.is_valid(i) && sa.value(i) == needle {
                                if let (Some((lo, hi)), Some(ts)) = (ts_range, ts_arr) {
                                    let v = ts.value(i);
                                    if v < lo || v >= hi {
                                        continue;
                                    }
                                }
                                total += 1;
                            }
                        }
                    } else {
                        return Err(VixError::Malformed("v4 eq_string_count non-utf8".into()));
                    }
                    Ok(())
                },
            )?;
            return Ok(Some(total));
        }
        let _scope = self.enter_read()?;
        use arrow::datatypes::DataType;

        let Some(field) = self.field_by_name(column) else {
            return Ok(None);
        };
        if !matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            return Ok(None);
        }
        if self.row_count == 0 {
            return Ok(Some(0));
        }
        Ok(Some(crate::container::count_eq_string_matches(
            &self.docs_blob,
            column,
            needle,
            0..self.row_count,
            ts_range,
        )?))
    }

    /// The decoded per-column chunk-stats table (`stats` blob), fetched and
    /// parsed once per open handle. `None` = no blob / undecodable
    /// (fail-open: no per-column chunk pruning).
    fn chunk_stats(&self) -> Result<Option<&crate::stats::FileColumnStats>> {
        let _scope = self.enter_read()?;
        if let Some(stats) = self.decoded_stats.get() {
            return Ok(stats.as_ref());
        }
        let Some(blob) = self.stats_blob.as_ref() else {
            return Ok(None);
        };
        let _pending = self.memory.reserve(crate::container::stats_memory_bound(
            usize::try_from(blob.len()).unwrap_or(usize::MAX),
        ))?;
        // IO, admission and cancellation are operation-local: never publish
        // absence after a failed attempt and poison later healthy scans.
        let bytes = blob.bytes()?;
        let stats = match crate::stats::decode_stats_blob(&bytes) {
            Ok(stats) => Some(stats),
            Err(e) => {
                log::debug!("vix: stats blob undecodable, no chunk pruning: {e}");
                None
            }
        };
        crate::check_read_cancelled()?;
        let size = stats.as_ref().map_or(0, stats_memory_size);
        if self.decoded_stats.set(stats).is_ok() {
            self.memory.add(size);
            self.memory.notify();
        }
        Ok(self.decoded_stats.get().and_then(Option::as_ref))
    }

    /// #51c-c: exact file-level `_timestamp` bounds `(min, max)` derived
    /// from the zone table at open — populated ONLY for non-sorted (concat)
    /// files, whose first/last rows are NOT their newest/oldest; `None` on
    /// sorted files (read the boundary rows instead, as always) and on a
    /// concat file without a trustworthy zone table (report unknown bounds,
    /// fail-open). Zero data reads either way.
    pub fn zone_ts_bounds(&self) -> Option<(i64, i64)> {
        self.zone_ts_bounds
    }

    /// Row-group size recorded at build time (`0` = unknown) — a logical
    /// grouping constant (e.g. for compact row-id encodings), *not* the
    /// docs-blob chunking: chunks are sized by the writer's
    /// `docs_chunk_bytes` budget.
    pub fn row_group_size(&self) -> usize {
        self.row_group_size
    }

    /// The arrow schema of the `docs` blob: `_timestamp`, the column-store
    /// fields with their stored types, `_source` and (when present)
    /// `_original` / `_o2_id`.
    pub fn schema(&self) -> &SchemaRef {
        self.schema.get_or_init(|| {
            self.v4
                .as_ref()
                .map(|v4| Arc::clone(v4.schema()))
                .expect("v3 VixDocs always initializes schema eagerly")
        })
    }

    /// m25 worktree instrumentation: per-column `(name, leaf_count,
    /// total_leaf_segment_bytes)` from the docs blob's vortex footer — the
    /// storage-side width diagnostic.
    pub fn leaf_report(&self) -> anyhow::Result<Vec<(String, u64, u64)>> {
        let _scope = self.enter_read()?;
        use vortex::{
            VortexSessionDefault,
            io::{
                runtime::{BlockingRuntime, single::SingleThreadRuntime},
                session::RuntimeSessionExt,
            },
            layout::LayoutRef,
            session::VortexSession,
        };
        let runtime = SingleThreadRuntime::default();
        let session = VortexSession::default().with_handle(runtime.handle());
        let vxf = crate::container::open_blob(&runtime, &session, &self.docs_blob)
            .map_err(|e| anyhow::Error::new(e).context("open docs blob"))?;
        let footer = vxf.footer();
        let segmap = footer.segment_map().clone();
        let root = footer.layout().clone();
        let names: Vec<std::sync::Arc<str>> = root.child_names().collect();
        let children = root
            .children()
            .map_err(|e| anyhow::anyhow!("root children: {e}"))?;
        let mut report = Vec::with_capacity(names.len());
        for (name, child) in names.iter().zip(children) {
            let mut leaves = 0u64;
            let mut bytes = 0u64;
            let mut stack: Vec<LayoutRef> = vec![child];
            while let Some(node) = stack.pop() {
                for segment in node.segment_ids() {
                    leaves += 1;
                    bytes += segmap[*segment as usize].length as u64;
                }
                if let Ok(kids) = node.children() {
                    stack.extend(kids);
                }
            }
            report.push((name.to_string(), leaves, bytes));
        }
        Ok(report)
    }

    /// m25 worktree instrumentation: the first `take_n` stored chunks' ARRAY
    /// encoding trees + nbytes of one docs column (what the flat leaves
    /// actually hold).
    pub fn column_chunk_encodings(
        &self,
        column: &str,
        take_n: usize,
    ) -> anyhow::Result<Vec<String>> {
        let _scope = self.enter_read()?;
        let mut out = Vec::new();
        let mut seen = 0usize;
        let column = column.to_string();
        let result = self.scan_docs_encoded_chunks(&mut |chunk| {
            use vortex::array::arrays::{
                Struct,
                struct_::{StructArrayExt, StructArraySlotsExt},
            };
            let sa = chunk
                .array
                .as_typed::<Struct>()
                .ok_or_else(|| anyhow::anyhow!("not a struct chunk"))?
                .clone();
            let index = sa
                .names()
                .iter()
                .position(|n| n.as_ref() == column)
                .ok_or_else(|| anyhow::anyhow!("column {column:?} missing"))?;
            let field = &sa.fields()[index];
            let ids: Vec<String> = field
                .depth_first_traversal()
                .map(|node| format!("{}({}B)", node.encoding_id(), node.nbytes()))
                .collect();
            let invalid = {
                use vortex::{VortexSessionDefault, array::VortexSessionExecute};
                let session = vortex::session::VortexSession::default();
                let mut ctx = session.create_execution_ctx();
                field.invalid_count(&mut ctx).unwrap_or(usize::MAX)
            };
            out.push(format!(
                "chunk {seen}: rows={} nulls={invalid} nbytes={} tree=[{}]",
                field.len(),
                field.nbytes(),
                ids.join(" ")
            ));
            seen += 1;
            if seen >= take_n {
                return Err(anyhow::anyhow!("m25: done"));
            }
            Ok(())
        });
        if let Err(e) = result
            && !format!("{e:#}").contains("m25: done")
        {
            return Err(e);
        }
        Ok(out)
    }

    /// m25 worktree instrumentation: `(offset, length)` of one column's flat
    /// leaf segments within the DOCS BLOB (add the blob's container offset
    /// for file-absolute positions — Mem handles are blob-relative anyway).
    pub fn column_leaf_extents(&self, column: &str) -> anyhow::Result<Vec<(u64, u64)>> {
        let _scope = self.enter_read()?;
        use vortex::{
            VortexSessionDefault,
            io::{
                runtime::{BlockingRuntime, single::SingleThreadRuntime},
                session::RuntimeSessionExt,
            },
            layout::LayoutRef,
            session::VortexSession,
        };
        let runtime = SingleThreadRuntime::default();
        let session = VortexSession::default().with_handle(runtime.handle());
        let vxf = crate::container::open_blob(&runtime, &session, &self.docs_blob)
            .map_err(|e| anyhow::Error::new(e).context("open docs blob"))?;
        let footer = vxf.footer();
        let segmap = footer.segment_map().clone();
        let root = footer.layout().clone();
        let names: Vec<std::sync::Arc<str>> = root.child_names().collect();
        let children = root
            .children()
            .map_err(|e| anyhow::anyhow!("root children: {e}"))?;
        for (name, child) in names.iter().zip(children) {
            if name.as_ref() != column {
                continue;
            }
            let mut extents = Vec::new();
            let mut stack: Vec<LayoutRef> = vec![child];
            while let Some(node) = stack.pop() {
                for segment in node.segment_ids() {
                    let spec = &segmap[*segment as usize];
                    extents.push((spec.offset, spec.length as u64));
                }
                if let Ok(kids) = node.children() {
                    stack.extend(kids);
                }
            }
            extents.sort_unstable();
            return Ok(extents);
        }
        Err(anyhow::anyhow!("column {column:?} not found"))
    }

    /// m25 worktree instrumentation: the vortex layout tree of one docs
    /// column (encodings + segment sizes), for the storage-bloat diagnosis.
    pub fn column_layout_tree(&self, column: &str) -> anyhow::Result<String> {
        let _scope = self.enter_read()?;
        use vortex::{
            VortexSessionDefault,
            io::{
                runtime::{BlockingRuntime, single::SingleThreadRuntime},
                session::RuntimeSessionExt,
            },
            session::VortexSession,
        };
        let runtime = SingleThreadRuntime::default();
        let session = VortexSession::default().with_handle(runtime.handle());
        let vxf = crate::container::open_blob(&runtime, &session, &self.docs_blob)
            .map_err(|e| anyhow::Error::new(e).context("open docs blob"))?;
        let root = vxf.footer().layout().clone();
        let names: Vec<std::sync::Arc<str>> = root.child_names().collect();
        let children = root
            .children()
            .map_err(|e| anyhow::anyhow!("root children: {e}"))?;
        for (name, child) in names.iter().zip(children) {
            if name.as_ref() == column {
                return Ok(format!("{}", child.display_tree()));
            }
        }
        Err(anyhow::anyhow!("column {column:?} not found"))
    }

    /// Stream the selected rows of the `docs` blob.
    ///
    /// - `projection`: physical column names to read (must exist in [`Self::schema`]); `None` reads
    ///   every column.
    /// - `rows`: row indices to point-read (sorted + deduped internally); `None` scans all rows.
    /// - `ts_range`: `[min, max)` filter on `_timestamp`, pushed down into the Vortex scan
    ///   (zone-map pruned) — the same bounds the query engine applies, so applying it here is a
    ///   pure early-out.
    /// - `on_batch` receives each decoded chunk in row order; returning an error aborts the scan.
    pub fn scan_docs(
        &self,
        projection: Option<&[String]>,
        rows: Option<Vec<u64>>,
        ts_range: Option<(i64, i64)>,
        on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        self.scan_docs_opts(projection, rows, ts_range, &[], None, 0, on_batch)
    }

    /// Bounded-memory streaming full scan for compaction merges: on v4 inputs,
    /// streams one page per wave inline (`decode_threads = 1`, `io_wave_pages = 1`,
    /// `max_wave_pages = 1`) and decodes string columns directly as `DataType::Utf8`
    /// (avoiding both 32-page wide-schema wave buffering and `Utf8View -> Utf8` casts).
    /// Falls back to [`Self::scan_docs`] on v3 inputs.
    pub fn scan_docs_for_merge(
        &self,
        projection: Option<&[String]>,
        on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        if let Some(v4) = &self.v4 {
            let all_names: Vec<String> = if projection.is_none() {
                self.schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect()
            } else {
                Vec::new()
            };
            let proj_refs: Vec<&str> = match projection {
                Some(cols) => cols.iter().map(String::as_str).collect(),
                None => all_names.iter().map(String::as_str).collect(),
            };
            if let Some(cols) = projection {
                for name in cols {
                    if self.field_by_name(name).is_none() {
                        return Err(VixError::ColumnNotFound(name.clone()).into());
                    }
                }
            }
            let opts = crate::v4::VixV4ScanOptions {
                decode_threads: 1,
                io_wave_pages: 1,
                max_wave_pages: 1,
                utf8_as_view: false,
                ..crate::v4::VixV4ScanOptions::configured()
            };
            v4.scan_page_range(
                0..v4.page_count(),
                &proj_refs,
                None,
                None,
                &[],
                &[],
                &opts,
                &mut |batch| on_batch(batch).map_err(VixError::Callback),
            )?;
            return Ok(());
        }
        self.scan_docs(projection, None, None, on_batch)
    }

    /// [`Self::scan_docs`] with the full pushdown surface:
    /// - `bounds`: numeric column ranges pushed into the vortex scan as filter conjuncts — vortex
    ///   prunes chunks by its per-chunk stats BEFORE decode (and, on ranged sources, before FETCH).
    ///   Bounds on columns absent from the docs schema are ignored (conservative: the query layer
    ///   re-applies its predicates).
    /// - `limit`: stop the scan after this many produced rows (LIMIT shapes; rows are stored
    ///   `_timestamp` DESC, so a DESC top-N stops at the first `limit` matching rows).
    /// - `decode_threads`: >1 decodes one file's chunks in parallel.
    /// Compatibility surface for callers that still hold expanded row ids.
    /// Core VIX scans use [`Self::scan_docs_selection_opts`] to retain their
    /// compressed roaring representation.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_docs_opts(
        &self,
        projection: Option<&[String]>,
        rows: Option<Vec<u64>>,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
        limit: Option<u64>,
        decode_threads: usize,
        on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let _scope = self.enter_read()?;
        let selection = rows
            .map(|mut rows| {
                rows.sort_unstable();
                rows.dedup();
                vortex::scan::strict_sorted_buffer::StrictSortedBuffer::try_new(Buffer::from(rows))
                    .map(Selection::IncludeByIndex)
                    .map_err(|e| VixError::Malformed(format!("sorted docs row indices: {e}")))
            })
            .transpose()?;
        self.scan_docs_selection_opts(
            projection,
            selection,
            ts_range,
            bounds,
            limit,
            decode_threads,
            on_batch,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn scan_docs_selection_opts(
        &self,
        projection: Option<&[String]>,
        rows: Option<Selection>,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
        limit: Option<u64>,
        decode_threads: usize,
        on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        if let Some(v4) = &self.v4 {
            let all_names: Vec<String> = if projection.is_none() {
                self.schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect()
            } else {
                Vec::new()
            };
            let proj_refs: Vec<&str> = match projection {
                Some(cols) => cols.iter().map(String::as_str).collect(),
                None => all_names.iter().map(String::as_str).collect(),
            };
            let sel_vec: Option<Vec<u64>> = match rows {
                None => None,
                Some(Selection::All) => None,
                Some(Selection::IncludeByIndex(buf)) => Some(buf.to_vec()),
                Some(Selection::IncludeRoaring(tm)) => Some(tm.iter().collect()),
                Some(Selection::ExcludeRoaring(tm)) => {
                    let mut v = Vec::new();
                    for id in 0..self.row_count {
                        if !tm.contains(id) {
                            v.push(id);
                        }
                    }
                    Some(v)
                }
                Some(Selection::ExcludeByIndex(buf)) => {
                    let set: std::collections::HashSet<u64> = buf.iter().copied().collect();
                    Some((0..self.row_count).filter(|id| !set.contains(id)).collect())
                }
            };
            let opts = crate::v4::VixV4ScanOptions {
                decode_threads,
                limit: limit.map(|l| l as usize),
                ..crate::v4::VixV4ScanOptions::configured()
            };
            v4.scan_page_range(
                0..v4.page_count(),
                &proj_refs,
                sel_vec.as_deref(),
                ts_range,
                bounds,
                &[],
                &opts,
                &mut |batch| on_batch(batch).map_err(VixError::Callback),
            )?;
            return Ok(());
        }
        let _scope = self.enter_read()?;
        let names: Option<Vec<&str>> =
            projection.map(|cols| cols.iter().map(String::as_str).collect());
        if let Some(names) = names.as_deref() {
            for name in names {
                if self.field_by_name(name).is_none() {
                    return Err(VixError::ColumnNotFound((*name).to_string()).into());
                }
            }
        }
        let options = crate::source::current_read_operation()
            .map(|operation| operation.scan_options())
            .unwrap_or_default();
        let mut filter = self.build_scan_filter(ts_range, bounds);
        if options.predicate == crate::NativePredicateStrategy::NativeStringEq {
            for (column, needle) in bounds
                .iter()
                .filter_map(|bound| self.string_eq_bound(bound))
            {
                let equality = vortex::expr::eq(
                    get_item(column.to_string(), root()),
                    lit(needle.to_string()),
                );
                filter = Some(match filter {
                    Some(previous) => and(previous, equality),
                    None => equality,
                });
            }
        }

        // M15: dictionary-aware string-equality pre-pass. A pushed
        // `col = 'needle'` on a string column (min == max == Str, both
        // inclusive — the #52 demoted-needle filter-back shape) resolves the
        // needle per chunk against the column's DICTIONARY and scans code
        // ids instead of materializing and comparing one string per row;
        // the surviving row ids then point-read the projection (only
        // matching rows decode their other columns). Broad matches stop the
        // shared pre-pass at an aggregate ~2% row-id budget and fall through
        // to the plain streaming scan, rather than finishing and retaining a
        // redundant full-column pass. Exact by construction (byte equality on the
        // stored values), and the engine re-applies the predicate on
        // returned rows regardless.
        if options.predicate == crate::NativePredicateStrategy::BoundedPrepass
            && rows.is_none()
            && let Some(eq) = bounds.iter().find_map(|bound| self.string_eq_bound(bound))
        {
            let (column, needle) = eq;
            match self.eq_string_prepass(column, needle, ts_range, bounds, decode_threads)? {
                Some(matched) if matched.is_empty() => return Ok(()),
                Some(matched) => {
                    scan_blob_streaming(
                        &self.docs_blob,
                        names.as_deref(),
                        RowSelection::Indices(matched),
                        filter,
                        limit,
                        0,
                        &mut |batch| on_batch(batch).map_err(VixError::Callback),
                    )?;
                    return Ok(());
                }
                None => {} // no basis / broad match: the normal scan below
            }
        }

        // O2-owned chunk pruning (§4, M4): the zone table + the spliceable
        // per-column stats restrict the scan to the surviving row ranges —
        // this is what prunes PASSTHROUGH outputs, whose docs blobs carry no
        // vortex statistics. Point reads (index row selections) skip it:
        // vortex only touches the selected rows' chunks anyway.
        let pruned = if rows.is_none() {
            self.pruned_scan_ranges_inner(ts_range, bounds)?
        } else {
            None
        };
        match rows {
            Some(selection) => {
                scan_blob_streaming(
                    &self.docs_blob,
                    names.as_deref(),
                    RowSelection::Vortex(selection),
                    filter,
                    limit,
                    decode_threads,
                    &mut |batch| on_batch(batch).map_err(VixError::Callback),
                )?;
            }
            None => match pruned {
                // provably nothing survives: zero data reads
                Some(ranges) if ranges.is_empty() => {}
                // One native scan shares physical leaves across surviving
                // runs. A single range needs no selection allocation; only a
                // type/size guard falls back to the old streaming loop.
                Some(ranges) => {
                    if limit == Some(0) {
                        return Ok(());
                    }
                    let bounded_projection = match names.as_deref() {
                        Some(columns) => columns.iter().all(|name| {
                            self.field_by_name(name).is_some_and(|field| {
                                PrunedSelectionPlan::supports_type(field.data_type())
                            })
                        }),
                        None => self
                            .schema()
                            .fields()
                            .iter()
                            .all(|field| PrunedSelectionPlan::supports_type(field.data_type())),
                    };
                    if bounded_projection
                        && let Some(plan) = PrunedSelectionPlan::new(&ranges, ranges.capacity())
                    {
                        // Declare the reservation first: it outlives selection
                        // construction and the entire native iterator, including
                        // callback/cancellation/IO error teardown.
                        let _pending = self.memory.reserve(plan.bytes)?;
                        let selection = plan.selection(&ranges)?;
                        let envelope = ranges[0].start..ranges[ranges.len() - 1].end;
                        scan_blob_streaming(
                            &self.docs_blob,
                            names.as_deref(),
                            RowSelection::VortexRange(selection, envelope),
                            filter,
                            limit,
                            decode_threads,
                            &mut |batch| on_batch(batch).map_err(VixError::Callback),
                        )?;
                        return Ok(());
                    }
                    let mut remaining = limit;
                    for range in ranges {
                        if remaining == Some(0) {
                            break;
                        }
                        let mut produced = 0u64;
                        scan_blob_streaming(
                            &self.docs_blob,
                            names.as_deref(),
                            RowSelection::Range(range),
                            filter.clone(),
                            remaining,
                            decode_threads,
                            &mut |batch| {
                                produced += batch.num_rows() as u64;
                                on_batch(batch).map_err(VixError::Callback)
                            },
                        )?;
                        if let Some(left) = remaining.as_mut() {
                            *left = left.saturating_sub(produced);
                        }
                    }
                }
                // no pruning basis (or nothing pruned): the plain full scan
                None => {
                    scan_blob_streaming(
                        &self.docs_blob,
                        names.as_deref(),
                        RowSelection::All,
                        filter,
                        limit,
                        decode_threads,
                        &mut |batch| on_batch(batch).map_err(VixError::Callback),
                    )?;
                }
            },
        }
        Ok(())
    }

    /// M23b: stream ONE contiguous half-open row range of the `docs` blob —
    /// the k-way merge scan's bounded decode unit. Unlike [`Self::scan_docs`]
    /// with a full selection (whose per-callback batches are the STORED
    /// chunks — for a small L0 file effectively the whole file decoded at
    /// once), a range selection materializes only the selected rows, so a
    /// caller pulling `caps`-sized ranges holds O(range) decoded per input
    /// instead of O(file). A range crossing stored-chunk boundaries may
    /// invoke `on_batch` more than once (row order, ranges compose exactly).
    /// No filter/limit/pruning: the merge scans every stored row by
    /// position.
    pub fn scan_docs_row_range(
        &self,
        projection: Option<&[String]>,
        range: std::ops::Range<u64>,
        on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        if let Some(v4) = &self.v4 {
            let all_names: Vec<String> = if projection.is_none() {
                self.schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect()
            } else {
                Vec::new()
            };
            let proj_refs: Vec<&str> = match projection {
                Some(cols) => cols.iter().map(String::as_str).collect(),
                None => all_names.iter().map(String::as_str).collect(),
            };
            if let Some(cols) = projection {
                for name in cols {
                    if self.field_by_name(name).is_none() {
                        return Err(VixError::ColumnNotFound(name.clone()).into());
                    }
                }
            }
            v4.scan_row_range(
                &proj_refs,
                range,
                &crate::v4::VixV4ScanOptions::configured(),
                &mut |batch| on_batch(batch).map_err(VixError::Callback),
            )?;
            return Ok(());
        }
        let _scope = self.enter_read()?;
        let names: Option<Vec<&str>> =
            projection.map(|cols| cols.iter().map(String::as_str).collect());
        if let Some(names) = names.as_deref() {
            for name in names {
                if self.field_by_name(name).is_none() {
                    return Err(VixError::ColumnNotFound((*name).to_string()).into());
                }
            }
        }
        scan_blob_streaming(
            &self.docs_blob,
            names.as_deref(),
            RowSelection::Range(range),
            None,
            None,
            0,
            &mut |batch| on_batch(batch).map_err(VixError::Callback),
        )?;
        Ok(())
    }

    /// M15: `Some((column, needle))` when `bound` is a string EQUALITY on a
    /// string-family stored column — the shape the dictionary-aware
    /// filter-back pre-pass serves. Both bounds inclusive with the same
    /// literal (`=` and single-value `IN`).
    fn string_eq_bound<'a>(&self, bound: &'a ColumnBound) -> Option<(&'a str, &'a str)> {
        let (Some((BoundValue::Str(min), true)), Some((BoundValue::Str(max), true))) =
            (&bound.min, &bound.max)
        else {
            return None;
        };
        if min != max {
            return None;
        }
        let field = self.field_by_name(&bound.column)?;
        matches!(
            field.data_type(),
            arrow::datatypes::DataType::Utf8
                | arrow::datatypes::DataType::LargeUtf8
                | arrow::datatypes::DataType::Utf8View
        )
        .then_some((bound.column.as_str(), min.as_str()))
    }

    /// M15: the dictionary-aware equality pre-pass — matching row ids of
    /// `column == needle` over the scan's zone-pruned surviving ranges,
    /// chunk-parallel across `threads` (the `ZO_VIX_SCAN_DECODE_THREADS`
    /// machinery; each worker owns a contiguous chunk-aligned range group,
    /// so the concatenated ids stay ascending).
    ///
    /// - `Ok(Some(vec![]))` — provably nothing matches (also when pruning excluded every chunk).
    /// - `Ok(Some(ids))` — the exact matching rows; the caller point-reads them.
    /// - `Ok(None)` — broad match (beyond ~2% of rows): the plain streaming scan wins from here,
    ///   run it unchanged.
    pub(crate) fn eq_string_prepass(
        &self,
        column: &str,
        needle: &str,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
        threads: usize,
    ) -> anyhow::Result<Option<Vec<u64>>> {
        let _scope = self.enter_read()?;
        if self.row_count == 0 {
            return Ok(Some(Vec::new()));
        }
        let ranges = match self.pruned_scan_ranges_inner(ts_range, bounds)? {
            Some(ranges) if ranges.is_empty() => return Ok(Some(Vec::new())),
            Some(ranges) => ranges,
            None => vec![0..self.row_count],
        };
        let groups = split_ranges_for_threads(threads, &ranges, self.zone_chunks());
        let budget = crate::container::EqMatchBudget::new(self.row_count / 50);
        let matched: Vec<u64> = if groups.len() <= 1 {
            match crate::container::eq_string_rows_ranges(
                &self.docs_blob,
                column,
                needle,
                &ranges,
                &budget,
            )? {
                Some(rows) => rows,
                None => return Ok(None),
            }
        } else {
            // Contiguous chunk-aligned groups per worker: concatenation in
            // group order preserves ascending row ids. The shared budget
            // bounds retained row ids across every worker.
            let results = std::thread::scope(|scope| {
                let workers: Vec<_> = groups
                    .iter()
                    .map(|group| {
                        let blob = &self.docs_blob;
                        let budget = &budget;
                        let operation = crate::source::current_read_operation();
                        scope.spawn(move || {
                            let _scope = enter_reader_memory(Arc::clone(&self.memory));
                            let read = || {
                                crate::container::eq_string_rows_ranges(
                                    blob, column, needle, group, budget,
                                )
                            };
                            match operation {
                                Some(operation) => {
                                    crate::source::with_read_operation(operation, read)
                                }
                                None => read(),
                            }
                        })
                    })
                    .collect();
                workers
                    .into_iter()
                    .map(|worker| {
                        worker.join().unwrap_or_else(|_| {
                            Err(VixError::Malformed("eq-scan worker panicked".to_string()))
                        })
                    })
                    .collect::<Vec<_>>()
            });
            let mut out = Vec::new();
            for result in results {
                match result? {
                    Some(rows) => out.extend(rows),
                    None => return Ok(None),
                }
            }
            out
        };
        debug_assert!(!budget.is_exceeded());
        Ok(Some(matched))
    }

    /// The vortex row-filter expression of a scan: the half-open
    /// `_timestamp` range AND every type-family-matching numeric bound
    /// (string bounds are stats-only, never row filters).
    fn build_scan_filter(
        &self,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
    ) -> Option<vortex::expr::Expression> {
        let mut filter = ts_range.map(|(min_micros, max_micros)| {
            let ts = || get_item(TIMESTAMP_COL_NAME, root());
            and(gt_eq(ts(), lit(min_micros)), lt(ts(), lit(max_micros)))
        });
        for bound in bounds {
            // absent column: ignore the bound as a row filter (the caller's
            // engine re-applies every predicate on returned rows)
            let Some(field) = self.field_by_name(&bound.column) else {
                continue;
            };
            let column = || get_item(bound.column.clone(), root());
            let mut add = |expr: vortex::expr::Expression| {
                filter = Some(match filter.take() {
                    Some(prev) => and(prev, expr),
                    None => expr,
                });
            };
            if let Some((value, inclusive)) = &bound.min
                && let Some(value) = value.to_row_filter_lit(field.data_type())
            {
                add(if *inclusive {
                    gt_eq(column(), value)
                } else {
                    vortex::expr::gt(column(), value)
                });
            }
            if let Some((value, inclusive)) = &bound.max
                && let Some(value) = value.to_row_filter_lit(field.data_type())
            {
                add(if *inclusive {
                    vortex::expr::lt_eq(column(), value)
                } else {
                    lt(column(), value)
                });
            }
        }
        filter
    }

    /// §4 chunk pruning: the surviving contiguous row ranges of a scan
    /// under `ts_range` (half-open) plus the null-rejecting `bounds`,
    /// decided per zone chunk from the zone table and the O2 stats blob.
    ///
    /// - `None`: no pruning basis (no zone table) or nothing pruned — scan everything as before.
    /// - `Some(vec![])`: every chunk is provably excluded — the whole FILE is skippable with zero
    ///   data reads.
    /// - `Some(ranges)`: scan only these (ascending, coalesced) row ranges.
    ///
    /// Per chunk, exclusion is proven by EITHER the zone `_timestamp` span
    /// missing `ts_range`, OR some bound's column having a stats row that
    /// excludes it: zero present values (a null-rejecting predicate cannot
    /// hold), or a min/max window provably outside the bound. String stats
    /// are conservative prefix bounds (stored min <= true min, stored max
    /// >= true max), so the same interval logic stays sound. Unknown rows,
    /// missing tables, tag/alignment mismatches and cross-family compares
    /// all KEEP the chunk (fail-open).
    pub fn pruned_scan_ranges(
        &self,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
    ) -> Option<Vec<std::ops::Range<u64>>> {
        // The public pruning hint is intentionally infallible. Read paths use
        // the fallible variant so typed budget/cancellation errors survive.
        self.pruned_scan_ranges_inner(ts_range, bounds)
            .ok()
            .flatten()
    }

    fn pruned_scan_ranges_inner(
        &self,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
    ) -> Result<Option<Vec<std::ops::Range<u64>>>> {
        if let Some(v4) = &self.v4 {
            return v4.pruned_scan_ranges(ts_range, bounds);
        }
        let _scope = self.enter_read()?;
        if ts_range.is_none() && bounds.is_empty() {
            return Ok(None);
        }
        let Some(zone) = self.zone_chunks() else {
            return Ok(None);
        };
        // per-bound stats tables, validated to align 1:1 with the zone table
        let stats = if bounds.is_empty() {
            None
        } else {
            self.chunk_stats()?
        };
        let tables: Vec<Option<&crate::stats::ColumnChunkStats>> = bounds
            .iter()
            .map(|bound| {
                stats
                    .and_then(|s| s.columns.get(&bound.column))
                    .filter(|table| table.chunks.len() == zone.len())
            })
            .collect();
        if ts_range.is_none() && tables.iter().all(Option::is_none) {
            return Ok(None); // no basis beyond the zone table itself
        }

        let mut ranges: Vec<std::ops::Range<u64>> = Vec::new();
        let mut pruned_any = false;
        for (index, chunk) in zone.iter().enumerate() {
            let mut survives = match ts_range {
                Some((min, max)) => chunk.ts_max >= min && chunk.ts_min < max,
                None => true,
            };
            if survives {
                for (bound, table) in bounds.iter().zip(&tables) {
                    let row = table.and_then(|t| t.chunks[index].as_ref());
                    if !chunk_survives_bound(row, bound) {
                        survives = false;
                        break;
                    }
                }
            }
            if !survives {
                pruned_any = true;
                continue;
            }
            let start = chunk.row_offset;
            let end = chunk.row_offset + chunk.row_count;
            match ranges.last_mut() {
                Some(last) if last.end == start => last.end = end,
                _ => ranges.push(start..end),
            }
        }
        if !pruned_any {
            return Ok(None); // everything survives: keep the single full scan
        }
        Ok(Some(ranges))
    }

    /// §6.2 piecewise-ordered read (M4): stream the selected rows in GLOBAL
    /// `_timestamp` DESC order by k-way merging the file's proven
    /// internally-DESC regions (`row_regions` / whole-file for ts_desc) —
    /// a concat file serves `ORDER BY _timestamp DESC [LIMIT n]` without a
    /// full sort, with early exit at `limit`.
    ///
    /// Mechanics: one lazily-opened cursor per surviving region (chunk
    /// pruning from [`Self::pruned_scan_ranges`] clips each region's scan
    /// ranges first; an index row `selection` splits by region instead), a
    /// max-heap keyed by each region's current row `_timestamp` — regions
    /// not yet opened sit in the heap at their ZONE-derived upper bound and
    /// only open (decode) when that bound reaches the top, so time-disjoint
    /// regions never decode past the limit. Runs are emitted as zero-copy
    /// batch slices. `_timestamp` is added to the scan projection when the
    /// caller did not request it and stripped from emitted batches.
    ///
    /// `on_region_open` fires before each region's decode stream spawns
    /// (memory-accounting hook); its error aborts the scan. Errors when the
    /// file has no proven piecewise decomposition — callers route such
    /// files to a real sort instead.
    /// Compatibility surface for callers that still hold expanded row ids.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_docs_ts_desc_merged(
        &self,
        projection: Option<&[String]>,
        rows: Option<Vec<u64>>,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
        limit: Option<u64>,
        on_region_open: &mut dyn FnMut() -> anyhow::Result<()>,
        on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let _scope = self.enter_read()?;
        let selection = rows
            .map(|mut rows| {
                rows.sort_unstable();
                rows.dedup();
                vortex::scan::strict_sorted_buffer::StrictSortedBuffer::try_new(Buffer::from(rows))
                    .map(Selection::IncludeByIndex)
                    .map_err(|e| VixError::Malformed(format!("sorted docs row indices: {e}")))
            })
            .transpose()?;
        self.scan_docs_ts_desc_merged_selection(
            projection,
            selection,
            ts_range,
            bounds,
            limit,
            on_region_open,
            on_batch,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn scan_docs_ts_desc_merged_selection(
        &self,
        projection: Option<&[String]>,
        rows: Option<Selection>,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
        limit: Option<u64>,
        on_region_open: &mut dyn FnMut() -> anyhow::Result<()>,
        on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        self.scan_docs_ts_desc_merged_selection_owned(
            projection,
            rows,
            ts_range,
            bounds,
            limit,
            &mut || {
                on_region_open()?;
                Ok(Arc::new(()) as Arc<dyn Send + Sync>)
            },
            on_batch,
        )
    }

    /// Keep each region workspace alive with its producer and cursor.
    /// The operation admits decoded batches before publication to the channel.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_docs_ts_desc_merged_selection_owned(
        &self,
        projection: Option<&[String]>,
        rows: Option<Selection>,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
        limit: Option<u64>,
        on_region_open: &mut dyn FnMut() -> anyhow::Result<Arc<dyn Send + Sync>>,
        on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        self.scan_docs_ts_desc_merged_selection_owned_with_str_preds(
            projection,
            rows,
            ts_range,
            bounds,
            &[],
            limit,
            on_region_open,
            on_batch,
        )
    }

    /// Same as [`Self::scan_docs_ts_desc_merged_selection_owned`], additionally pushing
    /// whole-page SIMD `str_predicates` (`LIKE '%literal%'` / `str_match`) into Format Version 4
    /// region cursors BEFORE materializing `_source` micro-blocks.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_docs_ts_desc_merged_selection_owned_with_str_preds(
        &self,
        projection: Option<&[String]>,
        rows: Option<Selection>,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
        str_predicates: &[crate::v4::VixV4StrPredicate],
        limit: Option<u64>,
        on_region_open: &mut dyn FnMut() -> anyhow::Result<Arc<dyn Send + Sync>>,
        on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let _scope = self.enter_read()?;
        use std::cmp::Reverse;

        let regions = self.ts_desc_row_ranges().ok_or_else(|| {
            anyhow::anyhow!(
                "ordered read of a concat file without a proven region decomposition \
                 (row_regions) — the caller must sort instead"
            )
        })?;
        if self.row_count == 0 || limit == Some(0) {
            return Ok(());
        }
        // the scan must produce `_timestamp` for the merge; strip it from
        // emitted batches when the caller did not ask for it
        let (scan_projection, strip_ts): (Option<Vec<String>>, bool) = match projection {
            None => (None, false),
            Some(cols) => {
                if cols.iter().any(|c| c == TIMESTAMP_COL_NAME) {
                    (Some(cols.to_vec()), false)
                } else {
                    let mut with_ts = cols.to_vec();
                    with_ts.push(TIMESTAMP_COL_NAME.to_string());
                    (Some(with_ts), true)
                }
            }
        };
        if let Some(names) = scan_projection.as_deref() {
            for name in names {
                if self.field_by_name(name).is_none() {
                    return Err(VixError::ColumnNotFound(name.clone()).into());
                }
            }
        }
        // the emitted-batch `_timestamp` position: projection order, or the
        // docs schema position for a full-column scan
        let ts_index = match scan_projection.as_deref() {
            Some(names) => names
                .iter()
                .position(|n| n == TIMESTAMP_COL_NAME)
                .expect("appended above"),
            None => self
                .schema()
                .index_of(TIMESTAMP_COL_NAME)
                .map_err(|_| anyhow::anyhow!("docs blob lacks {TIMESTAMP_COL_NAME}"))?,
        };

        // per-region work: chunk-pruned scan ranges, or the selection split
        enum RegionWork {
            Ranges(Vec<std::ops::Range<u64>>),
            Selection(Selection, Option<std::ops::Range<u64>>),
        }
        let pruned = if rows.is_none() {
            self.pruned_scan_ranges_inner(ts_range, bounds)?
        } else {
            None
        };
        let selection = rows;
        // Partition one roaring selection across the ascending, disjoint
        // regions in one pass. Each row id stays absolute; ids outside every
        // declared region are ignored defensively.
        let mut roaring_by_region: Option<Vec<Option<Selection>>> = match &selection {
            Some(Selection::IncludeRoaring(rows)) => {
                let mut by_region: Vec<Option<Selection>> = (0..regions.len())
                    .map(|_| {
                        Some(Selection::IncludeRoaring(
                            std::iter::empty::<u64>().collect(),
                        ))
                    })
                    .collect();
                let mut region_index = 0usize;
                for row in rows.iter() {
                    while region_index < regions.len() && row >= regions[region_index].end {
                        region_index += 1;
                    }
                    if region_index == regions.len() {
                        break;
                    }
                    let region = &regions[region_index];
                    if row >= region.start
                        && let Some(Selection::IncludeRoaring(selected)) =
                            by_region[region_index].as_mut()
                    {
                        selected.insert(row);
                    }
                }
                Some(by_region)
            }
            _ => None,
        };
        let zone = self.zone_chunks();
        let mut work: Vec<(RegionWork, i64)> = Vec::new(); // (work, ts upper bound)
        for (region_index, region) in regions.iter().enumerate() {
            let item = match &selection {
                Some(Selection::IncludeByIndex(indices)) => {
                    let start = indices.partition_point(|&row| row < region.start);
                    let end = indices.partition_point(|&row| row < region.end);
                    if start == end {
                        continue;
                    }
                    RegionWork::Selection(
                        Selection::IncludeByIndex(
                            vortex::scan::strict_sorted_buffer::StrictSortedBuffer::try_new(
                                indices.slice(start..end),
                            )
                            .map_err(|e| {
                                VixError::Malformed(format!("slice sorted region indices: {e}"))
                            })?,
                        ),
                        None,
                    )
                }
                Some(Selection::IncludeRoaring(_)) => {
                    let Some(Selection::IncludeRoaring(selected)) = roaring_by_region
                        .as_mut()
                        .and_then(|by_region| by_region[region_index].take())
                    else {
                        unreachable!("roaring regions initialized above")
                    };
                    if selected.is_empty() {
                        continue;
                    }
                    RegionWork::Selection(Selection::IncludeRoaring(selected), None)
                }
                Some(selection) => RegionWork::Selection(selection.clone(), Some(region.clone())),
                None => {
                    let ranges: Vec<std::ops::Range<u64>> = match &pruned {
                        None => vec![region.clone()],
                        Some(survivors) => survivors
                            .iter()
                            .filter_map(|r| {
                                let start = r.start.max(region.start);
                                let end = r.end.min(region.end);
                                (start < end).then_some(start..end)
                            })
                            .collect(),
                    };
                    if ranges.is_empty() {
                        continue;
                    }
                    RegionWork::Ranges(ranges)
                }
            };
            // lazy-open upper bound: the max ts over the zone chunks this
            // region's rows touch; unknown zone = i64::MAX (opens eagerly)
            let bound = match zone {
                Some(chunks) => {
                    let mut bound = i64::MIN;
                    for chunk in chunks {
                        let c_start = chunk.row_offset;
                        let c_end = chunk.row_offset + chunk.row_count;
                        if c_end > region.start && c_start < region.end {
                            bound = bound.max(chunk.ts_max);
                        }
                    }
                    if bound == i64::MIN { i64::MAX } else { bound }
                }
                None => i64::MAX,
            };
            work.push((item, bound));
        }
        if work.is_empty() {
            return Ok(());
        }

        let filter = self.build_scan_filter(ts_range, bounds);
        let docs_blob = &self.docs_blob;
        let v4_ref = self.v4.as_ref();

        // strip the internal `_timestamp` from an emitted slice
        let output_schema: std::cell::OnceCell<SchemaRef> = std::cell::OnceCell::new();
        let emit = |batch: &RecordBatch,
                    offset: usize,
                    len: usize,
                    on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>|
         -> anyhow::Result<()> {
            let slice = batch.slice(offset, len);
            if !strip_ts {
                return on_batch(slice);
            }
            let schema = output_schema.get_or_init(|| {
                let fields: Vec<arrow::datatypes::FieldRef> = slice
                    .schema()
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| *i != ts_index)
                    .map(|(_, f)| f.clone())
                    .collect();
                Arc::new(arrow::datatypes::Schema::new(fields))
            });
            let columns: Vec<arrow::array::ArrayRef> = slice
                .columns()
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != ts_index)
                .map(|(_, c)| c.clone())
                .collect();
            let out = RecordBatch::try_new_with_options(
                Arc::clone(schema),
                columns,
                &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(len)),
            )?;
            on_batch(out)
        };

        // one cursor per region: a lazily spawned scan thread streaming
        // batches over a one-slot channel. Producer, slot and cursor may each
        // own one batch; downstream slices can retain older batches.
        struct Cursor {
            work: Option<RegionWork>, // taken by open()
            rx: Option<std::sync::mpsc::Receiver<anyhow::Result<RecordBatch>>>,
            batch: Option<RecordBatch>,
            pos: usize,
            ts: i64,
            opened: bool,
            owner: Option<Arc<dyn Send + Sync>>,
        }
        impl Cursor {
            /// The current batch's `_timestamp` values (non-null by contract).
            fn ts_values<'b>(batch: &'b RecordBatch, ts_index: usize) -> anyhow::Result<&'b [i64]> {
                let column = batch.column(ts_index);
                if column.null_count() > 0 {
                    return Err(anyhow::anyhow!("{TIMESTAMP_COL_NAME} carries nulls"));
                }
                let column = column
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .ok_or_else(|| anyhow::anyhow!("{TIMESTAMP_COL_NAME} is not i64"))?;
                Ok(column.values())
            }

            /// Pull the next non-empty batch; `Ok(false)` = region exhausted.
            fn fetch(&mut self, ts_index: usize) -> anyhow::Result<bool> {
                let Some(rx) = &self.rx else { return Ok(false) };
                loop {
                    match rx.recv() {
                        Ok(Ok(batch)) => {
                            if batch.num_rows() == 0 {
                                continue;
                            }
                            self.ts = Self::ts_values(&batch, ts_index)?[0];
                            self.batch = Some(batch);
                            self.pos = 0;
                            return Ok(true);
                        }
                        Ok(Err(e)) => return Err(e),
                        Err(_) => {
                            self.rx = None;
                            self.batch = None;
                            self.owner = None;
                            return Ok(false);
                        }
                    }
                }
            }
        }

        std::thread::scope(|scope| -> anyhow::Result<()> {
            // Locals drop before the scope joins, including callback unwinding.
            let mut cursors: Vec<Cursor> = work
                .iter()
                .map(|_| Cursor {
                    work: None,
                    rx: None,
                    batch: None,
                    pos: 0,
                    ts: i64::MIN,
                    opened: false,
                    owner: None,
                })
                .collect();
            for (cursor, (item, _)) in cursors.iter_mut().zip(work.iter_mut()) {
                cursor.work = Some(std::mem::replace(
                    item,
                    RegionWork::Selection(Selection::All, None),
                ));
            }

            let mut remaining = limit;
            let result = (|| -> anyhow::Result<()> {
                // max-heap on (ts key, smaller region index wins ties)
                let mut heap: std::collections::BinaryHeap<(i64, Reverse<usize>)> =
                    std::collections::BinaryHeap::new();
                for (index, (_, bound)) in work.iter().enumerate() {
                    heap.push((*bound, Reverse(index)));
                }
                while let Some((_, Reverse(index))) = heap.pop() {
                    let cursor = &mut cursors[index];
                    if !cursor.opened {
                        // open at its bound: spawn the region's scan stream
                        let owner = on_region_open()?;
                        cursor.owner = Some(Arc::clone(&owner));
                        cursor.opened = true;
                        let (tx, rx) =
                            std::sync::mpsc::sync_channel::<anyhow::Result<RecordBatch>>(1);
                        let region_work = cursor.work.take().expect("unopened cursor has work");
                        let scan_projection = scan_projection.clone();
                        let filter = filter.clone();
                        let operation = crate::source::current_read_operation();
                        scope.spawn(move || {
                            let _scope = enter_reader_memory(Arc::clone(&self.memory));
                            let read = || {
                                let names: Option<Vec<&str>> = scan_projection
                                    .as_ref()
                                    .map(|cols| cols.iter().map(String::as_str).collect());
                                if let Some(v4) = v4_ref {
                                    let all_names: Vec<String> = if names.is_none() {
                                        self.schema()
                                            .fields()
                                            .iter()
                                            .map(|f| f.name().clone())
                                            .collect()
                                    } else {
                                        Vec::new()
                                    };
                                    let proj_refs: Vec<&str> = match names.as_deref() {
                                        Some(cols) => cols.to_vec(),
                                        None => all_names.iter().map(String::as_str).collect(),
                                    };
                                    // Start small (1 page without str_predicates, 4 pages with
                                    // str_predicates) so `ORDER BY _timestamp DESC LIMIT N`
                                    // keeps instant 1-page TTFR, then ramp exponentially so deep
                                    // scans behind an upper filter avoid hundreds of serial 1-page
                                    // S3 RTTs. Cap unpushed `_source` waves at 8 pages to bound
                                    // per-region RAM; str-filtered waves skip `_source` on 0-hit
                                    // pages so 64-page predicate waves stay tiny in memory.
                                    let wants_source = proj_refs.contains(&crate::SOURCE_COL_NAME);
                                    let v4_opts = if !str_predicates.is_empty() {
                                        crate::v4::VixV4ScanOptions {
                                            decode_threads: 4,
                                            max_wave_pages: 64,
                                            progressive_wave_start: 4,
                                            ..crate::v4::VixV4ScanOptions::configured()
                                        }
                                    } else if wants_source {
                                        crate::v4::VixV4ScanOptions {
                                            decode_threads: 4,
                                            max_wave_pages: 8,
                                            progressive_wave_start: 1,
                                            ..crate::v4::VixV4ScanOptions::configured()
                                        }
                                    } else {
                                        crate::v4::VixV4ScanOptions {
                                            decode_threads: 4,
                                            max_wave_pages: 32,
                                            progressive_wave_start: 1,
                                            ..crate::v4::VixV4ScanOptions::configured()
                                        }
                                    };
                                    let mut emit_v4 = |batch: RecordBatch| -> Result<()> {
                                        let batch =
                                            match crate::source::current_read_operation() {
                                                Some(operation) => operation.own_merge_batch(
                                                    batch,
                                                    Arc::clone(&owner),
                                                )?,
                                                None => batch,
                                            };
                                        tx.send(Ok(batch)).map_err(|_| {
                                            VixError::Callback(anyhow::anyhow!(
                                                "merge consumer dropped"
                                            ))
                                        })
                                    };
                                    let v4_result: Result<()> = match region_work {
                                        RegionWork::Ranges(ranges) => {
                                            ranges.into_iter().try_for_each(|range| {
                                                if let Some(lim) = limit {
                                                    // Progressive row windows starting near `limit`
                                                    // (rounded to 64-row micro-block multiples) so
                                                    // `ORDER BY _timestamp DESC LIMIT N` over
                                                    // multi-region concat files decodes only ~N rows
                                                    // per region instead of full 8,192-row pages!
                                                    let mut win =
                                                        lim.clamp(64, 4096).next_multiple_of(64);
                                                    let mut cur = range.start;
                                                    while cur < range.end {
                                                        let hi = cur.saturating_add(win).min(range.end);
                                                        v4.scan_row_range_filtered_with_str_preds(
                                                            &proj_refs,
                                                            cur..hi,
                                                            ts_range,
                                                            bounds,
                                                            str_predicates,
                                                            &v4_opts,
                                                            &mut emit_v4,
                                                        )?;
                                                        cur = hi;
                                                        win = win.saturating_mul(2).min(65_536);
                                                    }
                                                    Ok(())
                                                } else {
                                                    v4.scan_row_range_filtered_with_str_preds(
                                                        &proj_refs,
                                                        range,
                                                        ts_range,
                                                        bounds,
                                                        str_predicates,
                                                        &v4_opts,
                                                        &mut emit_v4,
                                                    )
                                                }
                                            })
                                        }
                                        RegionWork::Selection(selection, range) => {
                                            let clip_lo = range.as_ref().map_or(0, |r| r.start);
                                            let clip_hi =
                                                range.as_ref().map_or(self.row_count, |r| r.end);
                                            let sel_vec: Vec<u64> = match selection {
                                                Selection::All => (clip_lo..clip_hi).collect(),
                                                Selection::IncludeByIndex(buf) => buf
                                                    .iter()
                                                    .copied()
                                                    .filter(|&id| id >= clip_lo && id < clip_hi)
                                                    .collect(),
                                                Selection::IncludeRoaring(tm) => tm
                                                    .iter()
                                                    .filter(|&id| id >= clip_lo && id < clip_hi)
                                                    .collect(),
                                                Selection::ExcludeRoaring(tm) => (clip_lo..clip_hi)
                                                    .filter(|id| !tm.contains(*id))
                                                    .collect(),
                                                Selection::ExcludeByIndex(buf) => {
                                                    let set: std::collections::HashSet<u64> =
                                                        buf.iter().copied().collect();
                                                    (clip_lo..clip_hi)
                                                        .filter(|id| !set.contains(id))
                                                        .collect()
                                                }
                                            };
                                            if sel_vec.is_empty() {
                                                Ok(())
                                            } else {
                                                v4.scan_page_range(
                                                    0..v4.page_count(),
                                                    &proj_refs,
                                                    Some(&sel_vec),
                                                    ts_range,
                                                    bounds,
                                                    str_predicates,
                                                    &v4_opts,
                                                    &mut emit_v4,
                                                )
                                            }
                                        }
                                    };
                                    if let Err(e) = v4_result {
                                        let _ = tx.send(Err(e.into()));
                                    }
                                    return;
                                }
                                let run = |selection: RowSelection,
                                           tx: &std::sync::mpsc::SyncSender<
                                    anyhow::Result<RecordBatch>,
                                >|
                                 -> anyhow::Result<()> {
                                    scan_blob_streaming(
                                        docs_blob,
                                        names.as_deref(),
                                        selection,
                                        filter.clone(),
                                        None,
                                        0,
                                        &mut |batch| {
                                            let batch =
                                                match crate::source::current_read_operation() {
                                                    Some(operation) => operation.own_merge_batch(
                                                        batch,
                                                        Arc::clone(&owner),
                                                    )?,
                                                    None => batch,
                                                };
                                            tx.send(Ok(batch)).map_err(|_| {
                                                VixError::Callback(anyhow::anyhow!(
                                                    "merge consumer dropped"
                                                ))
                                            })
                                        },
                                    )?;
                                    Ok(())
                                };
                                let result = match region_work {
                                    RegionWork::Ranges(ranges) => ranges
                                        .into_iter()
                                        .try_for_each(|range| run(RowSelection::Range(range), &tx)),
                                    RegionWork::Selection(selection, range) => run(
                                        match range {
                                            Some(range) => {
                                                RowSelection::VortexRange(selection, range)
                                            }
                                            None => RowSelection::Vortex(selection),
                                        },
                                        &tx,
                                    ),
                                };
                                if let Err(e) = result {
                                    // consumer may be gone (limit/cancel): ignore
                                    let _ = tx.send(Err(e));
                                }
                            };
                            match operation {
                                Some(operation) => {
                                    crate::source::with_read_operation(operation, read)
                                }
                                None => read(),
                            }
                        });
                        cursor.rx = Some(rx);
                        if cursor.fetch(ts_index)? {
                            heap.push((cursor.ts, Reverse(index)));
                        }
                        continue;
                    }
                    // opened cursor at its ACTUAL current ts: emit its run down
                    // to the next-best key (rows are non-increasing per region)
                    let next_key = heap.peek().map(|(key, _)| *key).unwrap_or(i64::MIN);
                    loop {
                        let batch = cursor.batch.as_ref().expect("open cursor holds a batch");
                        let values = Cursor::ts_values(batch, ts_index)?;
                        // rows [pos..end) all have ts >= next_key
                        let end =
                            cursor.pos + values[cursor.pos..].partition_point(|&ts| ts >= next_key);
                        let mut take = end - cursor.pos;
                        if let Some(left) = remaining {
                            take = take.min(left as usize);
                        }
                        if take > 0 {
                            emit(batch, cursor.pos, take, on_batch)?;
                            cursor.pos += take;
                            if let Some(left) = remaining.as_mut() {
                                *left -= take as u64;
                                if *left == 0 {
                                    return Ok(());
                                }
                            }
                        }
                        if cursor.pos < batch.num_rows() {
                            // stopped at a row below next_key: yield the turn
                            cursor.ts = values[cursor.pos];
                            heap.push((cursor.ts, Reverse(index)));
                            break;
                        }
                        // batch drained: pull the next one and keep emitting
                        // while it still tops next_key
                        if !cursor.fetch(ts_index)? {
                            break; // region exhausted
                        }
                        if cursor.ts < next_key {
                            heap.push((cursor.ts, Reverse(index)));
                            break;
                        }
                    }
                }
                Ok(())
            })();
            // The scoped producers may be blocked on their one-slot
            // channels when LIMIT, cancellation, or the downstream callback
            // exits early. Drop every receiver before `scope` joins them so
            // blocked sends wake and unwind; retain the original result.
            for cursor in &mut cursors {
                cursor.rx.take();
                cursor.batch.take();
                cursor.owner.take();
            }
            result
        })
    }

    /// #51c: stream the docs blob's chunks in their STORED (encoded) form —
    /// no projection, no filter, no row selection, so nothing decompresses.
    /// Chunks arrive in row order and cover every row exactly once; sliced
    /// columns (a scan window cutting inside one of THAT column's stored
    /// leaves) are canonicalized internally so every yielded chunk survives
    /// a serialize round-trip byte-exactly (M18 deterministic slice guard —
    /// see `container::scan_blob_encoded_chunks`). Returns how many
    /// column-windows the guard canonicalized (the merge summary's
    /// sliced-canonicalized count). Returning an error from `on_chunk`
    /// aborts the scan.
    pub fn scan_docs_encoded_chunks(
        &self,
        on_chunk: &mut dyn FnMut(EncodedDocsChunk) -> anyhow::Result<()>,
    ) -> anyhow::Result<u64> {
        let _scope = self.enter_read()?;
        let canonicalized = scan_blob_encoded_chunks(&self.docs_blob, &mut |array, rows| {
            on_chunk(EncodedDocsChunk { array, rows }).map_err(VixError::Callback)
        })?;
        Ok(canonicalized)
    }

    /// M17 item 2: hash one PRESENT string-family column's values into the
    /// hasher's per-field set off the column's ENCODED chunks — dict chunks
    /// decode only their dictionary (each referenced distinct value hashed
    /// once), FSST chunks hash raw slices off one bulk decompress, anything
    /// else takes the canonical per-row path chunk-locally. Bit-identical
    /// coverage to a decoded scan by construction (one shared value policy —
    /// [`crate::BloomOnlyHasher::raw_sink`]); returns the per-encoding-class
    /// chunk census. A field the hasher does not track (or a non-string
    /// column) scans nothing.
    pub fn hash_bloom_only_encoded(
        &self,
        hasher: &mut crate::BloomOnlyHasher,
        field: &str,
    ) -> anyhow::Result<crate::BloomEncodingCensus> {
        if let Some(v4) = &self.v4 {
            let Some(mut sink) = hasher.raw_sink(field) else {
                return Ok(crate::BloomEncodingCensus::default());
            };
            return Ok(v4.hash_bloom_only_column(field, &mut |value| sink.observe(value))?);
        }
        let _scope = self.enter_read()?;
        let Some(mut sink) = hasher.raw_sink(field) else {
            return Ok(crate::BloomEncodingCensus::default());
        };
        Ok(crate::container::hash_blob_column_bloom_encoded(
            &self.docs_blob,
            field,
            &mut |value| sink.observe(value),
        )?)
    }

    /// File-level `(min, max)` of a numeric docs column from the VORTEX
    /// footer statistics — zero data reads, first-encode files only
    /// (passthrough outputs carry none; their pruning source is the O2
    /// stats blob through [`Self::pruned_scan_ranges`]). `None` = cannot
    /// prune (no stats, non-numeric, or unknown column). A predicate that
    /// cannot match within these bounds may skip the WHOLE file.
    pub fn column_stats(&self, column: &str) -> anyhow::Result<Option<(NumScalar, NumScalar)>> {
        if let Some(v4) = &self.v4 {
            return Ok(v4.column_stats(column));
        }
        let _scope = self.enter_read()?;
        Ok(crate::container::blob_column_stats(
            &self.docs_blob,
            column,
        )?)
    }

    /// Collect a scan into memory (convenience for small reads and tests).
    pub fn read_docs(
        &self,
        projection: Option<&[String]>,
        rows: Option<Vec<u64>>,
        ts_range: Option<(i64, i64)>,
    ) -> anyhow::Result<Vec<RecordBatch>> {
        let mut batches = Vec::new();
        self.scan_docs(projection, rows, ts_range, &mut |batch| {
            batches.push(batch);
            Ok(())
        })?;
        Ok(batches)
    }
}

fn is_v4_bytes(data: &Bytes) -> bool {
    puffin::reader::parse_puffin_footer_from_bytes(data)
        .ok()
        .and_then(|m| m.properties.get(crate::container::PROP_VERSION).cloned())
        .as_deref()
        == Some(crate::v4::VIX_DATA_FORMAT_V4)
}

/// Whether one chunk can hold a row satisfying `bound`, judged from its
/// stats row. `row = None` (unknown) keeps the chunk. A known row with ZERO
/// present values excludes it (the bound is null-rejecting by contract).
/// Min/max windows exclude only on a PROVEN miss; any cross-family or
/// missing comparison keeps the chunk (fail-open).
/// M15: split ascending disjoint row `ranges` into at most `threads`
/// CONTIGUOUS groups of roughly equal row counts, cutting on zone-chunk
/// boundaries where a zone table exists (a mid-chunk cut makes both workers
/// decode the shared chunk) and at fixed 128Ki-row steps otherwise.
/// `threads <= 1` returns one group (the caller's single-threaded path).
fn split_ranges_for_threads(
    threads: usize,
    ranges: &[std::ops::Range<u64>],
    zone: Option<&[crate::reader::ZoneChunk]>,
) -> Vec<Vec<std::ops::Range<u64>>> {
    if threads <= 1 || ranges.is_empty() {
        return vec![ranges.to_vec()];
    }
    let mut atoms: Vec<std::ops::Range<u64>> = Vec::new();
    match zone {
        Some(chunks) if !chunks.is_empty() => {
            for range in ranges {
                let mut start = range.start;
                for boundary in chunks
                    .iter()
                    .map(|c| c.row_offset)
                    .filter(|&b| b > range.start && b < range.end)
                {
                    atoms.push(start..boundary);
                    start = boundary;
                }
                atoms.push(start..range.end);
            }
        }
        _ => {
            const STEP: u64 = 131_072;
            for range in ranges {
                let mut start = range.start;
                while range.end - start > STEP {
                    atoms.push(start..start + STEP);
                    start += STEP;
                }
                atoms.push(start..range.end);
            }
        }
    }
    let total: u64 = atoms.iter().map(|r| r.end - r.start).sum();
    let per_group = (total.div_ceil(threads as u64)).max(1);
    let mut groups: Vec<Vec<std::ops::Range<u64>>> = Vec::new();
    let mut current: Vec<std::ops::Range<u64>> = Vec::new();
    let mut current_rows = 0u64;
    for atom in atoms {
        let rows = atom.end - atom.start;
        match current.last_mut() {
            Some(last) if last.end == atom.start => last.end = atom.end,
            _ => current.push(atom),
        }
        current_rows += rows;
        if current_rows >= per_group && groups.len() + 1 < threads {
            groups.push(std::mem::take(&mut current));
            current_rows = 0;
        }
    }
    if !current.is_empty() {
        groups.push(current);
    }
    groups
}

fn chunk_survives_bound(row: Option<&crate::stats::ColumnChunkStat>, bound: &ColumnBound) -> bool {
    use std::cmp::Ordering;
    let Some(stat) = row else {
        return true; // unknown: cannot prune
    };
    if stat.present == 0 {
        return false; // every cell NULL: a null-rejecting predicate cannot hold
    }
    if let Some((value, inclusive)) = &bound.min {
        // need a row with column >(=) value; impossible if chunk_max <(=) value
        if let Some(max) = &stat.max {
            match cmp_stat_vs_bound(max, value) {
                Some(Ordering::Less) => return false,
                Some(Ordering::Equal) if !*inclusive => return false,
                _ => {}
            }
        }
    }
    if let Some((value, inclusive)) = &bound.max {
        if let Some(min) = &stat.min {
            match cmp_stat_vs_bound(min, value) {
                Some(Ordering::Greater) => return false,
                Some(Ordering::Equal) if !*inclusive => return false,
                _ => {}
            }
        }
    }
    true
}

/// EXACT ordering of a vortex-footer file-level stat vs a bound value —
/// the file-skip twin of the chunk comparator, shared with the query layer.
/// `None` = not comparable (keep the file).
pub fn cmp_num_vs_bound(stat: NumScalar, bound: &BoundValue) -> Option<std::cmp::Ordering> {
    let stat = match stat {
        NumScalar::I64(v) => crate::stats::StatValue::I64(v),
        NumScalar::F64(v) => crate::stats::StatValue::F64(v),
    };
    cmp_stat_vs_bound(&stat, bound)
}

/// EXACT ordering of a stored stat value vs a bound value; `None` = not
/// comparable (cross str/numeric families, bool stats, NaN) — the caller
/// keeps the chunk. Integer/float comparisons are exact (no lossy i64→f64
/// rounding: a rounded compare could prune a chunk that actually matches).
fn cmp_stat_vs_bound(
    stat: &crate::stats::StatValue,
    bound: &BoundValue,
) -> Option<std::cmp::Ordering> {
    use crate::stats::StatValue;
    match (stat, bound) {
        (StatValue::I64(a), BoundValue::I64(b)) => Some(a.cmp(b)),
        (StatValue::U64(a), BoundValue::U64(b)) => Some(a.cmp(b)),
        (StatValue::I64(a), BoundValue::U64(b)) => Some((*a as i128).cmp(&(*b as i128))),
        (StatValue::U64(a), BoundValue::I64(b)) => Some((*a as i128).cmp(&(*b as i128))),
        (StatValue::F64(a), BoundValue::F64(b)) => a.partial_cmp(b),
        (StatValue::I64(a), BoundValue::F64(b)) => cmp_i128_vs_f64(*a as i128, *b),
        (StatValue::U64(a), BoundValue::F64(b)) => cmp_i128_vs_f64(*a as i128, *b),
        (StatValue::F64(a), BoundValue::I64(b)) => {
            cmp_i128_vs_f64(*b as i128, *a).map(std::cmp::Ordering::reverse)
        }
        (StatValue::F64(a), BoundValue::U64(b)) => {
            cmp_i128_vs_f64(*b as i128, *a).map(std::cmp::Ordering::reverse)
        }
        (StatValue::Str(a), BoundValue::Str(b)) => Some(a.as_str().cmp(b.as_str())),
        _ => None,
    }
}

/// Exact ordering of an i128 vs an f64 (no rounding through a lossy cast).
/// `None` for NaN. Pub since M16: the search-side min/max fold compares
/// cross-family per-file extremes with the same exactness rules.
pub fn cmp_i128_vs_f64(a: i128, b: f64) -> Option<std::cmp::Ordering> {
    use std::cmp::Ordering;
    if b.is_nan() {
        return None;
    }
    if b == f64::INFINITY {
        return Some(Ordering::Less);
    }
    if b == f64::NEG_INFINITY {
        return Some(Ordering::Greater);
    }
    // 2^127 as f64; any finite |b| >= this exceeds every i128
    const I128_LIMIT: f64 = 170141183460469231731687303715884105728.0;
    if b >= I128_LIMIT {
        return Some(Ordering::Less);
    }
    if b < -I128_LIMIT {
        return Some(Ordering::Greater);
    }
    // |b| < 2^127: trunc(b) is an integral f64 exactly representable in i128
    let truncated = b.trunc();
    let whole = truncated as i128;
    match a.cmp(&whole) {
        Ordering::Equal => {
            let frac = b - truncated;
            if frac > 0.0 {
                Some(Ordering::Less)
            } else if frac < 0.0 {
                Some(Ordering::Greater)
            } else {
                Some(Ordering::Equal)
            }
        }
        other => Some(other),
    }
}

#[cfg(test)]
mod memory_regressions {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use arrow::{
        array::{Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
    };
    use futures::{FutureExt, future::BoxFuture};

    use super::*;
    use crate::source::{VixReadOperation, with_read_operation};

    #[derive(Debug, thiserror::Error)]
    #[error("docs ownership admission refused")]
    struct OwnershipDenied;

    struct Budget {
        limit: usize,
        peak: AtomicUsize,
        cancelled: AtomicBool,
    }

    struct PredicateOperation(crate::NativePredicateStrategy);

    impl VixReadOperation for PredicateOperation {
        fn is_cancelled(&self) -> bool {
            false
        }
        fn scan_options(&self) -> crate::NativeScanOptions {
            crate::NativeScanOptions {
                predicate: self.0,
                ..Default::default()
            }
        }
    }

    #[test]
    fn native_predicate_strategies_preserve_residual_time_numeric_and_null_semantics() {
        use arrow::array::Array;

        use crate::NativePredicateStrategy::{BoundedPrepass, DirectResidual, NativeStringEq};
        let schema = Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
            Field::new("n", DataType::Int64, false),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int64Array::from(vec![8, 7, 6, 5, 4, 3, 2, 1])),
                Arc::new(StringArray::from(vec![
                    None,
                    Some("hit"),
                    Some("other"),
                    Some("hit"),
                    None,
                    Some("hit"),
                    Some("other"),
                    Some("hit"),
                ])),
                Arc::new(Int64Array::from(vec![8, 7, 6, 5, 4, 3, 2, 1])),
            ],
        )
        .unwrap();
        let mut writer = crate::VixWriter::new(
            &schema,
            crate::VixWriterOptions {
                encode_threads: 1,
                columns_complete: true,
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; 8]), None)
            .unwrap();
        let (data, _) = writer.finish().unwrap();
        let docs = VixDocs::open(Bytes::from(data)).unwrap();
        let bounds = [
            ColumnBound {
                column: "value".into(),
                min: Some((BoundValue::Str("hit".into()), true)),
                max: Some((BoundValue::Str("hit".into()), true)),
            },
            ColumnBound {
                column: "n".into(),
                min: Some((BoundValue::I64(4), true)),
                max: None,
            },
        ];
        let projection = vec!["_timestamp".into(), "value".into(), "n".into()];
        for strategy in [BoundedPrepass, DirectResidual, NativeStringEq] {
            let operation: Arc<dyn VixReadOperation> = Arc::new(PredicateOperation(strategy));
            let mut output = Vec::new();
            with_read_operation(operation, || {
                docs.scan_docs_opts(
                    Some(&projection),
                    None,
                    Some((3, 7)),
                    &bounds,
                    None,
                    0,
                    &mut |batch| {
                        let ts = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap();
                        let strings = arrow::compute::cast(batch.column(1), &DataType::Utf8)?;
                        let value = strings.as_any().downcast_ref::<StringArray>().unwrap();
                        let number = batch
                            .column(2)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap();
                        for row in 0..batch.num_rows() {
                            if strategy == NativeStringEq {
                                assert!(!value.is_null(row) && value.value(row) == "hit");
                            }
                            // The SQL residual remains authoritative in every mode.
                            if !value.is_null(row)
                                && value.value(row) == "hit"
                                && ts.value(row) >= 3
                                && ts.value(row) < 7
                                && number.value(row) >= 4
                            {
                                output.push(ts.value(row));
                            }
                        }
                        Ok(())
                    },
                )
            })
            .unwrap();
            assert_eq!(output, vec![5], "{strategy:?}");
        }

        // Non-equality and type-mismatched string hints remain stats-only.
        // No OR/cast/fulltext proof is inferred from the native strategy.
        for bound in [
            ColumnBound {
                column: "value".into(),
                min: Some((BoundValue::Str("a".into()), true)),
                max: Some((BoundValue::Str("z".into()), true)),
            },
            ColumnBound {
                column: "n".into(),
                min: Some((BoundValue::Str("5".into()), true)),
                max: Some((BoundValue::Str("5".into()), true)),
            },
        ] {
            let operation: Arc<dyn VixReadOperation> = Arc::new(PredicateOperation(NativeStringEq));
            let mut timestamps = Vec::new();
            with_read_operation(operation, || {
                docs.scan_docs_opts(
                    Some(&projection),
                    None,
                    Some((3, 7)),
                    &[bound],
                    None,
                    0,
                    &mut |batch| {
                        let ts = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap();
                        timestamps.extend_from_slice(ts.values());
                        Ok(())
                    },
                )
            })
            .unwrap();
            assert_eq!(timestamps, vec![6, 5, 4, 3]);
        }
    }
    impl Budget {
        fn new(limit: usize) -> Arc<Self> {
            Arc::new(Self {
                limit,
                peak: AtomicUsize::new(0),
                cancelled: AtomicBool::new(false),
            })
        }

        fn peak(&self) -> usize {
            self.peak.load(Ordering::Acquire)
        }
    }

    impl VixReadOperation for Budget {
        fn is_cancelled(&self) -> bool {
            self.cancelled.load(Ordering::Acquire)
        }

        fn check_memory(&self, bytes: usize) -> Result<()> {
            self.peak.fetch_max(bytes, Ordering::AcqRel);
            if bytes > self.limit {
                Err(VixError::Callback(OwnershipDenied.into()))
            } else {
                Ok(())
            }
        }
    }

    struct Source {
        data: Bytes,
        footer_start: u64,
        native_reads: AtomicUsize,
    }

    impl Source {
        fn new(data: Bytes) -> Arc<Self> {
            let footer_start = data.len()
                - puffin_payload(&data)
                - puffin::FOOTER_SIZE as usize
                - puffin::MAGIC_SIZE as usize;
            Arc::new(Self {
                data,
                footer_start: footer_start as u64,
                native_reads: AtomicUsize::new(0),
            })
        }
    }

    impl VixRangeSource for Source {
        fn len(&self) -> u64 {
            self.data.len() as u64
        }

        fn retained_bytes(&self) -> usize {
            self.data.len() + std::mem::size_of::<Self>() + RETAINED_BYTES_OVERHEAD
        }

        fn fetch(&self, range: std::ops::Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            if range.start < self.footer_start {
                self.native_reads.fetch_add(1, Ordering::AcqRel);
            }
            futures::future::ready(Ok(self
                .data
                .slice(range.start as usize..range.end as usize)))
            .boxed()
        }
    }

    fn puffin_payload(data: &[u8]) -> usize {
        let trailer = data.len() - puffin::FOOTER_SIZE as usize;
        u32::from_le_bytes(data[trailer..trailer + 4].try_into().unwrap()) as usize
    }

    fn fixture() -> Bytes {
        let schema = Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("value", DataType::Utf8, false),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int64Array::from_iter_values((1..=256).rev())),
                Arc::new(StringArray::from(vec!["needle"; 256])),
            ],
        )
        .unwrap();
        let mut writer = crate::VixWriter::new(
            &schema,
            crate::VixWriterOptions {
                encode_threads: 1,
                docs_chunk_max_rows: 64,
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; 256]), None)
            .unwrap();
        let (data, _) = writer.finish().unwrap();
        let container = parse_container(&Bytes::from(data)).unwrap();
        let mut properties: Vec<_> = container.properties.into_iter().collect();
        // Keep the native blobs outside the eager tail, so their first read
        // is distinguishable from the two cold Puffin-envelope fetches.
        properties.push(("padding".to_string(), "x".repeat(128 * 1024)));
        let mut blobs = vec![(
            crate::container::BLOB_TYPE_DOCS,
            crate::container::BLOB_TAG_DOCS,
            container.docs.unwrap().bytes().unwrap().to_vec(),
        )];
        if let Some(stats) = container.stats {
            blobs.push((
                crate::container::BLOB_TYPE_STATS,
                crate::container::BLOB_TAG_STATS,
                stats.bytes().unwrap().to_vec(),
            ));
        }
        crate::container::build_container(properties, blobs)
            .unwrap()
            .into()
    }

    fn open(mode: usize, data: Bytes) -> VixDocs {
        match mode {
            0 => VixDocs::open(data),
            1 => VixDocs::open_ranged(Source::new(data)),
            _ => VixDocs::open_ranged_data_only(Source::new(data)),
        }
        .unwrap()
    }

    fn assert_denied(error: anyhow::Error) {
        assert!(
            error.chain().any(|cause| cause.is::<OwnershipDenied>()),
            "{error:#}"
        );
    }

    #[test]
    fn cached_docs_admit_whole_input_and_envelope_together_before_parse() {
        let data = fixture();
        let input = data.len();
        let metadata = crate::container::footer_memory_bound(puffin_payload(&data));
        let limit = input.max(metadata) + 1;
        assert!(limit > input && limit > metadata && limit < input + metadata);
        // Corrupt the first JSON byte without changing its advertised size.
        // A typed admission error, rather than malformed JSON, proves refusal
        // happened before the metadata parser allocated its output.
        let mut corrupt = data.to_vec();
        let payload_start = corrupt.len() - puffin::FOOTER_SIZE as usize - puffin_payload(&corrupt);
        corrupt[payload_start] = b'!';
        assert_denied(
            with_read_operation(Budget::new(limit), || VixDocs::open(corrupt.into())).unwrap_err(),
        );
        assert_denied(
            with_read_operation(Budget::new(limit), || VixDocs::open(data.clone())).unwrap_err(),
        );

        let adequate = Budget::new(64 * 1024 * 1024);
        let docs = with_read_operation(adequate.clone(), || VixDocs::open(data)).unwrap();
        assert_eq!(
            docs.eq_string_count("value", "needle", None).unwrap(),
            Some(256)
        );
        assert!(adequate.peak() > input + metadata);
    }

    #[test]
    fn ranged_docs_keep_cold_envelope_admitted_through_native_open() {
        let data = fixture();
        for data_only in [false, true] {
            let source = Source::new(data.clone());
            let dynamic: Arc<dyn VixRangeSource> = source.clone();
            let envelope = Budget::new(usize::MAX);
            with_read_operation(envelope.clone(), || {
                let memory = Arc::new(ReaderMemory::new());
                let _scope = enter_reader_memory(Arc::clone(&memory));
                let _source = memory
                    .reserve(std::mem::size_of::<VixDocs>() + dynamic.retained_bytes())
                    .unwrap();
                let _container = crate::container::parse_container_ranged_with_tail(
                    &dynamic,
                    crate::container::DEFAULT_TAIL_FETCH_BYTES,
                )
                .unwrap();
            });
            let native = Budget::new(usize::MAX);
            let container = crate::container::parse_container_ranged_with_tail(
                &dynamic,
                crate::container::DEFAULT_TAIL_FETCH_BYTES,
            )
            .unwrap();
            let blob = container.docs.unwrap();
            drop(container.pending_memory);
            with_read_operation(native.clone(), || {
                let memory = Arc::new(ReaderMemory::new());
                let _scope = enter_reader_memory(memory);
                let (_schema, _opening) = blob_arrow_schema_owned(&blob).unwrap();
            });
            let (n, m) = (envelope.peak(), native.peak());
            let limit = n.max(m) + 1;
            assert!(limit > n && limit > m && limit < n + m);
            source.native_reads.store(0, Ordering::Release);
            let error = with_read_operation(Budget::new(limit), || {
                if data_only {
                    VixDocs::open_ranged_data_only(dynamic.clone())
                } else {
                    VixDocs::open_ranged(dynamic.clone())
                }
            })
            .unwrap_err();
            assert_denied(error);
            assert_eq!(
                source.native_reads.load(Ordering::Acquire),
                0,
                "native metadata was fetched before overlapping ownership was admitted"
            );

            let docs = with_read_operation(Budget::new(64 * 1024 * 1024), || {
                if data_only {
                    VixDocs::open_ranged_data_only(dynamic)
                } else {
                    VixDocs::open_ranged(dynamic)
                }
            })
            .unwrap();
            assert_eq!(
                docs.eq_string_count("value", "needle", None).unwrap(),
                Some(256)
            );
        }
    }

    #[test]
    fn docs_cached_metadata_refusal_and_cancellation_do_not_poison_later_operations() {
        let data = fixture();
        for mode in 0..3 {
            let docs = open(mode, data.clone());
            let baseline = Budget::new(usize::MAX);
            assert_eq!(
                with_read_operation(baseline.clone(), || docs
                    .eq_string_count("missing", "needle", None))
                .unwrap(),
                None
            );
            assert_denied(
                with_read_operation(Budget::new(baseline.peak() - 1), || {
                    docs.eq_string_count("missing", "needle", None)
                })
                .unwrap_err(),
            );
            let cancelled = Budget::new(usize::MAX);
            cancelled.cancelled.store(true, Ordering::Release);
            let error = with_read_operation(cancelled, || {
                docs.eq_string_count("missing", "needle", None)
            })
            .unwrap_err();
            assert!(error.chain().any(|cause| matches!(
                cause.downcast_ref::<VixError>(),
                Some(VixError::Cancelled)
            )));

            let bound = ColumnBound {
                column: "value".to_string(),
                min: Some((BoundValue::Str("z".to_string()), true)),
                max: None,
            };
            assert_denied(
                with_read_operation(Budget::new(baseline.peak() + 1), || {
                    docs.pruned_scan_ranges_inner(None, std::slice::from_ref(&bound))
                })
                .unwrap_err()
                .into(),
            );
            assert!(docs.decoded_stats.get().is_none());
            assert_eq!(docs.pruned_scan_ranges(None, &[bound]), Some(Vec::new()));
            assert_eq!(
                docs.eq_string_count("value", "needle", None).unwrap(),
                Some(256)
            );
        }
    }

    #[test]
    fn docs_repeated_streams_release_native_scratch_instead_of_charging_chunk_history() {
        let data = fixture();
        for mode in 0..3 {
            let docs = open(mode, data.clone());
            let projection = ["_timestamp".to_string()];
            let scan = || {
                let mut rows = 0;
                docs.scan_docs(Some(&projection), None, None, &mut |batch| {
                    rows += batch.num_rows();
                    Ok(())
                })
                .unwrap();
                assert_eq!(rows, 256);
            };
            let warm = Budget::new(usize::MAX);
            with_read_operation(warm.clone(), scan);
            let repeated = Budget::new(warm.peak() + 1);
            for _ in 0..24 {
                with_read_operation(repeated.clone(), scan);
            }
            let after = Budget::new(usize::MAX);
            assert_eq!(
                with_read_operation(after.clone(), || docs
                    .eq_string_count("missing", "needle", None))
                .unwrap(),
                None
            );
            assert!(
                after.peak() < repeated.limit,
                "scan-local metadata leaked into the reader's retained ownership"
            );
        }
    }

    #[test]
    fn docs_worker_threads_use_the_callers_ownership_and_cancellation_scope() {
        let data = fixture();
        for mode in 0..3 {
            let docs = open(mode, data.clone());
            let baseline = Budget::new(usize::MAX);
            with_read_operation(baseline.clone(), || {
                docs.eq_string_count("missing", "needle", None)
            })
            .unwrap();
            assert_denied(
                with_read_operation(Budget::new(baseline.peak() + 1), || {
                    docs.eq_string_prepass("value", "absent", None, &[], 4)
                })
                .unwrap_err(),
            );
            assert_eq!(
                docs.eq_string_prepass("value", "absent", None, &[], 4)
                    .unwrap(),
                Some(Vec::new())
            );

            let projection = ["_timestamp".to_string()];
            assert_denied(
                with_read_operation(Budget::new(baseline.peak() + 1), || {
                    docs.scan_docs_ts_desc_merged_selection(
                        Some(&projection),
                        None,
                        None,
                        &[],
                        None,
                        &mut || Ok(()),
                        &mut |_| panic!("refused native metadata must not yield a batch"),
                    )
                })
                .unwrap_err(),
            );
            let mut rows = 0;
            docs.scan_docs_ts_desc_merged_selection(
                Some(&projection),
                None,
                None,
                &[],
                None,
                &mut || Ok(()),
                &mut |batch| {
                    rows += batch.num_rows();
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(rows, 256);
        }
        let docs = open(0, data);
        let operation = Budget::new(usize::MAX);
        let error = with_read_operation(operation.clone(), || {
            docs.scan_docs_ts_desc_merged_selection(
                None,
                None,
                None,
                &[],
                None,
                &mut || {
                    // Cancel after parent admission but before the worker opens.
                    operation.cancelled.store(true, Ordering::Release);
                    Ok(())
                },
                &mut |_| panic!("cancelled worker must not yield a batch"),
            )
        })
        .unwrap_err();
        assert!(
            error
                .chain()
                .any(|cause| matches!(cause.downcast_ref::<VixError>(), Some(VixError::Cancelled)))
        );
    }
}

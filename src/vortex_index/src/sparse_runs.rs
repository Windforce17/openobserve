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

//! Whole-file runs for nearly empty string columns of a passthrough write.
//!
//! A wide logs union has thousands of string columns that are non-null on
//! fewer than one row in a thousand. Written chunk by chunk, each of them
//! still costs one leaf (and one footer segment entry) per chunk, so the
//! docs footer grows with columns x chunks and every open pays for it.
//!
//! A [`SparseColumn`] instead absorbs such a column's chunks as they are
//! pushed, keeping only the positions and bytes of the non-null values. The
//! run is written once, as `Sparse(positions, values)` over a null fill (or a
//! null constant when nothing was set), so the column contributes one leaf
//! for the rows it covers. Chunks are absorbed while the column's density
//! over the rows seen so far stays below [`MAX_DENSITY_DIVISOR`]; a denser
//! chunk ends the run and takes the ordinary path.

use std::sync::Arc;

use vortex::{
    array::{
        ArrayRef, ExecutionCtx, IntoArray,
        arrays::{ConstantArray, PrimitiveArray, VarBinViewArray, varbinview::BinaryView},
        validity::Validity,
    },
    buffer::{Buffer, BufferMut, ByteBuffer},
    dtype::{DType, Nullability},
    encodings::sparse::Sparse,
    error::{VortexResult, vortex_bail},
    layout::layouts::compressed::CompressorPlugin,
    mask::AllOr,
    scalar::Scalar,
};

/// A column is sparse while fewer than one row in this many is non-null.
pub(crate) const MAX_DENSITY_DIVISOR: u64 = 1000;
/// Rows after which a column that has reached the density limit stops being
/// probed: its chunks then skip the per-chunk validity count.
const DENSE_LOCK_ROWS: u64 = 64 * 1024;
/// Value bytes plus positions one run may hold before it is written.
pub(crate) const RUN_MAX_BYTES: u64 = 1 << 20;
/// Bytes charged per recorded value besides its payload (position + offset).
const VALUE_OVERHEAD: u64 = (size_of::<u32>() + size_of::<u32>()) as u64;

/// The accumulated run of one column: `rows` rows of which `positions` hold
/// the values laid end to end in `bytes`.
#[derive(Default)]
pub(crate) struct SparseRun {
    rows: u64,
    positions: Vec<u32>,
    ends: Vec<u32>,
    bytes: Vec<u8>,
}

impl SparseRun {
    #[cfg(test)]
    pub(crate) fn rows(&self) -> u64 {
        self.rows
    }

    /// Bytes this run keeps resident (capacity, not length).
    pub(crate) fn resident_bytes(&self) -> u64 {
        (self.bytes.capacity()
            + self.positions.capacity() * size_of::<u32>()
            + self.ends.capacity() * size_of::<u32>()) as u64
    }

    /// Encode the run as one array of `dtype`: a null constant when no value
    /// was set, else `Sparse` over compressed positions and values.
    pub(crate) fn into_array(
        self,
        dtype: &DType,
        compressor: &dyn CompressorPlugin,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let rows = usize::try_from(self.rows)
            .map_err(|_| vortex::error::vortex_err!("sparse run of {} rows", self.rows))?;
        if self.positions.is_empty() {
            return Ok(ConstantArray::new(Scalar::null(dtype.clone()), rows).into_array());
        }
        let mut views = BufferMut::<BinaryView>::with_capacity(self.positions.len());
        let mut start = 0usize;
        for &end in &self.ends {
            let end = end as usize;
            // `absorb` keeps the payload within u32, so every offset fits.
            views.push(BinaryView::make_view(
                &self.bytes[start..end],
                0,
                start as u32,
            ));
            start = end;
        }
        let buffers: Arc<[ByteBuffer]> = Arc::from([ByteBuffer::from(self.bytes)]);
        let values = VarBinViewArray::try_new(
            views.freeze(),
            buffers,
            dtype.clone(),
            Validity::AllValid,
            ctx,
        )?
        .into_array();
        let positions =
            PrimitiveArray::new(Buffer::from(self.positions), Validity::NonNullable).into_array();
        let positions = compressor.compress_chunk(&positions, ctx)?;
        let values = compressor.compress_chunk(&values, ctx)?;
        Ok(
            Sparse::try_new(positions, values, rows, Scalar::null(dtype.clone()), ctx)?
                .into_array(),
        )
    }
}

/// Per-column routing state plus the open run.
#[derive(Default)]
pub(crate) struct SparseColumn {
    seen_rows: u64,
    seen_valid: u64,
    dense: bool,
    run: SparseRun,
}

impl SparseColumn {
    /// Only nullable strings: the null fill needs a nullable column, and other
    /// types have not been measured.
    pub(crate) fn supports(dtype: &DType) -> bool {
        matches!(dtype, DType::Utf8(Nullability::Nullable))
    }

    /// Whether the column is locked dense: every later chunk is refused
    /// without being inspected.
    pub(crate) fn is_dense(&self) -> bool {
        self.dense
    }
    /// Bytes the open run keeps resident.
    pub(crate) fn resident_bytes(&self) -> u64 {
        self.run.resident_bytes()
    }

    /// Whether the open run should be written before it grows further.
    pub(crate) fn is_full(&self) -> bool {
        self.run.resident_bytes() >= RUN_MAX_BYTES
    }

    /// Take the open run, if it covers any row.
    pub(crate) fn take(&mut self) -> Option<SparseRun> {
        (self.run.rows > 0).then(|| std::mem::take(&mut self.run))
    }

    /// Add `chunk` to the open run. `false` leaves the run untouched: the
    /// chunk is too dense (or the run cannot address more rows) and must take
    /// the ordinary path, after the open run has been written.
    pub(crate) fn absorb(
        &mut self,
        chunk: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        if self.dense {
            return Ok(false);
        }
        let rows = chunk.len();
        let valid = match chunk.as_constant() {
            Some(scalar) if scalar.is_null() => 0,
            Some(_) => rows,
            None => chunk.valid_count(ctx)?,
        };
        self.seen_rows += rows as u64;
        self.seen_valid += valid as u64;
        if self.seen_valid.saturating_mul(MAX_DENSITY_DIVISOR) >= self.seen_rows {
            self.dense = self.seen_rows >= DENSE_LOCK_ROWS;
            return Ok(false);
        }
        let Some(base) = u32::try_from(self.run.rows)
            .ok()
            .filter(|base| u32::try_from(rows).is_ok_and(|rows| base.checked_add(rows).is_some()))
        else {
            return Ok(false);
        };
        if valid > 0 {
            let mask = chunk.validity()?.execute_mask(rows, ctx)?;
            let values = chunk
                .filter(mask.clone())?
                .execute::<VarBinViewArray>(ctx)?;
            if values.len() != valid {
                vortex_bail!(
                    "sparse run: {valid} valid rows but {} filtered values",
                    values.len()
                );
            }
            let payload: u64 = (0..valid).map(|i| values.bytes_at(i).len() as u64).sum();
            if self.run.bytes.len() as u64 + payload > u64::from(u32::MAX) {
                return Ok(false);
            }
            self.run.positions.reserve(valid);
            self.run.ends.reserve(valid);
            match mask.indices() {
                AllOr::All => self
                    .run
                    .positions
                    .extend((0..rows as u32).map(|row| base + row)),
                AllOr::Some(indices) => self
                    .run
                    .positions
                    .extend(indices.iter().map(|&row| base + row as u32)),
                AllOr::None => vortex_bail!("sparse run: {valid} valid rows under an empty mask"),
            }
            for index in 0..valid {
                self.run
                    .bytes
                    .extend_from_slice(values.bytes_at(index).as_slice());
                self.run.ends.push(self.run.bytes.len() as u32);
            }
        }
        self.run.rows += rows as u64;
        Ok(true)
    }
}

/// Admission estimate for writing a run: its resident bytes, the copies made
/// while building views and compressing, and the per-value bookkeeping.
pub(crate) fn admission_bytes(run: &SparseRun) -> u64 {
    run.resident_bytes()
        .saturating_mul(3)
        .saturating_add(run.positions.len() as u64 * VALUE_OVERHEAD)
}

#[cfg(test)]
mod tests {
    use vortex::{
        VortexSessionDefault,
        array::{Canonical, VortexSessionExecute, arrays::ChunkedArray},
        session::VortexSession,
    };

    use super::*;

    fn dtype() -> DType {
        DType::Utf8(Nullability::Nullable)
    }

    fn chunk(rows: usize, set: &[(usize, &str)]) -> ArrayRef {
        VarBinViewArray::from_iter(
            (0..rows).map(|row| {
                set.iter()
                    .find(|(at, _)| *at == row)
                    .map(|(_, value)| *value)
            }),
            dtype(),
        )
        .into_array()
    }

    fn strings(array: ArrayRef, ctx: &mut ExecutionCtx) -> Vec<Option<String>> {
        let canonical = array.execute::<Canonical>(ctx).unwrap().into_array();
        (0..canonical.len())
            .map(|row| {
                let scalar = canonical.execute_scalar(row, ctx).unwrap();
                scalar
                    .as_utf8()
                    .value()
                    .map(|value| value.as_str().to_string())
            })
            .collect()
    }

    fn identity(chunk: &ArrayRef, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        Ok(chunk.clone())
    }

    #[test]
    fn run_spans_chunks_and_round_trips_values() {
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let long = "x".repeat(300);
        let chunks = vec![
            chunk(5000, &[(17, "first"), (4999, "")]),
            ConstantArray::new(Scalar::null(dtype()), 7000).into_array(),
            chunk(5000, &[(0, long.as_str())]),
        ];
        let mut column = SparseColumn::default();
        for part in &chunks {
            assert!(column.absorb(part, &mut ctx).unwrap());
        }
        let run = column.take().unwrap();
        assert_eq!(run.rows(), 17_000);
        assert!(column.take().is_none());
        let array = run.into_array(&dtype(), &identity, &mut ctx).unwrap();
        assert!(array.is::<Sparse>());
        let expected = ChunkedArray::try_new(chunks, dtype()).unwrap().into_array();
        assert_eq!(strings(array, &mut ctx), strings(expected, &mut ctx));
    }

    #[test]
    fn empty_run_is_a_null_constant() {
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let mut column = SparseColumn::default();
        assert!(column.absorb(&chunk(10, &[]), &mut ctx).unwrap());
        let array = column
            .take()
            .unwrap()
            .into_array(&dtype(), &identity, &mut ctx)
            .unwrap();
        assert_eq!(array.len(), 10);
        assert!(array.as_constant().is_some_and(|scalar| scalar.is_null()));
    }

    #[test]
    fn density_limit_is_strict_and_cumulative() {
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        // 1 in 1000 is not below the limit; 1 in 1001 is
        let mut column = SparseColumn::default();
        assert!(!column.absorb(&chunk(1000, &[(3, "v")]), &mut ctx).unwrap());
        let mut column = SparseColumn::default();
        assert!(column.absorb(&chunk(1001, &[(3, "v")]), &mut ctx).unwrap());
        // a burst is absorbed while the column stays sparse over all rows seen
        let mut column = SparseColumn::default();
        assert!(column.absorb(&chunk(20_000, &[]), &mut ctx).unwrap());
        assert!(
            column
                .absorb(&chunk(10, &[(0, "a"), (1, "b"), (2, "c")]), &mut ctx)
                .unwrap()
        );
        // and refused once it does not, without touching the open run
        let dense: Vec<(usize, &str)> = (0..100).map(|row| (row, "d")).collect();
        assert!(!column.absorb(&chunk(100, &dense), &mut ctx).unwrap());
        assert_eq!(column.take().unwrap().rows(), 20_010);
    }

    #[test]
    fn dense_columns_stop_being_probed() {
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let dense: Vec<(usize, &str)> = (0..70_000).step_by(2).map(|row| (row, "d")).collect();
        let mut column = SparseColumn::default();
        assert!(!column.absorb(&chunk(70_000, &dense), &mut ctx).unwrap());
        // an all-null chunk would otherwise be absorbed
        assert!(!column.absorb(&chunk(10, &[]), &mut ctx).unwrap());
        assert!(column.take().is_none());
    }

    #[test]
    fn only_nullable_strings_are_supported() {
        assert!(SparseColumn::supports(&dtype()));
        assert!(!SparseColumn::supports(&DType::Utf8(
            Nullability::NonNullable
        )));
        assert!(!SparseColumn::supports(&DType::Binary(
            Nullability::Nullable
        )));
    }
}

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

//! Block-granular probes of one sidecar's per-file bloom blob ([`crate::bloom`]).
//!
//! The group `.bf` transposes an hour's per-file blooms so a needle lookup
//! reads one block row per group. Files the assembler has not stamped yet
//! (`bloom_ver = 0`: the open hour, fresh merge outputs, late stragglers)
//! carry the very same SBBF blocks inside their own `.vxi` sidecar.
//! [`FileBloomProbe`] reads them there: the sidecar footer, the blob's
//! section headers (never a body byte), and then exactly the addressed
//! 32-byte blocks of a probe — one batched fetch per file and value set.
//! A caller that probes the same sidecar again and again can keep the section
//! bodies instead ([`SectionBodies`]): the first probe of a section then reads
//! its whole body in one range and hands it over, and later probes of that
//! section read nothing ([`FileBloomProbe::probe_with`]).
//!
//! Verdicts mirror the pruner's `.bf` path. A per-field section answers
//! directly unless the field is `partial` in this file (its value set is
//! knowingly incomplete — a miss would be a wrong drop). The composite
//! section answers only when every guard probe of the field hits (the writer
//! emits guards for fields it covered completely; see
//! [`crate::bloom::COMPOSITE_GUARD_PROBES`]). Everything else is "no
//! information", which callers must treat as keep.

use std::{collections::HashSet, ops::Range, sync::Arc};

use bytes::Bytes;

use crate::{
    bloom::{
        COMPOSITE_BLOOM_FIELD, COMPOSITE_GUARD_PROBES, FILE_BLOOM_ALGO_SBBF_GXHASH,
        FILE_BLOOM_MAGIC, FILE_BLOOM_VERSION, composite_guard_key, composite_value_key,
    },
    container::{
        BlobHandle, FieldEntry, PROP_BLOOM_SECTIONS, PROP_COLUMNS_COMPLETE, PROP_FIELDS,
        PROP_LAYOUT_GEN, PROP_PARTIAL_FIELDS, parse_container_ranged,
        require_supported_index_format,
    },
    error::{Result, VixError},
    sbbf::{BLOCK_BYTES, block_index, check_block, hash_value},
    source::{VixRangeSource, block_fetch, block_fetch_many, compact_bytes},
};

/// Bytes fetched per header window while walking the blob's section table.
/// Section headers are a few dozen bytes; one window normally covers the
/// blob head and every header of a one- or two-section blob.
const HEADER_WINDOW: u64 = 4096;

/// One field section of the blob: header parsed, body left on the object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileBloomSection {
    pub field: String,
    pub num_blocks: u32,
    /// Distinct values inserted (informational).
    pub n_items: u32,
    /// The SBBF body, relative to the blob start (`num_blocks × 32` bytes).
    body: Range<u64>,
}

/// The section bodies a caller keeps in memory between the probes of ONE
/// sidecar ([`FileBloomProbe::probe_with`]). The view itself keeps none.
pub trait SectionBodies {
    /// The body of the section at `index` of [`FileBloomProbe::sections`],
    /// when the caller holds it.
    fn held(&self, index: usize) -> Option<Bytes>;

    /// Whether a section body of `bytes` that is not in memory is to be read
    /// whole, in one range, instead of the blocks the probe addresses. Asked
    /// only when a read is needed.
    fn load(&self, bytes: usize) -> bool;
}

/// Holds nothing and loads nothing: every probe reads the blocks it
/// addresses.
struct NoBodies;

impl SectionBodies for NoBodies {
    fn held(&self, _index: usize) -> Option<Bytes> {
        None
    }

    fn load(&self, _bytes: usize) -> bool {
        false
    }
}

/// How a probe obtained the blocks it checked ([`FileBloomProbe::probe_with`]).
#[derive(Debug)]
pub enum ProbeRead {
    /// No block was needed: an empty value list, or no usable filter.
    None,
    /// Answered without a read: from a held section body, or from a blob the
    /// view already has in memory.
    Memory,
    /// The section body was read whole, in one range, and the answer taken
    /// from it. `body` owns exactly the section's `num_blocks × 32` bytes
    /// (nothing of a larger fetch buffer stays alive behind it); `section`
    /// is its position in [`FileBloomProbe::sections`].
    Loaded { section: usize, body: Bytes },
    /// The addressed blocks were read.
    Blocks,
    /// Reading the section body failed with this error; the addressed blocks
    /// were then read instead and the answer is theirs.
    LoadFailed(VixError),
}

/// Header-only view of a sidecar's per-file bloom blob, ready to answer
/// value probes with one batched block fetch each — plus the sidecar's
/// field-presence declaration, so a probe over a sidecar WITHOUT a bloom
/// blob still answers "does this file have field f at all?".
pub struct FileBloomProbe {
    /// `None`: the sidecar carries no bloom blob (files written before the
    /// per-file bloom capability) — every value probe is "no info".
    blob: Option<BlobHandle>,
    sections: Vec<FileBloomSection>,
    /// Fields whose value terms are incomplete in this file: their per-field
    /// section (if any) must not be trusted, and the writer never claims
    /// composite coverage for them.
    partial_fields: HashSet<String>,
    /// The sidecar's parsed `fields` table (DESIGN-COLD-MISS §2 S5: stage 1b
    /// drops a field absent here before any blob read).
    field_entries: Vec<FieldEntry>,
    /// The data object's `columns_complete` license as stamped on the
    /// sidecar: only then is `field_entries` the file's AUTHORITATIVE column
    /// set (an unlicensed file may hold a field in `_source` that never
    /// became a column). Absent on sidecars written before the stamp.
    columns_complete: bool,
    /// The sidecar `layout_gen` property (`0` when absent) — see
    /// [`crate::VixReader::layout_gen`].
    layout_gen: u32,
}

impl std::fmt::Debug for FileBloomProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileBloomProbe")
            .field("blob_len", &self.blob.as_ref().map(BlobHandle::len))
            .field("sections", &self.sections)
            .field("partial_fields", &self.partial_fields)
            .field("columns_complete", &self.columns_complete)
            .field("layout_gen", &self.layout_gen)
            .finish()
    }
}

impl FileBloomProbe {
    /// Open the sidecar footer and resolve the bloom blob's section table
    /// (empty, with [`Self::has_blob`] false, when the sidecar carries no
    /// bloom blob — the `fields` table still answers presence). Blocking
    /// work (ranged fetches through [`block_fetch`]): call from a blocking
    /// thread.
    pub fn open_sidecar(source: Arc<dyn VixRangeSource>) -> Result<Self> {
        let container = parse_container_ranged(&source)?;
        require_supported_index_format(&container.properties)?;
        let partial_fields: HashSet<String> = match container.properties.get(PROP_PARTIAL_FIELDS) {
            Some(raw) => serde_json::from_str(raw).map_err(|e| {
                VixError::Malformed(format!("invalid {PROP_PARTIAL_FIELDS} property: {e}"))
            })?,
            None => HashSet::new(),
        };
        // DESIGN-COLD-MISS §2 S5/B2: the `fields` table is the file's
        // field-presence declaration — stage 1b drops a field absent here
        // without any blob read (when the license below holds).
        // A blob-only sidecar keeps the table in its metadata blob alone.
        let field_entries: Vec<FieldEntry> = match container.properties.get(PROP_FIELDS) {
            Some(raw) => serde_json::from_str(raw)?,
            None => container
                .meta
                .as_ref()
                .map(crate::sidecar_meta::SidecarMeta::read)
                .transpose()?
                .flatten()
                .ok_or_else(|| {
                    VixError::Malformed(format!(
                        "index sidecar has neither the {PROP_FIELDS:?} property nor a metadata \
                         blob this reader can read"
                    ))
                })?
                .field_entries(),
        };
        let columns_complete = container
            .properties
            .get(PROP_COLUMNS_COMPLETE)
            .is_some_and(|raw| raw == "true");
        let layout_gen = container
            .properties
            .get(PROP_LAYOUT_GEN)
            .and_then(|raw| raw.parse().ok())
            .unwrap_or(0);
        let Some(blob) = container.bloom else {
            return Ok(Self {
                blob: None,
                sections: Vec::new(),
                partial_fields,
                field_entries,
                columns_complete,
                layout_gen,
            });
        };
        // DESIGN-COLD-MISS §2 S4: prefer the footer's section table when the
        // writer stamped it; otherwise walk the blob's section headers
        // (pre-property sidecars).
        let sections = match container.properties.get(PROP_BLOOM_SECTIONS) {
            Some(raw) => parse_section_property(raw, blob.len())?,
            None => parse_sections(&blob)?,
        };
        Ok(Self {
            blob: Some(blob),
            sections,
            partial_fields,
            field_entries,
            columns_complete,
            layout_gen,
        })
    }

    /// Whether the sidecar carries a per-file bloom blob at all.
    pub fn has_blob(&self) -> bool {
        self.blob.is_some()
    }

    /// Whether [`Self::field_entries`] is the file's AUTHORITATIVE column
    /// set (the data object's `columns_complete` license, stamped on the
    /// sidecar). Without it a field missing from the table is "no info".
    pub fn columns_complete(&self) -> bool {
        self.columns_complete
    }

    /// B2 stage 1b: `Some(false)` when the file PROVABLY lacks `field`
    /// (licensed column set, field not in it) — a predicate on it matches no
    /// row; `Some(true)` when present; `None` when the table is not
    /// authoritative.
    pub fn has_field(&self, field: &str) -> Option<bool> {
        if !self.columns_complete {
            return None;
        }
        Some(self.field_entries.iter().any(|entry| entry.name == field))
    }

    /// Fields whose value terms are incomplete in this file: their per-field
    /// section (if any) must not be trusted.
    pub fn partial_fields(&self) -> &HashSet<String> {
        &self.partial_fields
    }

    /// The sidecar's `fields` table — every docs column of this file
    /// (DESIGN-COLD-MISS §2 S5).
    pub fn field_entries(&self) -> &[FieldEntry] {
        &self.field_entries
    }

    /// The sidecar `layout_gen` property (`0` when absent) — see
    /// [`crate::VixReader::layout_gen`].
    pub fn layout_gen(&self) -> u32 {
        self.layout_gen
    }

    /// The term fields this sidecar marks with a per-field SBBF section
    /// (`"bf"`, DESIGN-COLD-MISS §2 S5).
    pub fn bloomed_fields(&self) -> impl Iterator<Item = &str> + '_ {
        self.field_entries
            .iter()
            .filter(|entry| entry.types.is_bloomed())
            .map(|entry| entry.name.as_str())
    }

    /// The WHOLE bloom blob in ONE ranged read (`None` when the sidecar
    /// carries no bloom blob). Consumers that need every section body — the
    /// `.bf` assembler's per-file load — use this instead of one read per
    /// section.
    pub fn read_file_blooms(&self) -> Result<Option<Vec<crate::bloom::FileBloom>>> {
        let Some(blob) = &self.blob else {
            return Ok(None);
        };
        let bytes = blob.bytes()?;
        Ok(Some(crate::bloom::parse_file_blooms(&bytes)?))
    }

    /// Section table in blob order.
    pub fn sections(&self) -> &[FileBloomSection] {
        &self.sections
    }

    /// Heap bytes retained by this view (for caches that account by size):
    /// the section table plus whatever the blob handle pins — an in-memory
    /// blob slice, or the eager-tail copy a boundary-crossing blob keeps.
    pub fn retained_bytes(&self) -> usize {
        let handle = match &self.blob {
            Some(BlobHandle::Mem(bytes)) => bytes.len(),
            Some(BlobHandle::Ranged(ranged)) => ranged.source.retained_bytes(),
            None => 0,
        };
        std::mem::size_of::<Self>()
            + handle
            + self
                .sections
                .iter()
                .map(|s| s.field.capacity() + std::mem::size_of::<FileBloomSection>())
                .sum::<usize>()
            + self
                .partial_fields
                .iter()
                .map(|f| f.capacity() + std::mem::size_of::<String>())
                .sum::<usize>()
            + self
                .field_entries
                .iter()
                .map(|entry| entry.name.capacity() + std::mem::size_of::<FieldEntry>())
                .sum::<usize>()
    }

    /// Position of the authoritative per-field section of `field`, if any.
    fn per_field_section(&self, field: &str) -> Option<usize> {
        if self.partial_fields.contains(field) {
            return None;
        }
        self.sections.iter().position(|s| s.field == field)
    }

    /// Probe `values` of `field`.
    ///
    /// `Ok(Some(hits))` — one "maybe" verdict per value from an authoritative
    /// filter: the field's own section, or (when `composite_fallback` allows
    /// it) the composite section with all of the field's guard probes
    /// hitting. `Ok(None)` — the file carries no usable filter for the field;
    /// the caller must keep it. At most one batched block fetch.
    pub fn probe(
        &self,
        field: &str,
        values: &[&[u8]],
        composite_fallback: bool,
    ) -> Result<Option<Vec<bool>>> {
        self.probe_with(field, values, composite_fallback, &NoBodies)
            .map(|(hits, _)| hits)
    }

    /// [`Self::probe`] with the same verdicts, answered from the section body
    /// `bodies` holds when it holds one, and reporting how the blocks were
    /// obtained. For a section that is not in memory, [`SectionBodies::load`]
    /// decides whether its whole body is read in ONE range instead of the
    /// addressed blocks; the body then comes back in [`ProbeRead::Loaded`]
    /// for the caller to keep. A body read that fails is not the probe's
    /// failure: the addressed blocks are read as if `load` had declined
    /// ([`ProbeRead::LoadFailed`]). Cancellation ends the probe either way.
    pub fn probe_with(
        &self,
        field: &str,
        values: &[&[u8]],
        composite_fallback: bool,
        bodies: &dyn SectionBodies,
    ) -> Result<(Option<Vec<bool>>, ProbeRead)> {
        if values.is_empty() {
            return Ok((Some(Vec::new()), ProbeRead::None));
        }
        if let Some(section) = self.per_field_section(field) {
            let hashes: Vec<u64> = values.iter().map(|v| hash_value(v)).collect();
            let (hits, read) = self.check_blocks(section, &hashes, bodies)?;
            return Ok((Some(hits), read));
        }
        if !composite_fallback {
            return Ok((None, ProbeRead::None));
        }
        let Some(composite) = self
            .sections
            .iter()
            .position(|s| s.field == COMPOSITE_BLOOM_FIELD)
        else {
            return Ok((None, ProbeRead::None));
        };
        let mut buf = Vec::new();
        let mut hashes: Vec<u64> =
            Vec::with_capacity(COMPOSITE_GUARD_PROBES as usize + values.len());
        for probe in 0..COMPOSITE_GUARD_PROBES {
            let Some(key) = composite_guard_key(field, probe, &mut buf) else {
                // field name overflows the key prefix: never covered
                return Ok((None, ProbeRead::None));
            };
            hashes.push(hash_value(key));
        }
        for value in values {
            let Some(key) = composite_value_key(field, value, &mut buf) else {
                return Ok((None, ProbeRead::None));
            };
            hashes.push(hash_value(key));
        }
        let (mut hits, read) = self.check_blocks(composite, &hashes, bodies)?;
        let values_hits = hits.split_off(COMPOSITE_GUARD_PROBES as usize);
        if !hits.iter().all(|guard| *guard) {
            // the composite does not claim this field for this file
            return Ok((None, read));
        }
        Ok((Some(values_hits), read))
    }

    /// The SBBF point check of every hash against the section at `index`:
    /// from the body `bodies` holds, else from the body read whole when
    /// `bodies` asks for that, else from one batched fetch of the addressed
    /// blocks.
    fn check_blocks(
        &self,
        index: usize,
        hashes: &[u64],
        bodies: &dyn SectionBodies,
    ) -> Result<(Vec<bool>, ProbeRead)> {
        let section = &self.sections[index];
        let Some(blob) = &self.blob else {
            return Err(VixError::Malformed(
                "bloom block probe on a sidecar without a bloom blob".to_string(),
            ));
        };
        let body_len = section.body.end - section.body.start;
        // A held body of another length is not this section's: read instead.
        if let Some(body) = bodies
            .held(index)
            .filter(|body| body.len() as u64 == body_len)
        {
            return Ok((
                check_body(&body, section.num_blocks, hashes),
                ProbeRead::Memory,
            ));
        }
        // A body the view already has in memory (an in-memory blob, the
        // eager-tail copy of a boundary-crossing one) is never read again.
        let in_memory = match blob {
            BlobHandle::Mem(_) => true,
            BlobHandle::Ranged(ranged) => ranged
                .source
                .resident(
                    ranged.range.start + section.body.start..ranged.range.start + section.body.end,
                )
                .is_some(),
        };
        let mut load_error = None;
        if !in_memory && bodies.load(body_len as usize) {
            match read(blob, section.body.clone()) {
                Ok(bytes) => {
                    // The fetch may hand out a slice of a larger buffer.
                    let body = compact_bytes(bytes);
                    let hits = check_body(&body, section.num_blocks, hashes);
                    return Ok((
                        hits,
                        ProbeRead::Loaded {
                            section: index,
                            body,
                        },
                    ));
                }
                Err(VixError::Cancelled) => return Err(VixError::Cancelled),
                Err(error) => load_error = Some(error),
            }
        }
        let ranges: Vec<Range<u64>> = hashes
            .iter()
            .map(|hash| {
                let start = section.body.start
                    + u64::from(block_index(*hash, section.num_blocks)) * BLOCK_BYTES as u64;
                start..start + BLOCK_BYTES as u64
            })
            .collect();
        let blocks = read_many(blob, ranges)?;
        let hits = blocks
            .iter()
            .zip(hashes)
            .map(|(bytes, hash)| {
                let block: &[u8; BLOCK_BYTES] = bytes[..]
                    .try_into()
                    .expect("fetched exactly one SBBF block");
                check_block(block, *hash)
            })
            .collect();
        let read = match load_error {
            Some(error) => ProbeRead::LoadFailed(error),
            None if in_memory => ProbeRead::Memory,
            None => ProbeRead::Blocks,
        };
        Ok((hits, read))
    }
}

/// The SBBF point check of every hash against a whole section body
/// (`num_blocks × 32` bytes; the callers checked the length).
fn check_body(body: &[u8], num_blocks: u32, hashes: &[u64]) -> Vec<bool> {
    hashes
        .iter()
        .map(|hash| {
            let start = block_index(*hash, num_blocks) as usize * BLOCK_BYTES;
            let block: &[u8; BLOCK_BYTES] = body[start..start + BLOCK_BYTES]
                .try_into()
                .expect("one SBBF block of the section body");
            check_block(block, *hash)
        })
        .collect()
}

/// Bytes `range` of the blob (blob-relative).
fn read(blob: &BlobHandle, range: Range<u64>) -> Result<Bytes> {
    match blob {
        BlobHandle::Mem(bytes) => Ok(bytes.slice(range.start as usize..range.end as usize)),
        BlobHandle::Ranged(ranged) => block_fetch(
            ranged.source.as_ref(),
            ranged.range.start + range.start..ranged.range.start + range.end,
        ),
    }
}

/// Several blob-relative ranges in one round trip where the source batches.
fn read_many(blob: &BlobHandle, ranges: Vec<Range<u64>>) -> Result<Vec<Bytes>> {
    match blob {
        BlobHandle::Mem(bytes) => Ok(ranges
            .into_iter()
            .map(|r| bytes.slice(r.start as usize..r.end as usize))
            .collect()),
        BlobHandle::Ranged(ranged) => block_fetch_many(
            ranged.source.as_ref(),
            ranges
                .into_iter()
                .map(|r| ranged.range.start + r.start..ranged.range.start + r.end)
                .collect(),
        ),
    }
}

/// DESIGN-COLD-MISS §2 S4: build the section table from the
/// `bloom_sections_v1` footer property — `[name, body_offset_in_blob,
/// num_blocks, n_items]` per section, in blob order. Validated against the
/// blob length so a corrupt property fails the open rather than producing a
/// block range past the blob.
fn parse_section_property(raw: &str, blob_len: u64) -> Result<Vec<FileBloomSection>> {
    let malformed = |msg: String| VixError::Malformed(format!("bloom_sections_v1: {msg}"));
    let entries: Vec<(String, u64, u32, u32)> =
        serde_json::from_str(raw).map_err(|e| malformed(format!("not a section table: {e}")))?;
    let mut sections = Vec::with_capacity(entries.len());
    for (field, offset, num_blocks, n_items) in entries {
        if num_blocks == 0 {
            return Err(malformed(format!("zero num_blocks for field {field:?}")));
        }
        let end = offset
            .checked_add(u64::from(num_blocks) * BLOCK_BYTES as u64)
            .ok_or_else(|| malformed(format!("body range overflow for field {field:?}")))?;
        if end > blob_len {
            return Err(malformed(format!(
                "body range {offset}..{end} of field {field:?} exceeds the blob ({blob_len} bytes)"
            )));
        }
        sections.push(FileBloomSection {
            field,
            num_blocks,
            n_items,
            body: offset..end,
        });
    }
    Ok(sections)
}

/// Walk the section headers of the blob (same layout as
/// [`crate::bloom::parse_file_blooms`]), fetching header windows on demand and
/// skipping every body.
fn parse_sections(blob: &BlobHandle) -> Result<Vec<FileBloomSection>> {
    let malformed = |msg: &str| VixError::Malformed(format!("bloom blob: {msg}"));
    let len = blob.len();
    let mut cursor = HeaderCursor::new(blob)?;
    let mut pos = 0u64;
    if cursor.take(pos, 4)? != FILE_BLOOM_MAGIC {
        return Err(malformed("bad magic"));
    }
    pos += 4;
    let version = cursor.take(pos, 1)?[0];
    if version != FILE_BLOOM_VERSION {
        return Err(malformed(&format!("unsupported version {version}")));
    }
    pos += 1;
    let field_count = u32::from_le_bytes(cursor.take(pos, 4)?.try_into().unwrap()) as u64;
    pos += 4;
    // `field_count` is file data: bound it by what the remaining bytes can
    // hold before sizing anything from it.
    const MIN_FIELD_BYTES: u64 = 2 + 1 + 4 + 4 + BLOCK_BYTES as u64;
    let max_fields = (len - pos) / MIN_FIELD_BYTES;
    if field_count > max_fields {
        return Err(malformed(&format!(
            "field_count {field_count} exceeds the {max_fields} fields the remaining {} bytes can hold",
            len - pos
        )));
    }
    let mut sections = Vec::with_capacity(field_count as usize);
    for _ in 0..field_count {
        let name_len = u16::from_le_bytes(cursor.take(pos, 2)?.try_into().unwrap()) as usize;
        pos += 2;
        let field = std::str::from_utf8(cursor.take(pos, name_len)?)
            .map_err(|_| malformed("field name not utf-8"))?
            .to_string();
        pos += name_len as u64;
        let algo = cursor.take(pos, 1)?[0];
        if algo != FILE_BLOOM_ALGO_SBBF_GXHASH {
            return Err(malformed(&format!("unsupported algo {algo}")));
        }
        pos += 1;
        let num_blocks = u32::from_le_bytes(cursor.take(pos, 4)?.try_into().unwrap());
        if num_blocks == 0 {
            return Err(malformed("zero num_blocks"));
        }
        pos += 4;
        let n_items = u32::from_le_bytes(cursor.take(pos, 4)?.try_into().unwrap());
        pos += 4;
        let body_end = pos
            .checked_add(u64::from(num_blocks) * BLOCK_BYTES as u64)
            .filter(|end| *end <= len)
            .ok_or_else(|| malformed("truncated"))?;
        sections.push(FileBloomSection {
            field,
            num_blocks,
            n_items,
            body: pos..body_end,
        });
        pos = body_end;
    }
    if pos != len {
        return Err(malformed("trailing bytes"));
    }
    Ok(sections)
}

/// Sliding header window over the blob: bodies are skipped by arithmetic,
/// only the bytes a header needs are fetched.
struct HeaderCursor<'a> {
    blob: &'a BlobHandle,
    len: u64,
    window_start: u64,
    window: Bytes,
}

impl<'a> HeaderCursor<'a> {
    fn new(blob: &'a BlobHandle) -> Result<Self> {
        let len = blob.len();
        let window = read(blob, 0..len.min(HEADER_WINDOW))?;
        Ok(Self {
            blob,
            len,
            window_start: 0,
            window,
        })
    }

    /// Bytes `[pos, pos + n)`, refetching a window when the current one does
    /// not cover them.
    fn take(&mut self, pos: u64, n: usize) -> Result<&[u8]> {
        let end = pos
            .checked_add(n as u64)
            .filter(|end| *end <= self.len)
            .ok_or_else(|| VixError::Malformed("bloom blob: truncated".to_string()))?;
        let window_end = self.window_start + self.window.len() as u64;
        if pos < self.window_start || end > window_end {
            let fetch_end = pos
                .saturating_add((n as u64).max(HEADER_WINDOW))
                .min(self.len);
            self.window = read(self.blob, pos..fetch_end)?;
            self.window_start = pos;
        }
        let start = (pos - self.window_start) as usize;
        Ok(&self.window[start..start + n])
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use arrow::{
        array::{Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use futures::{FutureExt, future::BoxFuture};
    use parking_lot::Mutex;

    use super::*;
    use crate::{
        BytesRangeSource, VixWriter, VixWriterOptions,
        bloom::{FileBloom, parse_file_blooms, serialize_file_blooms},
        sbbf::Sbbf,
        source::RangedBlob,
    };

    /// A real `.vix` pair whose sidecar carries a per-file bloom blob with
    /// `trace_id` demoted to bloom-only (the prod shape) and `svc` as a
    /// term field.
    fn build_pair(trace_ids: &[&str]) -> (Vec<u8>, Vec<u8>) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("trace_id", DataType::Utf8, true),
            Field::new("svc", DataType::Utf8, true),
        ]));
        let n = trace_ids.len();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..n as i64).map(|i| 1_000 + i),
                )),
                Arc::new(StringArray::from(trace_ids.to_vec())),
                Arc::new(StringArray::from(vec!["api"; n])),
            ],
        )
        .unwrap();
        let source = StringArray::from_iter_values(
            trace_ids
                .iter()
                .map(|v| format!("{{\"trace_id\":\"{v}\",\"svc\":\"api\"}}")),
        );
        let opts = VixWriterOptions {
            bloom_only_field_names: vec!["trace_id".to_string()],
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        writer
            .push_batch_with_source(&batch, &source, None)
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        (data, index.expect("indexed build emits a sidecar"))
    }

    fn sidecar_source(index: Vec<u8>) -> Arc<dyn VixRangeSource> {
        BytesRangeSource::new("sidecar", Bytes::from(index))
    }

    #[test]
    fn probe_matches_whole_blob_verdicts_over_a_real_sidecar() {
        let ids: Vec<String> = (0..2_000).map(|i| format!("trace-{i:05}")).collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let (_, index) = build_pair(&refs);
        let probe = FileBloomProbe::open_sidecar(sidecar_source(index.clone())).unwrap();
        assert!(probe.has_blob(), "bloom blob present");
        assert!(
            probe
                .sections()
                .iter()
                .any(|s| s.field == COMPOSITE_BLOOM_FIELD),
            "prod shape: bloom-only values land in the composite section, got {:?}",
            probe.sections()
        );

        // every inserted value is a hit through the composite fallback
        let present: Vec<&[u8]> = refs.iter().take(64).map(|s| s.as_bytes()).collect();
        let hits = probe.probe("trace_id", &present, true).unwrap().unwrap();
        assert!(hits.iter().all(|h| *h), "inserted values must never miss");

        // absent values: mostly misses, never more than the FPP allows
        let absent: Vec<String> = (0..1_000).map(|i| format!("absent-{i:05}")).collect();
        let absent_refs: Vec<&[u8]> = absent.iter().map(|s| s.as_bytes()).collect();
        let hits = probe
            .probe("trace_id", &absent_refs, true)
            .unwrap()
            .unwrap();
        let false_positives = hits.iter().filter(|h| **h).count();
        assert!(
            false_positives < 20,
            "{false_positives} false positives of 1,000"
        );

        // the composite is off-limits when policy forbids the fallback and
        // there is no per-field section
        assert_eq!(probe.probe("trace_id", &present, false).unwrap(), None);
        // a field the writer never covered (no guards) reads as no info
        assert_eq!(probe.probe("no_such_field", &present, true).unwrap(), None);
    }

    #[test]
    fn ranged_header_walk_matches_the_in_memory_parser() {
        // several sections with names longer than one header window forces
        // the cursor to refetch across section boundaries
        let mut blooms = Vec::new();
        for i in 0..5u32 {
            let mut sbbf = Sbbf::new_with_num_blocks(1 << (4 + i));
            for v in 0..(64 << i) {
                sbbf.insert(format!("v{i}-{v}").as_bytes());
            }
            blooms.push(FileBloom {
                field: format!("field-{}-{}", i, "x".repeat(HEADER_WINDOW as usize / 2)),
                num_blocks: 1 << (4 + i),
                n_items: 64 << i,
                bytes: sbbf.to_bytes(),
            });
        }
        let blob = serialize_file_blooms(&blooms).unwrap();
        let expected = parse_file_blooms(&blob).unwrap();
        // embed the blob at an offset inside a larger object to exercise the
        // absolute/relative range mapping
        let mut object = vec![0xAAu8; 777];
        object.extend_from_slice(&blob);
        object.extend_from_slice(&[0x55u8; 333]);
        let source = BytesRangeSource::new("object", Bytes::from(object));
        let handle = BlobHandle::Ranged(RangedBlob::new(source, 777..777 + blob.len() as u64));
        let sections = parse_sections(&handle).unwrap();
        assert_eq!(sections.len(), expected.len());
        for (section, bloom) in sections.iter().zip(&expected) {
            assert_eq!(section.field, bloom.field);
            assert_eq!(section.num_blocks, bloom.num_blocks);
            assert_eq!(section.n_items, bloom.n_items);
            assert_eq!(
                (section.body.end - section.body.start) as usize,
                bloom.bytes.len()
            );
        }
        // block reads through the ranged handle agree with the whole-blob probe
        let probe = FileBloomProbe {
            blob: Some(handle),
            sections,
            partial_fields: HashSet::new(),
            field_entries: Vec::new(),
            columns_complete: false,
            layout_gen: 0,
        };
        for (i, bloom) in expected.iter().enumerate() {
            let value = format!("v{i}-7");
            let hits = probe
                .probe(&bloom.field, &[value.as_bytes()], false)
                .unwrap()
                .unwrap();
            assert_eq!(hits, vec![true], "inserted value of section {i}");
            let absent = format!("absent-{i}");
            let hash = hash_value(absent.as_bytes());
            let bi = block_index(hash, bloom.num_blocks) as usize;
            let block: &[u8; BLOCK_BYTES] = bloom.bytes[bi * BLOCK_BYTES..(bi + 1) * BLOCK_BYTES]
                .try_into()
                .unwrap();
            let oracle = check_block(block, hash);
            let hits = probe
                .probe(&bloom.field, &[absent.as_bytes()], false)
                .unwrap()
                .unwrap();
            assert_eq!(
                hits,
                vec![oracle],
                "section {i} disagrees with the whole-blob check"
            );
        }
    }

    #[test]
    fn partial_field_section_is_not_trusted() {
        let ids: Vec<String> = (0..256).map(|i| format!("trace-{i:04}")).collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let (_, index) = build_pair(&refs);
        let probe = FileBloomProbe::open_sidecar(sidecar_source(index)).unwrap();
        assert!(probe.has_blob());
        let composite = probe
            .sections()
            .iter()
            .find(|s| s.field == COMPOSITE_BLOOM_FIELD)
            .unwrap()
            .clone();
        // a synthetic per-field section for a field flagged partial: the
        // probe must ignore it (and fall through to composite policy)
        let mut sections = probe.sections().to_vec();
        sections.push(FileBloomSection {
            field: "partial".to_string(),
            num_blocks: composite.num_blocks,
            n_items: composite.n_items,
            body: composite.body.clone(),
        });
        let untrusted = FileBloomProbe {
            blob: probe.blob,
            sections,
            partial_fields: HashSet::from(["partial".to_string()]),
            field_entries: Vec::new(),
            columns_complete: false,
            layout_gen: 0,
        };
        assert_eq!(
            untrusted.probe("partial", &[b"anything"], false).unwrap(),
            None
        );
        // not partial: the same section answers
        let trusted = FileBloomProbe {
            partial_fields: HashSet::new(),
            ..untrusted
        };
        assert!(
            trusted
                .probe("partial", &[b"anything"], false)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn sidecar_without_bloom_blob_reads_as_none() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("svc", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1_000, 1_001])),
                Arc::new(StringArray::from(vec!["api", "web"])),
            ],
        )
        .unwrap();
        let source = StringArray::from_iter_values(
            ["api", "web"]
                .iter()
                .map(|v| format!("{{\"svc\":\"{v}\"}}")),
        );
        let opts = VixWriterOptions {
            bloom_field_names: Vec::new(),
            bloom_only_field_names: Vec::new(),
            bloom_composite: false,
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        writer
            .push_batch_with_source(&batch, &source, None)
            .unwrap();
        let (_, index) = writer.finish().unwrap();
        let index = index.expect("sidecar");
        let probe = FileBloomProbe::open_sidecar(sidecar_source(index)).unwrap();
        assert!(!probe.has_blob());
        // no blob: every value probe is "no info" ...
        let values: [&[u8]; 1] = [b"x"];
        assert_eq!(probe.probe("svc", &values, true).unwrap(), None);
        assert_eq!(probe.read_file_blooms().unwrap(), None);
        // ... while the `fields` table still answers presence (the default
        // writer options carry no columns_complete license: no info)
        assert!(probe.field_entries().iter().any(|e| e.name == "svc"));
        assert_eq!(probe.has_field("svc"), None);
        assert_eq!(probe.has_field("nope"), None);
    }

    /// A source that holds nothing a probe could use without a read
    /// (`resident` stays `None`) and counts the reads that reach it. Like a
    /// fetch layer, it hands out slices of one larger buffer.
    struct CountingSource {
        data: Bytes,
        reads: AtomicUsize,
        bytes: AtomicUsize,
        /// Reads longer than this fail.
        fail_over: AtomicUsize,
    }

    impl CountingSource {
        fn reads(&self) -> (usize, usize) {
            (
                self.reads.load(Ordering::SeqCst),
                self.bytes.load(Ordering::SeqCst),
            )
        }
    }

    impl VixRangeSource for CountingSource {
        fn len(&self) -> u64 {
            self.data.len() as u64
        }

        fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            let len = (range.end - range.start) as usize;
            let result = if len > self.fail_over.load(Ordering::SeqCst) {
                Err(anyhow::anyhow!("injected failure of a {len}-byte read"))
            } else {
                self.reads.fetch_add(1, Ordering::SeqCst);
                self.bytes.fetch_add(len, Ordering::SeqCst);
                Ok(self.data.slice(range.start as usize..range.end as usize))
            };
            futures::future::ready(result).boxed()
        }
    }

    /// A view of the bloom blob of `blooms` behind a ranged handle on a
    /// counting source, at an offset inside a larger object. The counters
    /// start after the open.
    fn ranged_probe(
        blooms: &[FileBloom],
        partial: &[&str],
    ) -> (FileBloomProbe, Arc<CountingSource>) {
        let blob = serialize_file_blooms(blooms).unwrap();
        let mut object = vec![0xAAu8; 777];
        object.extend_from_slice(&blob);
        object.extend_from_slice(&[0x55u8; 333]);
        let source = Arc::new(CountingSource {
            data: Bytes::from(object),
            reads: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            fail_over: AtomicUsize::new(usize::MAX),
        });
        let handle = BlobHandle::Ranged(RangedBlob::new(
            Arc::clone(&source) as Arc<dyn VixRangeSource>,
            777..777 + blob.len() as u64,
        ));
        let sections = parse_sections(&handle).unwrap();
        source.reads.store(0, Ordering::SeqCst);
        source.bytes.store(0, Ordering::SeqCst);
        let probe = FileBloomProbe {
            blob: Some(handle),
            sections,
            partial_fields: partial.iter().map(|field| field.to_string()).collect(),
            field_entries: Vec::new(),
            columns_complete: false,
            layout_gen: 0,
        };
        (probe, source)
    }

    /// One per-field section holding `{field}-0 .. {field}-{items}`.
    fn field_bloom(field: &str, num_blocks: u32, items: u32) -> FileBloom {
        let mut sbbf = Sbbf::new_with_num_blocks(num_blocks);
        for i in 0..items {
            sbbf.insert(format!("{field}-{i}").as_bytes());
        }
        FileBloom {
            field: field.to_string(),
            num_blocks,
            n_items: items,
            bytes: sbbf.to_bytes(),
        }
    }

    /// What a caller keeps between the probes of one sidecar.
    struct Bodies {
        held: Mutex<Vec<(usize, Bytes)>>,
        load: bool,
        /// Body sizes `load` was asked about.
        asked: Mutex<Vec<usize>>,
    }

    impl Bodies {
        fn new(load: bool) -> Self {
            Self {
                held: Mutex::default(),
                load,
                asked: Mutex::default(),
            }
        }

        /// Keep the body of a probe that loaded one; says whether it did.
        fn keep(&self, read: ProbeRead) -> bool {
            match read {
                ProbeRead::Loaded { section, body } => {
                    self.held.lock().push((section, body));
                    true
                }
                _ => false,
            }
        }
    }

    impl SectionBodies for Bodies {
        fn held(&self, index: usize) -> Option<Bytes> {
            self.held
                .lock()
                .iter()
                .find(|(held, _)| *held == index)
                .map(|(_, body)| body.clone())
        }

        fn load(&self, bytes: usize) -> bool {
            self.asked.lock().push(bytes);
            self.load
        }
    }

    #[test]
    fn first_probe_reads_the_section_once_and_later_probes_read_nothing() {
        let blooms = [
            field_bloom("a", 64, 500),
            field_bloom("b", 128, 1_000),
            field_bloom("c", 256, 2_000),
        ];
        let (probe, source) = ranged_probe(&blooms, &[]);
        // the same blob read per block: what every probe answers today
        let (per_block, _) = ranged_probe(&blooms, &[]);
        let bodies = Bodies::new(true);

        let (hits, read) = probe.probe_with("b", &[b"b-7"], false, &bodies).unwrap();
        assert_eq!(hits, Some(vec![true]), "an inserted value never misses");
        assert_eq!(
            source.reads(),
            (1, 128 * BLOCK_BYTES),
            "one read of exactly the probed section"
        );
        assert_eq!(*bodies.asked.lock(), vec![128 * BLOCK_BYTES]);
        let ProbeRead::Loaded { section, body } = &read else {
            panic!("the first probe loads the section, got {read:?}");
        };
        assert_eq!(*section, 1);
        assert_eq!(body.len(), 128 * BLOCK_BYTES);
        // the body is its own allocation, not a window of the source's buffer
        assert!(!source.data.as_ptr_range().contains(&body.as_ptr()));
        assert!(bodies.keep(read));

        let mut absent_hits = 0;
        for i in 0..1_500u32 {
            // one inserted and two absent values per probe
            let values = [
                format!("b-{}", i % 1_000),
                format!("absent-{i}"),
                format!("b-{}", 1_000 + i),
            ];
            let values: Vec<&[u8]> = values.iter().map(|v| v.as_bytes()).collect();
            let (hits, read) = probe.probe_with("b", &values, false, &bodies).unwrap();
            assert!(matches!(read, ProbeRead::Memory), "probe {i}: {read:?}");
            let hits = hits.unwrap();
            assert!(hits[0], "an inserted value never misses");
            assert_eq!(
                Some(&hits),
                per_block.probe("b", &values, false).unwrap().as_ref(),
                "probe {i} disagrees with the per-block read"
            );
            absent_hits += hits[1..].iter().filter(|hit| **hit).count();
        }
        assert!(absent_hits < 3_000, "absent values must mostly miss");
        assert_eq!(
            source.reads(),
            (1, 128 * BLOCK_BYTES),
            "no read after the first"
        );
        // sections nobody probed were not read
        assert_eq!(bodies.held.lock().len(), 1);

        // another section is loaded by its own first probe only
        let (hits, read) = probe.probe_with("c", &[b"c-1999"], false, &bodies).unwrap();
        assert_eq!(hits, Some(vec![true]));
        assert!(bodies.keep(read));
        assert_eq!(source.reads(), (2, (128 + 256) * BLOCK_BYTES));
    }

    #[test]
    fn without_a_load_every_probe_reads_the_blocks_it_addresses() {
        let blooms = [field_bloom("a", 64, 500), field_bloom("b", 128, 1_000)];
        let (probe, source) = ranged_probe(&blooms, &[]);
        let values: [&[u8]; 3] = [b"b-1", b"b-2", b"nope"];
        let expected = probe.probe("b", &values, false).unwrap();
        assert_eq!(
            expected.as_ref().map(|hits| &hits[..2]),
            Some(&[true, true][..])
        );
        assert_eq!(source.reads(), (3, 3 * BLOCK_BYTES), "one block per value");

        // a caller that declines the load gets the same reads and verdicts
        let bodies = Bodies::new(false);
        for round in 1..=3 {
            let (hits, read) = probe.probe_with("b", &values, false, &bodies).unwrap();
            assert_eq!(hits, expected);
            assert!(matches!(read, ProbeRead::Blocks), "{read:?}");
            assert_eq!(
                source.reads(),
                (3 + 3 * round, (3 + 3 * round) * BLOCK_BYTES)
            );
        }
        assert_eq!(*bodies.asked.lock(), vec![128 * BLOCK_BYTES; 3]);
        assert!(bodies.held.lock().is_empty());
    }

    #[test]
    fn a_failed_section_read_is_answered_from_the_addressed_blocks() {
        let blooms = [field_bloom("b", 128, 1_000)];
        let (probe, source) = ranged_probe(&blooms, &[]);
        let (per_block, _) = ranged_probe(&blooms, &[]);
        let bodies = Bodies::new(true);
        let values: [&[u8]; 3] = [b"b-1", b"absent-1", b"absent-2"];
        let expected = per_block.probe("b", &values, false).unwrap();

        // the body read fails, block reads still work
        source.fail_over.store(BLOCK_BYTES, Ordering::SeqCst);
        let (hits, read) = probe.probe_with("b", &values, false, &bodies).unwrap();
        assert_eq!(hits, expected, "the verdict is the per-block one");
        let ProbeRead::LoadFailed(error) = &read else {
            panic!("the failed load must be reported, got {read:?}");
        };
        assert!(
            format!("{error:#}").contains("injected failure of a 4096-byte read"),
            "{error:#}"
        );
        assert!(!bodies.keep(read), "nothing was loaded");
        assert_eq!(source.reads(), (3, 3 * BLOCK_BYTES));

        // every read fails: the probe fails, as it does without a load
        source.fail_over.store(0, Ordering::SeqCst);
        assert!(probe.probe_with("b", &values, false, &bodies).is_err());
        assert!(probe.probe("b", &values, false).is_err());
    }

    #[test]
    fn composite_fallback_from_a_held_section_matches_block_reads() {
        let ids: Vec<String> = (0..2_000).map(|i| format!("trace-{i:05}")).collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let (_, index) = build_pair(&refs);
        // the writer's own blob (composite section with guard keys)
        let blooms = FileBloomProbe::open_sidecar(sidecar_source(index))
            .unwrap()
            .read_file_blooms()
            .unwrap()
            .expect("bloom blob present");
        let composite = blooms
            .iter()
            .position(|bloom| bloom.field == COMPOSITE_BLOOM_FIELD)
            .expect("expected a composite bloom section");
        let composite_bytes = blooms[composite].bytes.len();
        assert!(!blooms.iter().any(|bloom| bloom.field == "trace_id"));
        let (per_block, _) = ranged_probe(&blooms, &[]);

        // a field the composite does not claim: no info, yet the body that
        // was read to find that out is handed over
        let (probe, source) = ranged_probe(&blooms, &[]);
        let bodies = Bodies::new(true);
        let (hits, read) = probe
            .probe_with("no_such_field", &[b"x"], true, &bodies)
            .unwrap();
        assert_eq!(hits, None);
        assert!(
            matches!(&read, ProbeRead::Loaded { section, body }
                if *section == composite && body.len() == composite_bytes),
            "{read:?}"
        );
        assert!(bodies.keep(read));
        assert_eq!(source.reads(), (1, composite_bytes));

        // every later probe of any field the composite serves reads nothing
        for chunk in refs.chunks(16) {
            let values: Vec<&[u8]> = chunk.iter().map(|v| v.as_bytes()).collect();
            let (hits, read) = probe
                .probe_with("trace_id", &values, true, &bodies)
                .unwrap();
            assert!(matches!(read, ProbeRead::Memory), "{read:?}");
            assert_eq!(
                hits,
                Some(vec![true; values.len()]),
                "inserted values never miss"
            );
        }
        let absent: Vec<String> = (0..4_000).map(|i| format!("absent-{i:05}")).collect();
        let mut false_positives = 0;
        for chunk in absent.chunks(8) {
            let values: Vec<&[u8]> = chunk.iter().map(|v| v.as_bytes()).collect();
            let (hits, read) = probe
                .probe_with("trace_id", &values, true, &bodies)
                .unwrap();
            assert!(matches!(read, ProbeRead::Memory), "{read:?}");
            assert_eq!(hits, per_block.probe("trace_id", &values, true).unwrap());
            false_positives += hits.unwrap().iter().filter(|hit| **hit).count();
        }
        assert!(
            false_positives < 80,
            "{false_positives} false positives of 4,000"
        );
        let (hits, read) = probe
            .probe_with("no_such_field", &[b"x"], true, &bodies)
            .unwrap();
        assert_eq!(hits, None);
        assert!(matches!(read, ProbeRead::Memory), "{read:?}");
        assert_eq!(
            source.reads(),
            (1, composite_bytes),
            "no read after the first"
        );

        // policy forbids the composite: no info, no read, nothing asked
        let asked = bodies.asked.lock().len();
        let (hits, read) = probe
            .probe_with("trace_id", &[b"x"], false, &bodies)
            .unwrap();
        assert_eq!(hits, None);
        assert!(matches!(read, ProbeRead::None), "{read:?}");
        assert_eq!(bodies.asked.lock().len(), asked);
        assert_eq!(source.reads(), (1, composite_bytes));
    }

    #[test]
    fn cases_that_need_no_block_never_ask_for_a_load() {
        let blooms = [field_bloom("b", 128, 1_000), field_bloom("p", 64, 100)];
        let (probe, source) = ranged_probe(&blooms, &["p"]);
        let bodies = Bodies::new(true);

        // an empty value list, whatever the field
        for field in ["b", "p", "no_such_field"] {
            let (hits, read) = probe.probe_with(field, &[], true, &bodies).unwrap();
            assert_eq!(hits, Some(Vec::new()), "{field}");
            assert!(matches!(read, ProbeRead::None), "{field}: {read:?}");
        }
        // a partial field's section is not trusted, and there is no composite
        let (hits, read) = probe.probe_with("p", &[b"p-1"], true, &bodies).unwrap();
        assert_eq!(hits, None);
        assert!(matches!(read, ProbeRead::None), "{read:?}");
        assert!(bodies.asked.lock().is_empty());
        assert_eq!(source.reads(), (0, 0));

        // a blob the view has in memory answers without a read or a load
        let ids: Vec<String> = (0..256).map(|i| format!("trace-{i:04}")).collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let (_, index) = build_pair(&refs);
        let in_memory = FileBloomProbe::open_sidecar(sidecar_source(index)).unwrap();
        let (hits, read) = in_memory
            .probe_with("trace_id", &[b"trace-0007"], true, &bodies)
            .unwrap();
        assert_eq!(hits, Some(vec![true]));
        assert!(matches!(read, ProbeRead::Memory), "{read:?}");
        assert!(bodies.asked.lock().is_empty());
    }

    #[test]
    fn a_held_body_of_another_length_is_not_used() {
        let blooms = [field_bloom("b", 128, 1_000)];
        let (probe, source) = ranged_probe(&blooms, &[]);
        let bodies = Bodies::new(false);
        // not this section's body: one block of zeroes would answer "absent"
        bodies
            .held
            .lock()
            .push((0, Bytes::from(vec![0u8; BLOCK_BYTES])));
        let (hits, read) = probe.probe_with("b", &[b"b-1"], false, &bodies).unwrap();
        assert_eq!(hits, Some(vec![true]));
        assert!(matches!(read, ProbeRead::Blocks), "{read:?}");
        assert_eq!(source.reads(), (1, BLOCK_BYTES));
    }

    #[test]
    fn a_partial_field_is_answered_by_the_composite_held_or_not() {
        // "p" has its own section, but its value terms are incomplete in
        // this file: only the composite may answer for it
        let mut own = Sbbf::new_with_num_blocks(64);
        own.insert(b"only-in-own-section");
        let mut composite = Sbbf::new_with_num_blocks(128);
        let mut buf = Vec::new();
        for probe in 0..COMPOSITE_GUARD_PROBES {
            composite.insert(composite_guard_key("p", probe, &mut buf).unwrap());
        }
        composite.insert(composite_value_key("p", b"in-composite", &mut buf).unwrap());
        let blooms = [
            FileBloom {
                field: "p".to_string(),
                num_blocks: 64,
                n_items: 1,
                bytes: own.to_bytes(),
            },
            FileBloom {
                field: COMPOSITE_BLOOM_FIELD.to_string(),
                num_blocks: 128,
                n_items: 4,
                bytes: composite.to_bytes(),
            },
        ];
        let (probe, source) = ranged_probe(&blooms, &["p"]);
        let (per_block, _) = ranged_probe(&blooms, &["p"]);
        let values: [&[u8]; 2] = [b"in-composite", b"only-in-own-section"];
        let expected = per_block.probe("p", &values, true).unwrap();
        assert_eq!(expected, Some(vec![true, false]));

        let bodies = Bodies::new(true);
        let (hits, read) = probe.probe_with("p", &values, true, &bodies).unwrap();
        assert_eq!(hits, expected);
        assert!(
            matches!(&read, ProbeRead::Loaded { section: 1, .. }),
            "the composite is loaded, not the field's own section: {read:?}"
        );
        assert!(bodies.keep(read));
        let (hits, read) = probe.probe_with("p", &values, true, &bodies).unwrap();
        assert_eq!(hits, expected);
        assert!(matches!(read, ProbeRead::Memory), "{read:?}");
        assert_eq!(source.reads(), (1, 128 * BLOCK_BYTES));

        // the composite forbidden: no info, with or without held bodies
        assert_eq!(per_block.probe("p", &values, false).unwrap(), None);
        let (hits, read) = probe.probe_with("p", &values, false, &bodies).unwrap();
        assert_eq!(hits, None);
        assert!(matches!(read, ProbeRead::None), "{read:?}");
        assert_eq!(source.reads(), (1, 128 * BLOCK_BYTES));
    }
}

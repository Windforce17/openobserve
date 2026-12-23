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

//! Binary (FlatBuffers) metadata of an index sidecar: the `o2-vix-meta-v1`
//! puffin blob, schema in `flatbuffers/sidecar_meta.fbs`.
//!
//! A sidecar's puffin footer holds its open-time tables as JSON properties —
//! on wide files ~500 KB of JSON for thousands of fields — and a ranged
//! open parsed all of it, one heap allocation per name, to answer a query on
//! one field. The blob carries the same tables in a form that is read in
//! place: the reader verifies the buffer once and then looks entries up
//! without building anything.
//!
//! The blob is produced at container assembly from the final properties,
//! which keeps the two representations equal for every producer (writer,
//! merge, repack). A producer chooses what the footer keeps
//! ([`SidecarMetaMode`]):
//! - [`SidecarMetaMode::WithJson`]: the blob is ADDITIVE. The JSON tables stay in the footer, so
//!   the sidecar reads identically on a binary that does not know the blob (or its version).
//! - [`SidecarMetaMode::Only`]: the JSON tables the blob carries are dropped from the footer
//!   ([`strip_json_tables`]). Every open still decompresses and parses the whole footer, so this is
//!   what removes the remaining per-open cost of those tables. Such a sidecar is unreadable for a
//!   binary older than this module's format version 2.

#[cfg(test)]
use std::collections::BTreeMap;
use std::{
    collections::HashMap,
    sync::Arc,
};

use bytes::Bytes;
use itertools::Either;

use crate::{
    container::{BlobHandle, FieldEntry, FieldTypeFlags},
    dict_blocks::{DictFieldPage, DictFieldPages},
    error::{Result, VixError},
    generated::sidecar_meta_generated::o_2::vix::meta as fb,
};

/// Puffin blob type id of the binary sidecar metadata.
pub(crate) const BLOB_TYPE_META: &str = "o2-vix-meta-v1";
/// Puffin blob tag of the binary sidecar metadata.
pub(crate) const BLOB_TAG_META: &str = "meta";
/// The `format_version` this crate writes: tables in their compact form
/// where every value fits.
pub(crate) const META_FORMAT_VERSION: u16 = 2;
/// The first format version (wide tables only). Still read.
const META_FORMAT_VERSION_WIDE: u16 = 1;

/// `data_column_present_rows` value of a column whose count is unknown.
const PRESENT_ROWS_UNKNOWN: u64 = u64::MAX;
/// `data_column_present_rows32` value of a column whose count is unknown.
const PRESENT_ROWS_UNKNOWN32: u32 = u32::MAX;

/// What a sidecar producer stores of the open-time tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SidecarMetaMode {
    /// JSON properties only (no blob).
    Off,
    /// The blob next to the JSON properties.
    WithJson,
    /// The blob only: the JSON tables it carries are left out of the footer.
    Only,
}

impl SidecarMetaMode {
    /// The mode for the two producer switches. `only` has no meaning without
    /// the blob, so it is ignored when `blob` is off.
    pub(crate) fn from_switches(blob: bool, only: bool) -> Self {
        match (blob, only) {
            (false, _) => Self::Off,
            (true, false) => Self::WithJson,
            (true, true) => Self::Only,
        }
    }
}

/// Wire bits of `field_types`. They are part of the stored format and are
/// mapped explicitly, so the resident [`FieldTypeFlags`] layout can change
/// without changing files.
const WIRE_TERM: u16 = 1;
const WIRE_FTS: u16 = 2;
const WIRE_CS: u16 = 4;
const WIRE_BLOOM: u16 = 8;
const WIRE_BLOOMED: u16 = 16;

const WIRE_FLAGS: [(u16, FieldTypeFlags); 5] = [
    (WIRE_TERM, FieldTypeFlags::TERM),
    (WIRE_FTS, FieldTypeFlags::FTS),
    (WIRE_CS, FieldTypeFlags::CS),
    (WIRE_BLOOM, FieldTypeFlags::BLOOM),
    (WIRE_BLOOMED, FieldTypeFlags::BLOOMED),
];

fn flags_to_wire(flags: FieldTypeFlags) -> u16 {
    WIRE_FLAGS
        .iter()
        .filter(|(_, flag)| flags.0 & flag.0 != 0)
        .fold(0, |wire, (bit, _)| wire | bit)
}

/// Unknown wire bits map to nothing, like an unknown JSON type marker.
fn flags_from_wire(wire: u16) -> FieldTypeFlags {
    FieldTypeFlags(
        WIRE_FLAGS
            .iter()
            .filter(|(bit, _)| wire & bit != 0)
            .fold(0, |flags, (_, flag)| flags | flag.0),
    )
}

/// `page` with 32-bit offsets, or `None` when one of them does not fit.
fn compact_page(page: &DictFieldPage) -> Option<fb::FieldPage32> {
    Some(fb::FieldPage32::new(
        u32::try_from(page.first_block).ok()?,
        u32::try_from(page.block_end).ok()?,
        u32::try_from(page.keys_start).ok()?,
        u32::try_from(page.keys_end).ok()?,
        page.field_id,
    ))
}

/// A known count as its 32-bit wire value, or `None` when it collides with
/// (or exceeds) the 32-bit "unknown" marker.
fn compact_present_rows(rows: Option<u64>) -> Option<u32> {
    match rows {
        None => Some(PRESENT_ROWS_UNKNOWN32),
        Some(rows) => u32::try_from(rows)
            .ok()
            .filter(|rows| *rows != PRESENT_ROWS_UNKNOWN32),
    }
}

/// Serialize the sidecar tables. `pages` / `columns` are `None` when the
/// sidecar has no field-page directory / embeds no data footer.
///
/// Each table is written in its compact form when every value fits and in
/// the wide form otherwise (see the schema).
pub(crate) fn encode(
    fields: &[FieldEntry],
    pages: Option<&DictFieldPages>,
    columns: Option<&[(String, Option<u64>)]>,
) -> Vec<u8> {
    let names_bytes: usize = fields.iter().map(|entry| entry.name.len() + 8).sum();
    let mut builder = flatbuffers::FlatBufferBuilder::with_capacity(
        names_bytes
            + fields.len() * 2
            + pages.map_or(0, |pages| pages.pages.len() * 20)
            + columns.map_or(0, |columns| columns.len() * 8)
            + 1024,
    );
    let field_names: Vec<_> = fields
        .iter()
        .map(|entry| builder.create_string(&entry.name))
        .collect();
    let field_names = builder.create_vector(&field_names);
    let field_types: Vec<u16> = fields
        .iter()
        .map(|entry| flags_to_wire(entry.types))
        .collect();
    let field_types = builder.create_vector(&field_types);

    let (mut dict_field_pages, mut dict_field_pages32) = (None, None);
    if let Some(pages) = pages {
        match pages
            .pages
            .iter()
            .map(compact_page)
            .collect::<Option<Vec<_>>>()
        {
            Some(compact) => dict_field_pages32 = Some(builder.create_vector(&compact)),
            None => {
                let wide: Vec<fb::FieldPage> = pages
                    .pages
                    .iter()
                    .map(|page| {
                        fb::FieldPage::new(
                            page.first_block,
                            page.block_end,
                            page.keys_start,
                            page.keys_end,
                            page.field_id,
                        )
                    })
                    .collect();
                dict_field_pages = Some(builder.create_vector(&wide));
            }
        }
    }

    let (mut data_column_refs, mut data_column_extra_names) = (None, None);
    let (mut present_rows, mut present_rows32) = (None, None);
    if let Some(columns) = columns {
        // A docs column is almost always an index field too: store its field
        // position instead of its name a second time.
        let mut positions: HashMap<&str, u32> = HashMap::with_capacity(fields.len());
        for (position, entry) in fields.iter().enumerate() {
            positions
                .entry(entry.name.as_str())
                .or_insert(position as u32);
        }
        let mut extra_names = Vec::new();
        let refs: Vec<u32> = columns
            .iter()
            .map(|(name, _)| match positions.get(name.as_str()) {
                Some(position) => *position,
                None => {
                    extra_names.push(builder.create_string(name));
                    (fields.len() + extra_names.len() - 1) as u32
                }
            })
            .collect();
        data_column_refs = Some(builder.create_vector(&refs));
        if !extra_names.is_empty() {
            data_column_extra_names = Some(builder.create_vector(&extra_names));
        }
        match columns
            .iter()
            .map(|(_, rows)| compact_present_rows(*rows))
            .collect::<Option<Vec<_>>>()
        {
            Some(compact) => present_rows32 = Some(builder.create_vector(&compact)),
            None => {
                let wide: Vec<u64> = columns
                    .iter()
                    .map(|(_, rows)| rows.unwrap_or(PRESENT_ROWS_UNKNOWN))
                    .collect();
                present_rows = Some(builder.create_vector(&wide));
            }
        }
    }

    let root = fb::SidecarMeta::create(
        &mut builder,
        &fb::SidecarMetaArgs {
            format_version: META_FORMAT_VERSION,
            field_names: Some(field_names),
            field_types: Some(field_types),
            has_dict_field_pages: pages.is_some(),
            dict_block_count: pages.map_or(0, |pages| pages.block_count),
            dict_field_pages,
            has_data_columns: columns.is_some(),
            data_column_names: None,
            data_column_present_rows: present_rows,
            dict_field_pages32,
            data_column_refs,
            data_column_extra_names,
            data_column_present_rows32: present_rows32,
        },
    );
    builder.finish(root, None);
    builder.finished_data().to_vec()
}

/// The blob for a sidecar about to be assembled with `properties`, or `None`
/// when they are not a sidecar's (no `fields` property). Parses the JSON the
/// producer just serialized: that is a few milliseconds per written file and
/// makes the blob equal to the properties by construction.
pub(crate) fn encode_from_properties(properties: &[(String, String)]) -> Result<Option<Vec<u8>>> {
    let prop = |name: &str| {
        properties
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    };
    let Some(fields) = prop(crate::container::PROP_FIELDS) else {
        return Ok(None);
    };
    let fields: Vec<FieldEntry> = serde_json::from_str(fields)
        .map_err(|e| VixError::Writer(format!("sidecar meta: fields property: {e}")))?;
    let pages = prop(crate::container::PROP_DICT_FIELD_PAGES)
        .map(serde_json::from_str::<DictFieldPages>)
        .transpose()
        .map_err(|e| VixError::Writer(format!("sidecar meta: dict field pages property: {e}")))?;
    let columns = match prop(crate::container::PROP_DATA_FOOTER) {
        None => None,
        Some(payload) => {
            let footer: puffin::PuffinMeta = serde_json::from_str(payload)
                .map_err(|e| VixError::Writer(format!("sidecar meta: data footer: {e}")))?;
            footer
                .properties
                .get(crate::container::PROP_COLUMNS)
                .map(|raw| crate::stats::parse_columns_prop(raw))
                .transpose()?
        }
    };
    Ok(Some(encode(&fields, pages.as_ref(), columns.as_deref())))
}

/// Drop from `properties` the JSON tables a blob built from them
/// ([`encode_from_properties`]) carries: `fields`, `dict_field_pages_v1` and
/// the `columns` list inside the embedded data footer. Everything else,
/// including the rest of the embedded data footer, is kept as it is.
///
/// Call only after the blob was built from these same properties.
pub(crate) fn strip_json_tables(properties: &mut Vec<(String, String)>) -> Result<()> {
    properties.retain(|(key, _)| {
        key != crate::container::PROP_FIELDS && key != crate::container::PROP_DICT_FIELD_PAGES
    });
    let Some((_, payload)) = properties
        .iter_mut()
        .find(|(key, _)| key == crate::container::PROP_DATA_FOOTER)
    else {
        return Ok(());
    };
    // Edit the footer as generic JSON: it stays whatever the data object's
    // writer produced, minus the one property.
    let mut footer: serde_json::Value = serde_json::from_str(payload)
        .map_err(|e| VixError::Writer(format!("sidecar meta: data footer: {e}")))?;
    let removed = footer
        .get_mut("properties")
        .and_then(serde_json::Value::as_object_mut)
        .and_then(|footer_properties| footer_properties.remove(crate::container::PROP_COLUMNS));
    if removed.is_some() {
        *payload = serde_json::to_string(&footer)
            .map_err(|e| VixError::Writer(format!("sidecar meta: data footer: {e}")))?;
    }
    Ok(())
}

/// A verified `o2-vix-meta-v1` blob, read in place.
pub(crate) struct SidecarMeta {
    bytes: Bytes,
}

impl SidecarMeta {
    /// Verify `bytes` once. `Ok(None)` for a `format_version` this reader
    /// does not know (the caller parses the JSON properties instead);
    /// `Err` for a buffer that is not a well-formed blob of a known version.
    pub(crate) fn parse(bytes: Bytes) -> Result<Option<Self>> {
        let malformed = |what: String| VixError::Malformed(format!("sidecar meta blob: {what}"));
        let root = fb::root_as_sidecar_meta(&bytes).map_err(|e| malformed(e.to_string()))?;
        if !matches!(
            root.format_version(),
            META_FORMAT_VERSION_WIDE | META_FORMAT_VERSION
        ) {
            return Ok(None);
        }
        let field_count = root.field_names().map_or(0, |names| names.len());
        let types = root.field_types().map_or(0, |types| types.len());
        if field_count != types {
            return Err(malformed(format!(
                "{field_count} field names but {types} field types"
            )));
        }
        if root.dict_field_pages().is_some() && root.dict_field_pages32().is_some() {
            return Err(malformed(
                "dict field pages stored in both forms".to_string(),
            ));
        }
        if root.has_data_columns() {
            if root.data_column_names().is_some() && root.data_column_refs().is_some() {
                return Err(malformed("data columns named in both forms".to_string()));
            }
            if root.data_column_present_rows().is_some()
                && root.data_column_present_rows32().is_some()
            {
                return Err(malformed(
                    "data column present rows stored in both forms".to_string(),
                ));
            }
            let columns = match root.data_column_refs() {
                Some(refs) => {
                    let known = field_count
                        + root
                            .data_column_extra_names()
                            .map_or(0, |names| names.len());
                    if let Some(bad) = refs.iter().find(|r| *r as usize >= known) {
                        return Err(malformed(format!(
                            "data column reference {bad} is outside the {known} known names"
                        )));
                    }
                    refs.len()
                }
                None => root.data_column_names().map_or(0, |names| names.len()),
            };
            let rows = match root.data_column_present_rows32() {
                Some(rows) => rows.len(),
                None => root.data_column_present_rows().map_or(0, |rows| rows.len()),
            };
            if columns != rows {
                return Err(malformed(format!(
                    "{columns} data column names but {rows} present-row counts"
                )));
            }
        }
        Ok(Some(Self { bytes }))
    }

    /// The blob behind `handle` (one ranged fetch unless it is in memory).
    /// `Ok(None)` for a format version this reader does not know.
    pub(crate) fn read(handle: &BlobHandle) -> Result<Option<Self>> {
        Self::parse(handle.bytes()?)
    }

    fn root(&self) -> fb::SidecarMeta<'_> {
        // SAFETY: `parse` ran the FlatBuffers verifier over exactly these
        // bytes, and `Bytes` is immutable.
        unsafe { flatbuffers::root_unchecked::<fb::SidecarMeta<'_>>(&self.bytes) }
    }

    /// Bytes this view keeps alive.
    pub(crate) fn retained_bytes(&self) -> usize {
        self.bytes.len()
    }

    #[cfg(test)]
    pub(crate) fn field_count(&self) -> usize {
        self.root().field_names().map_or(0, |names| names.len())
    }

    /// `(name, types)` of every field, in field-id order.
    pub(crate) fn fields(&self) -> impl Iterator<Item = (&str, FieldTypeFlags)> + '_ {
        let root = self.root();
        root.field_names()
            .into_iter()
            .flatten()
            .zip(root.field_types().into_iter().flatten())
            .map(|(name, types)| (name, flags_from_wire(types)))
    }

    /// The `fields` table as owned entries (writer-side consumers).
    pub(crate) fn field_entries(&self) -> Vec<FieldEntry> {
        self.fields()
            .map(|(name, types)| FieldEntry {
                name: name.to_owned(),
                types,
            })
            .collect()
    }

    /// The dictionary field-page directory, copied out as one allocation.
    pub(crate) fn dict_field_pages(&self) -> Option<DictFieldPages> {
        let root = self.root();
        if !root.has_dict_field_pages() {
            return None;
        }
        let pages = match root.dict_field_pages32() {
            Some(pages) => pages
                .iter()
                .map(|page| DictFieldPage {
                    field_id: page.field_id(),
                    first_block: u64::from(page.first_block()),
                    block_end: u64::from(page.block_end()),
                    keys_start: u64::from(page.keys_start()),
                    keys_end: u64::from(page.keys_end()),
                })
                .collect(),
            None => root
                .dict_field_pages()
                .into_iter()
                .flatten()
                .map(|page| DictFieldPage {
                    field_id: page.field_id(),
                    first_block: page.first_block(),
                    block_end: page.block_end(),
                    keys_start: page.keys_start(),
                    keys_end: page.keys_end(),
                })
                .collect(),
        };
        Some(DictFieldPages {
            block_count: root.dict_block_count(),
            pages,
        })
    }

    /// Whether the blob carries the data object's docs-column list.
    pub(crate) fn has_data_columns(&self) -> bool {
        self.root().has_data_columns()
    }

    /// `(name, present_rows)` of every docs column of the data object.
    pub(crate) fn data_columns(&self) -> impl Iterator<Item = (&str, Option<u64>)> + '_ {
        let root = self.root();
        let names = match root.data_column_refs() {
            Some(refs) => {
                let field_names = root.field_names();
                let extra_names = root.data_column_extra_names();
                let field_count = field_names.map_or(0, |names| names.len());
                // `parse` checked every reference against both name lists.
                Either::Left(refs.iter().map(move |r| {
                    let r = r as usize;
                    match r.checked_sub(field_count) {
                        None => field_names.map_or("", |names| names.get(r)),
                        Some(extra) => extra_names.map_or("", |names| names.get(extra)),
                    }
                }))
            }
            None => Either::Right(root.data_column_names().into_iter().flatten()),
        };
        let rows = match root.data_column_present_rows32() {
            Some(rows) => Either::Left(
                rows.iter()
                    .map(|rows| (rows != PRESENT_ROWS_UNKNOWN32).then_some(u64::from(rows))),
            ),
            None => Either::Right(
                root.data_column_present_rows()
                    .into_iter()
                    .flatten()
                    .map(|rows| (rows != PRESENT_ROWS_UNKNOWN).then_some(rows)),
            ),
        };
        names.zip(rows)
    }

    /// Put back into `properties` the JSON tables a blob-only sidecar left
    /// out of its footer (`fields`, `dict_field_pages_v1`), for a producer
    /// that rewrites a sidecar from its properties. A property that is
    /// present is kept. The embedded data footer is not touched: such a
    /// producer embeds the data object's own footer again.
    #[cfg(test)]
    pub(crate) fn restore_json_tables(
        &self,
        properties: &mut BTreeMap<String, String>,
    ) -> Result<()> {
        let json_error = |what: &str, e: serde_json::Error| {
            VixError::Writer(format!("sidecar meta: restoring the {what} property: {e}"))
        };
        if !properties.contains_key(crate::container::PROP_FIELDS) {
            properties.insert(
                crate::container::PROP_FIELDS.to_string(),
                serde_json::to_string(&self.field_entries())
                    .map_err(|e| json_error("fields", e))?,
            );
        }
        if !properties.contains_key(crate::container::PROP_DICT_FIELD_PAGES)
            && let Some(pages) = self.dict_field_pages()
        {
            properties.insert(
                crate::container::PROP_DICT_FIELD_PAGES.to_string(),
                serde_json::to_string(&pages).map_err(|e| json_error("dict field pages", e))?,
            );
        }
        Ok(())
    }
}

/// One entry of a [`FieldTable`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct FieldRef<'a> {
    pub(crate) name: &'a str,
    pub(crate) types: FieldTypeFlags,
}

impl FieldRef<'_> {
    pub(crate) fn has_type(&self, ty: &str) -> bool {
        self.types.has(ty)
    }
}

/// A reader's `fields` table in field-id order: the entries parsed from the
/// JSON property, or the binary blob read in place.
#[derive(Clone)]
pub(crate) enum FieldTable {
    Owned(Arc<Vec<FieldEntry>>),
    Flat(Arc<SidecarMeta>),
}

impl FieldTable {
    pub(crate) fn entries_heap_bytes(entries: &Vec<FieldEntry>) -> usize {
        entries.capacity() * std::mem::size_of::<FieldEntry>()
            + entries
                .iter()
                .map(|entry| entry.name.capacity())
                .sum::<usize>()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Owned(entries) => entries.len(),
            Self::Flat(meta) => meta.field_count(),
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = FieldRef<'_>> + '_ {
        match self {
            Self::Owned(entries) => Either::Left(entries.iter().map(|entry| FieldRef {
                name: &entry.name,
                types: entry.types,
            })),
            Self::Flat(meta) => {
                Either::Right(meta.fields().map(|(name, types)| FieldRef { name, types }))
            }
        }
    }

    /// Heap bytes of the parsed entries. A binary table owns none: its blob
    /// is charged once by the reader that holds it.
    pub(crate) fn heap_bytes(&self) -> usize {
        match self {
            Self::Owned(entries) => Self::entries_heap_bytes(entries),
            Self::Flat(_) => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields() -> Vec<FieldEntry> {
        vec![
            FieldEntry {
                name: "k8s.deployment.name".to_owned(),
                types: FieldTypeFlags(FieldTypeFlags::TERM.0 | FieldTypeFlags::CS.0),
            },
            FieldEntry {
                name: "body".to_owned(),
                types: FieldTypeFlags::FTS,
            },
            FieldEntry {
                name: "trace_id".to_owned(),
                types: FieldTypeFlags(
                    FieldTypeFlags::TERM.0 | FieldTypeFlags::BLOOMED.0 | FieldTypeFlags::CS.0,
                ),
            },
            FieldEntry {
                name: "ünïcode \"quoted\"".to_owned(),
                types: FieldTypeFlags::BLOOM,
            },
        ]
    }

    fn pages() -> DictFieldPages {
        DictFieldPages {
            block_count: 7,
            pages: vec![
                DictFieldPage {
                    field_id: 0,
                    first_block: 0,
                    block_end: 3,
                    keys_start: 120,
                    keys_end: 400,
                },
                DictFieldPage {
                    field_id: 2,
                    first_block: 3,
                    block_end: 7,
                    keys_start: 400,
                    keys_end: u64::from(u32::MAX) + 9,
                },
            ],
        }
    }

    #[test]
    fn round_trips_every_table() {
        let columns = vec![
            ("_timestamp".to_owned(), Some(413_448)),
            ("body".to_owned(), None),
            ("k8s.deployment.name".to_owned(), Some(0)),
        ];
        let blob = encode(&fields(), Some(&pages()), Some(&columns));
        let meta = SidecarMeta::parse(Bytes::from(blob)).unwrap().unwrap();

        assert_eq!(meta.field_count(), 4);
        let read: Vec<(String, u16)> = meta
            .field_entries()
            .into_iter()
            .map(|entry| (entry.name, entry.types.0))
            .collect();
        let written: Vec<(String, u16)> = fields()
            .into_iter()
            .map(|entry| (entry.name, entry.types.0))
            .collect();
        assert_eq!(read, written);

        let read = meta.dict_field_pages().unwrap();
        let written = pages();
        assert_eq!(read.block_count, written.block_count);
        let tuple = |page: &DictFieldPage| {
            (
                page.field_id,
                page.first_block,
                page.block_end,
                page.keys_start,
                page.keys_end,
            )
        };
        assert_eq!(
            read.pages.iter().map(tuple).collect::<Vec<_>>(),
            written.pages.iter().map(tuple).collect::<Vec<_>>()
        );

        assert!(meta.has_data_columns());
        let read: Vec<(String, Option<u64>)> = meta
            .data_columns()
            .map(|(name, rows)| (name.to_owned(), rows))
            .collect();
        assert_eq!(read, columns);
    }

    fn page_tuple(page: &DictFieldPage) -> (u16, u64, u64, u64, u64) {
        (
            page.field_id,
            page.first_block,
            page.block_end,
            page.keys_start,
            page.keys_end,
        )
    }

    /// Pages whose offsets all fit 32 bits.
    fn small_pages() -> DictFieldPages {
        let mut pages = pages();
        pages.pages[1].keys_end = 900;
        pages
    }

    fn parsed(blob: Vec<u8>) -> SidecarMeta {
        SidecarMeta::parse(Bytes::from(blob)).unwrap().unwrap()
    }

    fn columns_of(meta: &SidecarMeta) -> Vec<(String, Option<u64>)> {
        meta.data_columns()
            .map(|(name, rows)| (name.to_owned(), rows))
            .collect()
    }

    #[test]
    fn tables_are_stored_compact_when_every_value_fits() {
        let columns = vec![
            ("body".to_owned(), Some(7)),
            ("not_an_index_field".to_owned(), None),
            ("k8s.deployment.name".to_owned(), Some(0)),
            ("another_extra".to_owned(), Some(u64::from(u32::MAX) - 1)),
        ];
        let meta = parsed(encode(&fields(), Some(&small_pages()), Some(&columns)));
        let root = meta.root();
        assert_eq!(root.format_version(), META_FORMAT_VERSION);
        assert!(root.dict_field_pages().is_none());
        assert_eq!(root.dict_field_pages32().unwrap().len(), 2);
        assert!(root.data_column_names().is_none());
        // field positions, then the names that are not fields
        assert_eq!(
            root.data_column_refs().unwrap().iter().collect::<Vec<_>>(),
            vec![1, 4, 0, 5]
        );
        assert_eq!(root.data_column_extra_names().unwrap().len(), 2);
        assert!(root.data_column_present_rows().is_none());
        assert_eq!(root.data_column_present_rows32().unwrap().len(), 4);

        let read = meta.dict_field_pages().unwrap();
        let written = small_pages();
        assert_eq!(read.block_count, written.block_count);
        assert_eq!(
            read.pages.iter().map(page_tuple).collect::<Vec<_>>(),
            written.pages.iter().map(page_tuple).collect::<Vec<_>>()
        );
        assert_eq!(columns_of(&meta), columns);
    }

    #[test]
    fn a_table_with_a_value_beyond_32_bits_is_stored_wide() {
        // `pages()` has a key offset above u32::MAX; a present-row count equal
        // to the 32-bit "unknown" marker must not be confused with it.
        let columns = vec![
            ("body".to_owned(), Some(u64::from(u32::MAX))),
            ("trace_id".to_owned(), None),
        ];
        let meta = parsed(encode(&fields(), Some(&pages()), Some(&columns)));
        let root = meta.root();
        assert!(root.dict_field_pages32().is_none());
        assert_eq!(root.dict_field_pages().unwrap().len(), 2);
        assert!(root.data_column_present_rows32().is_none());
        assert_eq!(root.data_column_present_rows().unwrap().len(), 2);
        assert_eq!(
            meta.dict_field_pages()
                .unwrap()
                .pages
                .iter()
                .map(page_tuple)
                .collect::<Vec<_>>(),
            pages().pages.iter().map(page_tuple).collect::<Vec<_>>()
        );
        assert_eq!(columns_of(&meta), columns);
    }

    /// A blob as format version 1 wrote it: wide tables, columns by name.
    fn version_1_blob(columns: &[(String, Option<u64>)]) -> Vec<u8> {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let names: Vec<_> = fields()
            .iter()
            .map(|entry| builder.create_string(&entry.name))
            .collect();
        let names = builder.create_vector(&names);
        let types: Vec<u16> = fields()
            .iter()
            .map(|entry| flags_to_wire(entry.types))
            .collect();
        let types = builder.create_vector(&types);
        let wide: Vec<fb::FieldPage> = small_pages()
            .pages
            .iter()
            .map(|page| {
                fb::FieldPage::new(
                    page.first_block,
                    page.block_end,
                    page.keys_start,
                    page.keys_end,
                    page.field_id,
                )
            })
            .collect();
        let wide = builder.create_vector(&wide);
        let column_names: Vec<_> = columns
            .iter()
            .map(|(name, _)| builder.create_string(name))
            .collect();
        let column_names = builder.create_vector(&column_names);
        let rows: Vec<u64> = columns
            .iter()
            .map(|(_, rows)| rows.unwrap_or(PRESENT_ROWS_UNKNOWN))
            .collect();
        let rows = builder.create_vector(&rows);
        let root = fb::SidecarMeta::create(
            &mut builder,
            &fb::SidecarMetaArgs {
                format_version: META_FORMAT_VERSION_WIDE,
                field_names: Some(names),
                field_types: Some(types),
                has_dict_field_pages: true,
                dict_block_count: small_pages().block_count,
                dict_field_pages: Some(wide),
                has_data_columns: true,
                data_column_names: Some(column_names),
                data_column_present_rows: Some(rows),
                ..Default::default()
            },
        );
        builder.finish(root, None);
        builder.finished_data().to_vec()
    }

    #[test]
    fn version_1_blobs_read_like_version_2() {
        let columns = vec![
            ("_timestamp".to_owned(), Some(413_448)),
            ("body".to_owned(), None),
        ];
        let old = parsed(version_1_blob(&columns));
        let new = parsed(encode(&fields(), Some(&small_pages()), Some(&columns)));
        assert!(new.retained_bytes() < old.retained_bytes());
        let dump = |meta: &SidecarMeta| {
            (
                meta.fields()
                    .map(|(name, types)| (name.to_owned(), types.0))
                    .collect::<Vec<_>>(),
                meta.dict_field_pages().map(|pages| {
                    (
                        pages.block_count,
                        pages.pages.iter().map(page_tuple).collect::<Vec<_>>(),
                    )
                }),
                meta.has_data_columns(),
                columns_of(meta),
            )
        };
        assert_eq!(dump(&old), dump(&new));
    }

    /// Parse the blob whose root table `build` creates.
    fn parse_built(
        build: impl for<'a> Fn(
            &mut flatbuffers::FlatBufferBuilder<'a>,
        ) -> flatbuffers::WIPOffset<fb::SidecarMeta<'a>>,
    ) -> Result<Option<SidecarMeta>> {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let root = build(&mut builder);
        builder.finish(root, None);
        SidecarMeta::parse(Bytes::copy_from_slice(builder.finished_data()))
    }

    #[test]
    fn inconsistent_tables_are_rejected() {
        // a column reference past both name lists
        let out_of_range = parse_built(|builder| {
            let name = builder.create_string("f");
            let names = builder.create_vector(&[name]);
            let types = builder.create_vector(&[WIRE_TERM]);
            let refs = builder.create_vector(&[1u32]);
            let rows = builder.create_vector(&[3u32]);
            fb::SidecarMeta::create(
                builder,
                &fb::SidecarMetaArgs {
                    format_version: META_FORMAT_VERSION,
                    field_names: Some(names),
                    field_types: Some(types),
                    has_data_columns: true,
                    data_column_refs: Some(refs),
                    data_column_present_rows32: Some(rows),
                    ..Default::default()
                },
            )
        });
        assert!(out_of_range.is_err());
        // more columns than counts
        let count_mismatch = parse_built(|builder| {
            let name = builder.create_string("f");
            let names = builder.create_vector(&[name]);
            let types = builder.create_vector(&[WIRE_TERM]);
            let refs = builder.create_vector(&[0u32, 0]);
            let rows = builder.create_vector(&[3u32]);
            fb::SidecarMeta::create(
                builder,
                &fb::SidecarMetaArgs {
                    format_version: META_FORMAT_VERSION,
                    field_names: Some(names),
                    field_types: Some(types),
                    has_data_columns: true,
                    data_column_refs: Some(refs),
                    data_column_present_rows32: Some(rows),
                    ..Default::default()
                },
            )
        });
        assert!(count_mismatch.is_err());
        // one table in both forms
        let both_forms = parse_built(|builder| {
            let wide = builder.create_vector(&[fb::FieldPage::new(0, 1, 16, 32, 0)]);
            let compact = builder.create_vector(&[fb::FieldPage32::new(0, 1, 16, 32, 0)]);
            fb::SidecarMeta::create(
                builder,
                &fb::SidecarMetaArgs {
                    format_version: META_FORMAT_VERSION,
                    has_dict_field_pages: true,
                    dict_block_count: 1,
                    dict_field_pages: Some(wide),
                    dict_field_pages32: Some(compact),
                    ..Default::default()
                },
            )
        });
        assert!(both_forms.is_err());
    }

    #[test]
    fn stripped_json_tables_are_restored_from_the_blob() {
        let data_footer = serde_json::json!({
            "blobs": [{"type": "o2-vix-docs-v1", "fields": [], "snapshot-id": 0,
                       "sequence-number": 0, "offset": 4, "length": 99,
                       "properties": {"blob_tag": "docs"}}],
            "properties": {"row_count": "9", "columns": "[[\"body\",7],[\"extra\",null]]"},
        });
        let original: Vec<(String, String)> = vec![
            ("row_count".to_owned(), "9".to_owned()),
            (
                crate::container::PROP_FIELDS.to_owned(),
                serde_json::to_string(&fields()).unwrap(),
            ),
            (
                crate::container::PROP_DICT_FIELD_PAGES.to_owned(),
                serde_json::to_string(&small_pages()).unwrap(),
            ),
            (
                crate::container::PROP_DATA_FOOTER.to_owned(),
                data_footer.to_string(),
            ),
        ];
        let meta = parsed(encode_from_properties(&original).unwrap().unwrap());
        let mut stripped = original.clone();
        strip_json_tables(&mut stripped).unwrap();
        let keys: Vec<&str> = stripped.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(keys, ["row_count", crate::container::PROP_DATA_FOOTER]);
        let footer: serde_json::Value = serde_json::from_str(&stripped[1].1).unwrap();
        assert_eq!(footer["blobs"], data_footer["blobs"]);
        assert_eq!(
            footer["properties"],
            serde_json::json!({"row_count": "9"}),
            "only `columns` is dropped"
        );
        // the blob still answers for what the footer no longer holds
        assert_eq!(
            columns_of(&meta),
            vec![("body".to_owned(), Some(7)), ("extra".to_owned(), None)]
        );

        let mut restored: BTreeMap<String, String> = stripped.into_iter().collect();
        meta.restore_json_tables(&mut restored).unwrap();
        for (key, value) in &original {
            if key != crate::container::PROP_DATA_FOOTER {
                assert_eq!(&restored[key], value, "{key}");
            }
        }
        // a property that is present is kept as it is
        let mut kept: BTreeMap<String, String> = BTreeMap::new();
        kept.insert(crate::container::PROP_FIELDS.to_owned(), "[]".to_owned());
        meta.restore_json_tables(&mut kept).unwrap();
        assert_eq!(kept[crate::container::PROP_FIELDS], "[]");
    }

    #[test]
    fn both_field_table_backends_iterate_alike() {
        let blob = encode(&fields(), None, None);
        let flat = FieldTable::Flat(Arc::new(
            SidecarMeta::parse(Bytes::from(blob)).unwrap().unwrap(),
        ));
        let owned = FieldTable::Owned(Arc::new(fields()));
        let dump = |table: &FieldTable| -> Vec<(String, u16)> {
            table
                .iter()
                .map(|field| (field.name.to_owned(), field.types.0))
                .collect()
        };
        assert_eq!(flat.len(), owned.len());
        assert_eq!(dump(&flat), dump(&owned));
        assert!(flat.iter().next().unwrap().has_type("term"));
        assert_eq!(flat.heap_bytes(), 0);
        assert!(owned.heap_bytes() > 0);
    }

    #[test]
    fn absent_tables_stay_absent() {
        let meta = SidecarMeta::parse(Bytes::from(encode(&[], None, None)))
            .unwrap()
            .unwrap();
        assert_eq!(meta.field_count(), 0);
        assert!(meta.dict_field_pages().is_none());
        assert!(!meta.has_data_columns());
        assert_eq!(meta.data_columns().count(), 0);
    }

    #[test]
    fn unknown_version_is_ignored_and_garbage_is_an_error() {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let root = fb::SidecarMeta::create(
            &mut builder,
            &fb::SidecarMetaArgs {
                format_version: META_FORMAT_VERSION + 1,
                ..Default::default()
            },
        );
        builder.finish(root, None);
        let future = Bytes::copy_from_slice(builder.finished_data());
        assert!(SidecarMeta::parse(future).unwrap().is_none());

        assert!(SidecarMeta::parse(Bytes::from_static(b"not a flatbuffer")).is_err());
        let mut truncated = encode(&fields(), Some(&pages()), None);
        truncated.truncate(truncated.len() / 2);
        assert!(SidecarMeta::parse(Bytes::from(truncated)).is_err());
    }

    #[test]
    fn unknown_type_bits_are_dropped() {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let name = builder.create_string("f");
        let names = builder.create_vector(&[name]);
        let types = builder.create_vector(&[WIRE_TERM | 1 << 9]);
        let root = fb::SidecarMeta::create(
            &mut builder,
            &fb::SidecarMetaArgs {
                format_version: META_FORMAT_VERSION,
                field_names: Some(names),
                field_types: Some(types),
                ..Default::default()
            },
        );
        builder.finish(root, None);
        let meta = SidecarMeta::parse(Bytes::copy_from_slice(builder.finished_data()))
            .unwrap()
            .unwrap();
        let (_, types) = meta.fields().next().unwrap();
        assert_eq!(types, FieldTypeFlags::TERM);
    }

    #[test]
    fn properties_without_fields_produce_no_blob() {
        let properties = vec![("row_count".to_owned(), "3".to_owned())];
        assert!(encode_from_properties(&properties).unwrap().is_none());
    }
}

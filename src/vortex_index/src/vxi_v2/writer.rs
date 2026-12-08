// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Streaming writer, parallel k-way sink, and v1->v2 converter for `.vxi` Format Version 2
//! (`layout_gen = 3`, `dict_layout = "blocks_v2"`).

use std::collections::BTreeMap;

use bytes::Bytes;

use super::{
    BLOB_TAG_DICT_BLOCKS_V2, BLOB_TAG_DICT_V3, BLOB_TAG_PLIST_V2, BLOB_TAG_TERMS_DIR_V2,
    BLOB_TAG_TERMS_V2, BLOB_TYPE_DICT_BLOCKS_V2, BLOB_TYPE_DICT_V3, BLOB_TYPE_PLIST_V2,
    BLOB_TYPE_TERMS_DIR_V2, BLOB_TYPE_TERMS_V2, DICT_LAYOUT_BLOCKS_V2, LAYOUT_GEN_VXI_V2,
    dict_v2::{DictV2Builder, DictV2Part, stitch_dict_v2_parts},
    terms_v2::{TermsV2Builder, TermsV2Part, TermsV2PartBuilder, stitch_terms_v2_parts},
};
use crate::{
    VixReader,
    bloom::BloomHashAcc,
    container::{
        BLOB_TAG_BLOOM, BLOB_TYPE_BLOOM, BlobPart, FieldEntry, KEY_LAYOUT_FID_V2,
        PROP_BLOOM_SECTIONS, PROP_DICT_LAYOUT, PROP_FIELDS, PROP_KEY_LAYOUT, PROP_LAYOUT_GEN,
        PROP_ROW_COUNT, PROP_TERM_COUNT, PROP_VERSION, VIX_FORMAT_VERSION, build_container_parts,
        parse_container,
    },
    error::{Result, VixError},
    sidecar_meta::SidecarMetaMode,
};

/// Tuning options for `.vxi` v2 writer.
#[derive(Debug, Clone)]
pub struct VxiV2WriteOptions {
    pub compress_footer: bool,
}

impl Default for VxiV2WriteOptions {
    fn default() -> Self {
        Self {
            compress_footer: true,
        }
    }
}

/// Assembled `.vxi` v2 index blobs ready for `VixWriter::build_index_sidecar_container`.
pub struct VxiV2BlobSet {
    pub dict_v3: Vec<u8>,
    pub dict_blocks_v2: Vec<u8>,
    pub terms_v2: Vec<u8>,
    pub terms_dir_v2: Vec<u8>,
    pub plist_v2: Option<Vec<u8>>,
}

/// Closed per-range output of one [`VxiV2TermSink`] worker (used by parallel rebuild and
/// parallel k-way compaction merge).
pub struct VxiV2SinkParts {
    pub dict: DictV2Part,
    pub terms: TermsV2Part,
    pub bloom: BloomHashAcc,
}

/// Drop-in `.vxi` v2 counterpart of `writer::TermSink`: observes `BloomHashAcc` identically
/// to v1 (`bloom_canonical_key` + `observe_bloom_only_key`), builds compressed `dict_blocks_v2`
/// and adaptive `plist_v2` postings in parallel across ranges, and stitches into [`VxiV2BlobSet`].
pub struct VxiV2TermSink {
    row_count: u32,
    dict: DictV2Builder,
    terms: TermsV2PartBuilder,
    bloom: BloomHashAcc,
    bloom_key_scratch: Vec<u8>,
}

impl VxiV2TermSink {
    pub fn new(row_count: u64) -> Result<Self> {
        let rc = u32::try_from(row_count)
            .map_err(|_| VixError::Writer(format!("vxi_v2 row_count {row_count} exceeds u32")))?;
        Ok(Self {
            row_count: rc,
            dict: DictV2Builder::new()?,
            terms: TermsV2PartBuilder::new(rc),
            bloom: BloomHashAcc::default(),
            bloom_key_scratch: Vec::new(),
        })
    }

    pub fn with_bloom(mut self, bloom: BloomHashAcc) -> Self {
        self.bloom = bloom;
        self
    }

    /// Observe a bloom-only output field key without emitting a dictionary or postings entry.
    pub fn observe_bloom_only_key(&mut self, key: &[u8]) {
        self.bloom.observe_dict_key(key);
    }

    /// Push a dense-elided term (matches every row `0..row_count`) without materializing ids.
    pub fn push_dense_all(&mut self, key: &[u8]) -> Result<()> {
        self.bloom.observe(crate::query::bloom_canonical_key(
            key,
            &mut self.bloom_key_scratch,
        ));
        self.dict.push_key(key)?;
        self.terms.push_dense_all()?;
        Ok(())
    }

    /// Push one sorted composite key `{fid u16 BE}{token}` and its strictly ascending `doc_ids`.
    pub fn push_ids(&mut self, key: &[u8], ids: &[u32], row_count: u64) -> Result<()> {
        self.bloom.observe(crate::query::bloom_canonical_key(
            key,
            &mut self.bloom_key_scratch,
        ));
        self.dict.push_key(key)?;
        if row_count > 0 && ids.len() as u64 == row_count && row_count as u32 == self.row_count {
            self.terms.push_dense_all()?;
        } else {
            self.terms.push_term_postings(ids)?;
        }
        Ok(())
    }

    pub fn into_parts(self) -> Result<VxiV2SinkParts> {
        Ok(VxiV2SinkParts {
            dict: self.dict.into_part()?,
            terms: self.terms.into_part(),
            bloom: self.bloom,
        })
    }
}

/// Stitch one or more sorted [`VxiV2SinkParts`] into `(Option<VxiV2BlobSet>, term_count, BloomHashAcc)`.
pub fn stitch_vxi_v2_sink_parts(
    parts: Vec<VxiV2SinkParts>,
) -> Result<(Option<VxiV2BlobSet>, u64, BloomHashAcc)> {
    let mut dict_parts = Vec::with_capacity(parts.len());
    let mut terms_parts = Vec::with_capacity(parts.len());
    let mut bloom = BloomHashAcc::default();
    for mut p in parts {
        bloom.merge(std::mem::take(&mut p.bloom));
        dict_parts.push(p.dict);
        terms_parts.push(p.terms);
    }
    let (dict_blocks_v2, dict_v3, term_count) = stitch_dict_v2_parts(dict_parts)?;
    if term_count == 0 {
        return Ok((None, 0, bloom));
    }
    let (terms_v2, terms_dir_v2, plist_vec) = stitch_terms_v2_parts(terms_parts)?;
    let plist_v2 = (!plist_vec.is_empty()).then_some(plist_vec);
    Ok((
        Some(VxiV2BlobSet {
            dict_v3,
            dict_blocks_v2,
            terms_v2,
            terms_dir_v2,
            plist_v2,
        }),
        u64::from(term_count),
        bloom,
    ))
}

/// Output & per-blob breakdown of a finished standalone `.vxi` v2 sidecar.
#[derive(Debug)]
pub struct VxiV2Finished {
    pub sidecar_bytes: Vec<u8>,
    pub row_count: u32,
    pub term_count: u32,
    pub plist_bytes: usize,
    pub dict_blocks_bytes: usize,
    pub terms_bytes: usize,
    pub bloom_bytes: usize,
    pub dict_index_bytes: usize,
}

/// Standalone streaming `.vxi` v2 sidecar writer accepting sorted `(composite_key, ascending_doc_ids)`.
pub struct VxiV2Writer {
    row_count: u32,
    dict: DictV2Builder,
    terms: TermsV2Builder,
    opts: VxiV2WriteOptions,
    properties: BTreeMap<String, String>,
    bloom_bytes: Option<Bytes>,
}

impl VxiV2Writer {
    pub fn new(row_count: u32, opts: VxiV2WriteOptions) -> Result<Self> {
        Ok(Self {
            row_count,
            dict: DictV2Builder::new()?,
            terms: TermsV2Builder::new(row_count)?,
            opts,
            properties: BTreeMap::new(),
            bloom_bytes: None,
        })
    }

    pub fn set_property(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.properties.insert(key.into(), value.into());
    }

    pub fn set_fields(&mut self, fields: &[FieldEntry]) -> Result<()> {
        let json = serde_json::to_string(fields)
            .map_err(|e| VixError::Writer(format!("vxi_v2 serialize fields: {e}")))?;
        self.properties.insert(PROP_FIELDS.to_string(), json);
        Ok(())
    }

    pub fn set_bloom_blob(&mut self, bloom: Bytes, bloom_sections_json: Option<String>) {
        self.bloom_bytes = Some(bloom);
        if let Some(sec) = bloom_sections_json {
            self.properties
                .insert(PROP_BLOOM_SECTIONS.to_string(), sec);
        }
    }

    /// Push one sorted composite key `{fid u16 BE}{token}` and its ascending unique `doc_ids`.
    pub fn push_term(&mut self, key: &[u8], doc_ids: &[u32]) -> Result<()> {
        let _ord = self.dict.push_key(key)?;
        self.terms.push_term_postings(doc_ids)?;
        Ok(())
    }

    /// Finalize into a `layout_gen = 3` Puffin `.vxi` container.
    ///
    /// Blob order is cold -> hot so `dict_v3` and `terms_dir_v2` sit immediately before
    /// the zstd Puffin footer for 1-RTT 128 KiB fat-tail opens.
    pub fn finish(mut self) -> Result<VxiV2Finished> {
        let (dict_blocks, dict_index, term_count) = self.dict.finish()?;
        let (terms_bytes_vec, terms_dir_vec, plist_bytes_vec) = self.terms.finish()?;

        let plist_bytes = plist_bytes_vec.len();
        let dict_blocks_bytes = dict_blocks.len();
        let terms_bytes = terms_bytes_vec.len() + terms_dir_vec.len();
        let bloom_bytes = self.bloom_bytes.as_ref().map_or(0, Bytes::len);
        let dict_index_bytes = dict_index.len();

        self.properties
            .insert(PROP_VERSION.to_string(), VIX_FORMAT_VERSION.to_string());
        self.properties
            .insert(PROP_KEY_LAYOUT.to_string(), KEY_LAYOUT_FID_V2.to_string());
        self.properties.insert(
            PROP_DICT_LAYOUT.to_string(),
            DICT_LAYOUT_BLOCKS_V2.to_string(),
        );
        self.properties
            .insert(PROP_LAYOUT_GEN.to_string(), LAYOUT_GEN_VXI_V2.to_string());
        self.properties
            .insert(PROP_ROW_COUNT.to_string(), self.row_count.to_string());
        self.properties
            .insert(PROP_TERM_COUNT.to_string(), term_count.to_string());

        let mut blobs: Vec<(&'static str, &'static str, BlobPart)> = Vec::with_capacity(6);
        if !plist_bytes_vec.is_empty() {
            blobs.push((
                BLOB_TYPE_PLIST_V2,
                BLOB_TAG_PLIST_V2,
                BlobPart::Mem(plist_bytes_vec),
            ));
        }
        if !dict_blocks.is_empty() {
            blobs.push((
                BLOB_TYPE_DICT_BLOCKS_V2,
                BLOB_TAG_DICT_BLOCKS_V2,
                BlobPart::Mem(dict_blocks),
            ));
        }
        if let Some(bloom) = self.bloom_bytes {
            blobs.push((BLOB_TYPE_BLOOM, BLOB_TAG_BLOOM, BlobPart::Shared(bloom)));
        }
        if !terms_bytes_vec.is_empty() {
            blobs.push((
                BLOB_TYPE_TERMS_V2,
                BLOB_TAG_TERMS_V2,
                BlobPart::Mem(terms_bytes_vec),
            ));
        }
        if !dict_index.is_empty() {
            blobs.push((
                BLOB_TYPE_DICT_V3,
                BLOB_TAG_DICT_V3,
                BlobPart::Mem(dict_index),
            ));
        }
        if !terms_dir_vec.is_empty() {
            blobs.push((
                BLOB_TYPE_TERMS_DIR_V2,
                BLOB_TAG_TERMS_DIR_V2,
                BlobPart::Mem(terms_dir_vec),
            ));
        }

        let sidecar_bytes = build_container_parts(
            self.properties.into_iter().collect(),
            blobs,
            self.opts.compress_footer,
            SidecarMetaMode::Off,
        )?;
        Ok(VxiV2Finished {
            sidecar_bytes,
            row_count: self.row_count,
            term_count,
            plist_bytes,
            dict_blocks_bytes,
            terms_bytes,
            bloom_bytes,
            dict_index_bytes,
        })
    }
}

/// Convert any existing `.vxi` v1 (`layout_gen = 1/2`) sidecar into an exact, bit-for-bit
/// equivalent `.vxi` v2 (`layout_gen = 3`) sidecar by streaming every `(term, doc_ids)` from
/// `v1_reader` and preserving its properties, field table, `data_footer_v1`, and `bloom` blob.
pub fn convert_vxi_v1_to_v2(
    v1_reader: &VixReader,
    v1_sidecar_bytes: Bytes,
) -> Result<VxiV2Finished> {
    let container = parse_container(&v1_sidecar_bytes)?;
    let mut properties = container.properties.clone();
    if !properties.contains_key(PROP_FIELDS)
        && let Some(meta) = container
            .meta
            .as_ref()
            .map(crate::sidecar_meta::SidecarMeta::read)
            .transpose()?
            .flatten()
    {
        meta.restore_json_tables(&mut properties)?;
    }

    let row_count = u32::try_from(v1_reader.row_count())
        .map_err(|_| VixError::Writer("row_count exceeds u32".into()))?;
    let mut writer = VxiV2Writer::new(row_count, VxiV2WriteOptions::default())?;
    for (k, v) in &properties {
        if k != PROP_LAYOUT_GEN
            && k != PROP_DICT_LAYOUT
            && k != "dict_field_pages_v1"
            && k != "plist_min_docs"
        {
            writer.set_property(k.clone(), v.clone());
        }
    }
    if let Some(bloom_handle) = container.bloom {
        let bloom_bytes = bloom_handle.bytes()?;
        writer.set_bloom_blob(bloom_bytes, properties.get(PROP_BLOOM_SECTIONS).cloned());
    }

    v1_reader
        .for_each_term(&mut |key, _doc_count, doc_ids| {
            writer.push_term(key, doc_ids)?;
            Ok(())
        })
        .map_err(|e| VixError::Writer(format!("convert v1->v2 walk: {e:#}")))?;

    writer.finish()
}

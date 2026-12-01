//! The binary sidecar metadata blob (`o2-vix-meta-v1`) against the JSON
//! properties it mirrors: a reader must answer the same whether a sidecar
//! keeps the JSON tables alone, the blob next to them, or the blob alone.
use arrow::{
    array::{Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema},
};

use super::*;
use crate::{
    BytesRangeSource, FileBloomProbe, VixQuery,
    container::{PROP_COLUMNS, PROP_DATA_FOOTER, PROP_DICT_FIELD_PAGES, parse_container},
    sidecar_meta::BLOB_TYPE_META,
};

const ROWS: usize = 4096;

/// What a sidecar stores of its open-time tables.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Stored {
    Json,
    BlobAndJson,
    BlobOnly,
}

impl Stored {
    fn switches(self) -> (bool, bool) {
        match self {
            Stored::Json => (false, false),
            Stored::BlobAndJson => (true, false),
            Stored::BlobOnly => (true, true),
        }
    }
}

/// A data object and its sidecar.
fn build(stored: Stored) -> (Bytes, Bytes) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("service", DataType::Utf8, false),
        Field::new("level", DataType::Utf8, true),
    ]));
    let services: Vec<String> = (0..ROWS)
        .map(|i| format!("service-{:04}", i % 512))
        .collect();
    let levels: Vec<Option<&str>> = (0..ROWS)
        .map(|i| match i % 3 {
            0 => Some("info"),
            1 => Some("warn"),
            _ => None,
        })
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..ROWS).map(|i| i as i64 + 1),
            )),
            Arc::new(StringArray::from_iter_values(&services)),
            Arc::new(StringArray::from(levels)),
        ],
    )
    .unwrap();
    let (sidecar_meta_fb, sidecar_meta_only) = stored.switches();
    let mut writer = crate::VixWriter::new(
        &schema,
        crate::VixWriterOptions {
            sidecar_tail_zstd: true,
            sidecar_meta_fb,
            sidecar_meta_only,
            encode_threads: 1,
            ..Default::default()
        },
        false,
    );
    writer
        .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; ROWS]), None)
        .unwrap();
    let (data, index) = writer.finish().unwrap();
    (Bytes::from(data), Bytes::from(index.unwrap()))
}

fn try_open_whole(data: &Bytes, index: &Bytes) -> anyhow::Result<VixReader> {
    VixReader::open_with_index(data.clone(), Some(index.clone()))
}

fn try_open_ranged(data: &Bytes, index: &Bytes) -> anyhow::Result<VixReader> {
    VixReader::open_ranged_with_index_sidecar_first(
        BytesRangeSource::new("data", data.clone()),
        Some(BytesRangeSource::new("index", index.clone())),
        true,
    )
}

fn open_whole(data: &Bytes, index: &Bytes) -> VixReader {
    try_open_whole(data, index).unwrap()
}

fn open_ranged(data: &Bytes, index: &Bytes) -> VixReader {
    try_open_ranged(data, index).unwrap()
}

/// A ranged open whose eager tail covers the footer but no blob before it.
fn open_smallest_tail(data: &Bytes, index: &Bytes) -> VixReader {
    VixReader::open_ranged_with_index_tail(
        BytesRangeSource::new("data", data.clone()),
        Some(BytesRangeSource::new("index", index.clone())),
        1,
    )
    .unwrap()
}

/// Byte range of the metadata blob inside a sidecar.
fn meta_blob_range(index: &Bytes) -> std::ops::Range<usize> {
    let footer = puffin::reader::parse_puffin_footer_from_bytes(index).unwrap();
    let blob = footer
        .blobs
        .iter()
        .find(|blob| blob.blob_type == BLOB_TYPE_META)
        .expect("sidecar carries the metadata blob");
    let range = blob.get_offset(None);
    range.start as usize..range.end as usize
}

/// `index` with its metadata blob overwritten.
fn damage_meta_blob(index: &Bytes) -> Bytes {
    let range = meta_blob_range(index);
    let mut damaged = index.to_vec();
    damaged[range].fill(0xFF);
    Bytes::from(damaged)
}

fn repack_options(stored: Stored, add_blooms: bool) -> crate::SidecarRepackOptions {
    let (sidecar_meta_fb, sidecar_meta_only) = stored.switches();
    crate::SidecarRepackOptions {
        sidecar_tail_zstd: true,
        sidecar_meta_fb,
        sidecar_meta_only,
        auto_bloom: if add_blooms {
            crate::bloom::AutoBloomPolicy {
                min_distinct: 100,
                max_ratio: 0.25,
                max_data_pct: 100.0,
            }
        } else {
            crate::bloom::AutoBloomPolicy {
                min_distinct: 0,
                max_ratio: 0.0,
                max_data_pct: 0.0,
            }
        },
        bloom_fpp: 0.001,
    }
}

fn repack(data: &Bytes, index: &Bytes, opts: &crate::SidecarRepackOptions) -> Bytes {
    Bytes::from(
        crate::repack_sidecar(
            BytesRangeSource::new("data", data.clone()),
            BytesRangeSource::new("index", index.clone()),
            opts,
        )
        .unwrap()
        .sidecar,
    )
}

/// Everything a query or a merge reads from the open-time tables.
fn observe(reader: &VixReader) -> Vec<String> {
    let mut seen = vec![
        format!("names={:?}", reader.field_names().collect::<Vec<_>>()),
        format!("term_fields={:?}", reader.term_fields().collect::<Vec<_>>()),
        format!("term_names={:?}", reader.term_field_names()),
        format!("bloomed={:?}", reader.bloomed_fields().collect::<Vec<_>>()),
        format!(
            "bloom_only={:?}",
            reader.bloom_only_fields().collect::<Vec<_>>()
        ),
        format!(
            "entries={:?}",
            reader
                .field_entries()
                .iter()
                .map(|entry| (entry.name.as_str(), entry.types.0))
                .collect::<Vec<_>>()
        ),
        format!("columns={:?}", reader.column_presence().unwrap()),
        format!(
            "pages={:?}",
            reader.dict_field_pages.as_ref().map(|pages| (
                pages.block_count,
                pages
                    .pages
                    .iter()
                    .map(|page| (
                        page.field_id,
                        page.first_block,
                        page.block_end,
                        page.keys_start,
                        page.keys_end
                    ))
                    .collect::<Vec<_>>()
            ))
        ),
    ];
    for field in ["service", "level", "_timestamp", "absent"] {
        seen.push(format!(
            "{field}: id={:?} has={} term={} cs={}",
            reader.field_id(field),
            reader.has_field(field),
            reader.has_term_capability(field),
            reader.has_column_store_field(field),
        ));
    }
    for (field, token) in [
        ("service", "service-0017"),
        ("service", "service-9999"),
        ("level", "warn"),
    ] {
        let query = VixQuery::Exact {
            field: field.into(),
            token: token.as_bytes().to_vec(),
        };
        seen.push(format!(
            "{field}={token}: count={} bits={}",
            reader.count(&query).unwrap(),
            reader.eval(&query).unwrap().count_set_bits()
        ));
    }
    seen
}

#[test]
fn binary_metadata_answers_like_the_json_properties() {
    let (json_data, json_index) = build(Stored::Json);
    for stored in [Stored::BlobAndJson, Stored::BlobOnly] {
        let (data, index) = build(stored);
        assert_eq!(
            json_data, data,
            "{stored:?}: the data object does not change"
        );
        for open in [open_whole, open_ranged] {
            let json = open(&json_data, &json_index);
            let blob = open(&data, &index);
            assert!(json.sidecar_meta.is_none());
            assert!(matches!(json.fields, FieldTable::Owned(_)));
            assert!(blob.sidecar_meta.is_some(), "{stored:?}");
            assert!(matches!(blob.fields, FieldTable::Flat(_)), "{stored:?}");
            assert!(
                matches!(blob.columns_source, ColumnsSource::Flat(_)),
                "{stored:?}"
            );
            assert_eq!(observe(&blob), observe(&json), "{stored:?}");
            assert_eq!(
                blob.column_presence().unwrap().len(),
                3,
                "_timestamp, service, level"
            );
        }
    }
}

#[test]
fn json_properties_stay_for_readers_without_the_blob() {
    let (_, json_index) = build(Stored::Json);
    let (_, fb_index) = build(Stored::BlobAndJson);
    assert!(fb_index.len() > json_index.len());
    let json = parse_container(&json_index).unwrap();
    let fb = parse_container(&fb_index).unwrap();
    assert!(json.meta.is_none());
    assert!(fb.meta.is_some());
    // A reader that skips the unknown blob sees exactly the old sidecar.
    assert_eq!(fb.properties, json.properties);
    for property in [PROP_FIELDS, PROP_DICT_FIELD_PAGES, PROP_DATA_FOOTER] {
        assert!(fb.properties.contains_key(property), "{property}");
    }
}

#[test]
fn a_blob_only_sidecar_drops_exactly_the_tables_the_blob_carries() {
    let (_, json_index) = build(Stored::Json);
    let (_, fb_index) = build(Stored::BlobAndJson);
    let (_, only_index) = build(Stored::BlobOnly);
    assert!(only_index.len() < fb_index.len());
    let json = parse_container(&json_index).unwrap();
    let only = parse_container(&only_index).unwrap();
    assert!(only.meta.is_some());
    for property in [PROP_FIELDS, PROP_DICT_FIELD_PAGES] {
        assert!(json.properties.contains_key(property), "{property}");
        assert!(!only.properties.contains_key(property), "{property}");
    }

    // The embedded data footer stays, without its `columns` list only.
    let footer = |properties: &std::collections::BTreeMap<String, String>| {
        serde_json::from_str::<serde_json::Value>(&properties[PROP_DATA_FOOTER]).unwrap()
    };
    let mut expected_footer = footer(&json.properties);
    assert!(
        expected_footer["properties"]
            .as_object_mut()
            .unwrap()
            .remove(PROP_COLUMNS)
            .is_some()
    );
    assert_eq!(footer(&only.properties), expected_footer);

    // Every other property is untouched.
    let rest = |properties: &std::collections::BTreeMap<String, String>| {
        let mut rest = properties.clone();
        for property in [PROP_FIELDS, PROP_DICT_FIELD_PAGES, PROP_DATA_FOOTER] {
            rest.remove(property);
        }
        rest
    };
    assert_eq!(rest(&only.properties), rest(&json.properties));
}

#[test]
fn unreadable_metadata_blob_falls_back_to_the_json_properties() {
    let (data, index) = build(Stored::BlobAndJson);
    let expected = observe(&open_whole(&data, &index));
    let damaged = damage_meta_blob(&index);
    for open in [open_whole, open_ranged] {
        let reader = open(&data, &damaged);
        assert!(reader.sidecar_meta.is_none());
        assert!(matches!(reader.fields, FieldTable::Owned(_)));
        assert!(matches!(reader.columns_source, ColumnsSource::Json(_)));
        assert_eq!(observe(&reader), expected);
    }
}

#[test]
fn unreadable_metadata_blob_fails_a_blob_only_sidecar() {
    let (data, index) = build(Stored::BlobOnly);
    let damaged = damage_meta_blob(&index);
    for open in [try_open_whole, try_open_ranged] {
        let error = match open(&data, &damaged) {
            Ok(_) => panic!("a blob-only sidecar opened without its tables"),
            Err(error) => format!("{error:#}"),
        };
        assert!(error.contains("sidecar meta blob"), "{error}");
    }
    assert!(FileBloomProbe::open_sidecar(BytesRangeSource::new("index", damaged)).is_err());
}

#[test]
fn a_blob_outside_the_eager_tail_is_fetched_only_when_it_is_the_only_copy() {
    let (data, index) = build(Stored::BlobAndJson);
    let expected = observe(&open_whole(&data, &index));
    let reader = open_smallest_tail(&data, &index);
    assert!(reader.sidecar_meta.is_none());
    assert_eq!(observe(&reader), expected);

    let (data, index) = build(Stored::BlobOnly);
    let reader = open_smallest_tail(&data, &index);
    assert!(reader.sidecar_meta.is_some());
    assert!(matches!(reader.fields, FieldTable::Flat(_)));
    assert_eq!(observe(&reader), expected);
}

#[test]
fn repack_writes_the_blob_from_the_repacked_properties() {
    let (data, json_index) = build(Stored::Json);
    for stored in [Stored::BlobAndJson, Stored::BlobOnly] {
        // The repack may add per-field blooms: the blob must carry the fields
        // table the repack wrote, not the input's.
        let with_json = repack(
            &data,
            &json_index,
            &repack_options(Stored::BlobAndJson, true),
        );
        let via_json = observe(&open_whole(&data, &damage_meta_blob(&with_json)));
        let repacked = repack(&data, &json_index, &repack_options(stored, true));
        let reader = open_whole(&data, &repacked);
        assert!(reader.sidecar_meta.is_some(), "{stored:?}");
        assert_eq!(observe(&reader), via_json, "{stored:?}");
    }
}

#[test]
fn repack_of_a_blob_only_sidecar_restores_or_keeps_the_tables() {
    let (data, json_index) = build(Stored::Json);
    let (_, only_index) = build(Stored::BlobOnly);
    let expected = observe(&open_whole(&data, &json_index));

    // Back to JSON properties: byte for byte what a repack of the JSON
    // sidecar produces, for each target.
    for target in [Stored::Json, Stored::BlobAndJson, Stored::BlobOnly] {
        let opts = repack_options(target, false);
        let from_only = repack(&data, &only_index, &opts);
        let from_json = repack(&data, &json_index, &opts);
        assert_eq!(from_only, from_json, "{target:?}");
        for open in [open_whole, open_ranged] {
            assert_eq!(observe(&open(&data, &from_only)), expected, "{target:?}");
        }
    }
}

#[test]
fn bloom_probe_reads_the_fields_table_of_every_form() {
    let entries = |index: &Bytes| -> Vec<(String, u16)> {
        FileBloomProbe::open_sidecar(BytesRangeSource::new("index", index.clone()))
            .unwrap()
            .field_entries()
            .iter()
            .map(|entry| (entry.name.clone(), entry.types.0))
            .collect()
    };
    let (_, json_index) = build(Stored::Json);
    let expected = entries(&json_index);
    assert!(!expected.is_empty());
    for stored in [Stored::BlobAndJson, Stored::BlobOnly] {
        let (_, index) = build(stored);
        assert_eq!(entries(&index), expected, "{stored:?}");
    }
}

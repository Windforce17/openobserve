//! Repack sample sidecars in each metadata form, for an A/B measurement that
//! differs in nothing else: `json` (JSON properties only), `fb` (the binary
//! metadata blob next to them) and `fbonly` (the blob alone).
//! Usage: sidecar_meta_repack MANIFEST.json OUT_DIR
//! Writes OUT_DIR/{json,fb,fbonly}/<name>.vxi and OUT_DIR/manifest-<variant>.json.
use std::{fs, path::Path};

use anyhow::{Context, ensure};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use vortex_index::{
    BytesRangeSource, SidecarRepackOptions, bloom::AutoBloomPolicy, repack_sidecar,
};

#[derive(Deserialize, Serialize, Clone)]
struct Sample {
    sample: usize,
    data_path: String,
    index_path: String,
}

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(args.len() == 3, "expected MANIFEST.json OUT_DIR");
    let samples: Vec<Sample> = serde_json::from_reader(fs::File::open(&args[1])?)?;
    let out = Path::new(&args[2]);
    for (variant, sidecar_meta_fb, sidecar_meta_only) in [
        ("json", false, false),
        ("fb", true, false),
        ("fbonly", true, true),
    ] {
        let dir = out.join(variant);
        fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        let mut manifest = Vec::with_capacity(samples.len());
        for sample in &samples {
            let data =
                Bytes::from(fs::read(&sample.data_path).with_context(|| sample.data_path.clone())?);
            let index = Bytes::from(
                fs::read(&sample.index_path).with_context(|| sample.index_path.clone())?,
            );
            let opts = SidecarRepackOptions {
                sidecar_tail_zstd: true,
                sidecar_meta_fb,
                sidecar_meta_only,
                // disabled policy: the repack changes the envelope only
                auto_bloom: AutoBloomPolicy {
                    min_distinct: 0,
                    max_ratio: 0.0,
                    max_data_pct: 0.0,
                },
                bloom_fpp: 0.001,
            };
            let repack = repack_sidecar(
                BytesRangeSource::new("data", data),
                BytesRangeSource::new("index", index.clone()),
                &opts,
            )?;
            ensure!(
                repack.added_sections.is_empty(),
                "repack added bloom sections to {}",
                sample.index_path
            );
            let name = Path::new(&sample.index_path)
                .file_name()
                .context("index path has no file name")?;
            let path = dir.join(name);
            fs::write(&path, &repack.sidecar).with_context(|| path.display().to_string())?;
            println!(
                "{variant} sample={} input={} output={}",
                sample.sample,
                index.len(),
                repack.sidecar.len()
            );
            manifest.push(Sample {
                index_path: path.to_string_lossy().into_owned(),
                ..sample.clone()
            });
        }
        let path = out.join(format!("manifest-{variant}.json"));
        serde_json::to_writer_pretty(fs::File::create(&path)?, &manifest)?;
    }
    Ok(())
}

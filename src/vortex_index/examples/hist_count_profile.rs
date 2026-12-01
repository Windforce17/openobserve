//! Profiling harness for the per-file cost of a filtered histogram/count on local sidecars.
//! Usage: hist_count_profile MANIFEST.json FIELD TOKEN TAIL_BYTES REPEATS THREADS
//! Every iteration opens a fresh ranged reader (sidecar first) and runs `count(Exact)`,
//! the same calls `search_vix_index` makes for a one-bucket file. Local pages are warm,
//! so this isolates CPU; run under `perf record -g` for a function-level profile.
use std::{
    fs::File,
    ops::Range,
    os::unix::fs::FileExt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use anyhow::{Context, ensure};
use bytes::Bytes;
use futures::future::BoxFuture;
use serde::Deserialize;
use vortex_index::{VixQuery, VixRangeSource, VixReader, set_tail_fetch_size};

#[derive(Deserialize)]
struct Sample {
    data_path: String,
    index_path: String,
}

#[derive(Default)]
struct Io {
    reads: AtomicU64,
    bytes: AtomicU64,
}

struct Source {
    file: Arc<File>,
    len: u64,
    io: Arc<Io>,
}

impl Source {
    fn open(path: &str, io: &Arc<Io>) -> anyhow::Result<Arc<dyn VixRangeSource>> {
        let file = File::open(path).with_context(|| format!("open {path}"))?;
        Ok(Arc::new(Self {
            len: file.metadata()?.len(),
            file: Arc::new(file),
            io: Arc::clone(io),
        }))
    }
}

impl VixRangeSource for Source {
    fn len(&self) -> u64 {
        self.len
    }

    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let read = self.fetch_many(vec![range]);
        Box::pin(async move { Ok(read.await?.remove(0)) })
    }

    fn fetch_many(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        let file = Arc::clone(&self.file);
        let io = Arc::clone(&self.io);
        Box::pin(async move {
            let mut out = Vec::with_capacity(ranges.len());
            for range in ranges {
                let mut bytes = vec![0; usize::try_from(range.end - range.start)?];
                file.read_exact_at(&mut bytes, range.start)
                    .with_context(|| format!("read {range:?}"))?;
                io.reads.fetch_add(1, Ordering::Relaxed);
                io.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                out.push(Bytes::from(bytes));
            }
            Ok(out)
        })
    }
}

#[repr(C)]
struct Timespec {
    seconds: i64,
    nanos: i64,
}

unsafe extern "C" {
    fn clock_gettime(clock: i32, time: *mut Timespec) -> i32;
}

/// CPU time of the whole process (includes Vortex worker threads).
fn cpu_ns() -> anyhow::Result<u64> {
    const CLOCK_PROCESS_CPUTIME_ID: i32 = 2;
    let mut value = Timespec {
        seconds: 0,
        nanos: 0,
    };
    // SAFETY: clock_gettime receives a valid writable timespec for this call.
    ensure!(
        unsafe { clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &mut value) } == 0,
        "process CPU clock failed"
    );
    Ok(u64::try_from(value.seconds)? * 1_000_000_000 + u64::try_from(value.nanos)?)
}

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(
        args.len() == 7,
        "expected MANIFEST.json FIELD TOKEN TAIL_BYTES REPEATS THREADS"
    );
    let samples: Arc<Vec<Sample>> = Arc::new(serde_json::from_reader(File::open(&args[1])?)?);
    let (field, token) = (args[2].clone(), args[3].as_bytes().to_vec());
    set_tail_fetch_size(args[4].parse()?);
    let repeats: usize = args[5].parse()?;
    let threads: usize = args[6].parse()?;
    let io = Arc::new(Io::default());
    let wall = Instant::now();
    let cpu = cpu_ns()?;
    let workers: Vec<_> = (0..threads)
        .map(|_| {
            let (samples, field, token, io) = (
                Arc::clone(&samples),
                field.clone(),
                token.clone(),
                Arc::clone(&io),
            );
            std::thread::spawn(move || -> anyhow::Result<u64> {
                let mut hits = 0;
                for _ in 0..repeats {
                    for sample in samples.iter() {
                        let reader = VixReader::open_ranged_with_index_sidecar_first(
                            Source::open(&sample.data_path, &io)?,
                            Some(Source::open(&sample.index_path, &io)?),
                            true,
                        )?;
                        hits += reader.count(&VixQuery::Exact {
                            field: field.clone(),
                            token: token.clone(),
                        })?;
                    }
                }
                Ok(hits)
            })
        })
        .collect();
    let mut hits = 0;
    for worker in workers {
        hits += worker
            .join()
            .map_err(|_| anyhow::anyhow!("worker thread panicked"))??;
    }
    let files = (threads * repeats * samples.len()) as f64;
    println!(
        "threads={threads} files={files} hits={hits} cpu_ms/file={:.2} wall_s={:.2} files/s={:.0} reads/file={:.2} bytes/file={:.0}",
        (cpu_ns()? - cpu) as f64 / files / 1e6,
        wall.elapsed().as_secs_f64(),
        files / wall.elapsed().as_secs_f64(),
        io.reads.load(Ordering::Relaxed) as f64 / files,
        io.bytes.load(Ordering::Relaxed) as f64 / files,
    );
    Ok(())
}

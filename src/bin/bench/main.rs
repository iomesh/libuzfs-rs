use futures::future::join_all;
use rand::{rngs::SmallRng, Rng, RngCore, SeedableRng};
use std::{
    env, io,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::sync::Barrier;
use uzfs::*;

const MIB: u64 = 1 << 20;
const RANDOM_IO: u64 = 4096;
const DATASET: &str = "uzfsbench/ds";
const USAGE: &str = "uzfs-bench <absolute-device-or-file> [--create] [--block-kib 8|64|256] \
    [--workers 48] [--file-mib 4096] [--random-secs 60] [--warmup-secs 5]\n\
    --create allows formatting the target. Only use a dedicated, disposable device or file.";

struct Options {
    device: String,
    create: bool,
    blocks: Vec<u32>,
    workers: usize,
    file_size: u64,
    random_time: Duration,
    warmup: Duration,
}

impl Options {
    fn parse() -> Result<Self, &'static str> {
        let mut args = env::args().skip(1);
        let device = args.next().ok_or(USAGE)?;
        if !std::path::Path::new(&device).is_absolute() {
            return Err(USAGE);
        }
        let mut cfg = Self {
            device,
            create: false,
            blocks: vec![8, 64, 256],
            workers: 48,
            file_size: 4096 * MIB,
            random_time: Duration::from_secs(60),
            warmup: Duration::from_secs(5),
        };
        while let Some(flag) = args.next() {
            if flag == "--create" {
                cfg.create = true;
                continue;
            }
            let arg = args.next().ok_or(USAGE)?;
            let number = || arg.parse::<u64>().map_err(|_| USAGE);
            match flag.as_str() {
                "--block-kib" => match number()? {
                    n @ (8 | 64 | 256) => cfg.blocks = vec![n as u32],
                    _ => return Err(USAGE),
                },
                "--workers" => cfg.workers = number()?.try_into().map_err(|_| USAGE)?,
                "--file-mib" => cfg.file_size = number()?.checked_mul(MIB).ok_or(USAGE)?,
                "--random-secs" => cfg.random_time = Duration::from_secs(number()?),
                "--warmup-secs" => cfg.warmup = Duration::from_secs(number()?),
                _ => return Err(USAGE),
            }
        }
        if cfg.workers == 0 || cfg.file_size == 0 || cfg.random_time.is_zero() {
            return Err(USAGE);
        }
        Ok(cfg)
    }
}

#[derive(Clone, Copy, Debug)]
enum Op {
    SeqWrite,
    SeqRead,
    RandRead,
    RandWrite,
}

impl Op {
    fn random(self) -> bool {
        matches!(self, Self::RandRead | Self::RandWrite)
    }

    fn size(self) -> u64 {
        if self.random() {
            RANDOM_IO
        } else {
            MIB
        }
    }
}

struct Samples {
    elapsed: Duration,
    latency_us: Vec<u32>,
}

struct StartGate {
    ready: Barrier,
    time: OnceLock<Instant>,
}

#[derive(Clone, Copy)]
struct Phase {
    op: Op,
    file_size: u64,
    warmup: Duration,
    random_time: Duration,
}

impl Phase {
    async fn worker(
        self,
        id: usize,
        ds: Arc<Dataset>,
        hdl: Arc<InodeHandle>,
        gate: Arc<StartGate>,
    ) -> io::Result<Samples> {
        let size = self.op.size();
        let write = matches!(self.op, Op::SeqWrite | Op::RandWrite);
        let mut data = if write {
            vec![0; size as usize]
        } else {
            Vec::new()
        };
        // Separate position and content streams, reproducible across configurations.
        let seed = (self.op as u64) << 32 | id as u64;
        let mut positions = SmallRng::seed_from_u64(seed);
        let mut payload = SmallRng::seed_from_u64(!seed);
        let mut latency_us = Vec::with_capacity(8192);
        let mut offset = 0;
        gate.ready.wait().await;
        let start = *gate.time.get_or_init(Instant::now) + self.warmup;
        let deadline = start + self.random_time;
        let mut completed = 0usize;
        loop {
            if self.op.random() {
                if Instant::now() >= deadline {
                    break;
                }
                offset = positions.gen_range(0..self.file_size / size) * size;
            } else if offset == self.file_size {
                break;
            }
            if write {
                payload.fill_bytes(&mut data);
            }
            let before = Instant::now();
            if write {
                ds.write_object(&hdl, offset, true, vec![&data]).await?;
            } else {
                let buf = ds.read_object_zero_copy(&hdl, offset, size).await?;
                if buf.as_slices().iter().map(|s| s.len()).sum::<usize>() != size as usize {
                    return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
                }
            }
            if before >= start {
                latency_us.push(before.elapsed().as_micros().min(u32::MAX as u128) as u32);
            }
            // An ARC hit can complete without yielding to the buffer releaser.
            completed += 1;
            if !write && completed % 32 == 0 {
                tokio::task::yield_now().await;
            }
            if !self.op.random() {
                offset += size;
                if id == 0 && offset % (512 * MIB) == 0 {
                    eprintln!(
                        "{:?} worker 0: {} MiB in {:.1}s",
                        self.op,
                        offset / MIB,
                        start.elapsed().as_secs_f64()
                    );
                }
            }
        }
        Ok(Samples {
            elapsed: start.elapsed(),
            latency_us,
        })
    }
}

async fn phase(
    cfg: &Options,
    ds: &Arc<Dataset>,
    handles: &[Arc<InodeHandle>],
    block_kib: u32,
    op: Op,
) -> io::Result<()> {
    eprintln!("Starting {op:?} block={block_kib} KiB checksum=false");
    let phase = Phase {
        op,
        file_size: cfg.file_size,
        warmup: if op.random() {
            cfg.warmup
        } else {
            Duration::ZERO
        },
        random_time: cfg.random_time,
    };
    let gate = Arc::new(StartGate {
        ready: Barrier::new(handles.len()),
        time: OnceLock::new(),
    });
    let tasks = handles
        .iter()
        .enumerate()
        .map(|(id, hdl)| tokio::spawn(phase.worker(id, ds.clone(), hdl.clone(), gate.clone())));
    // Finish all in-flight operations, even on error. A uZFS coroutine cannot be cancelled.
    let results = join_all(tasks).await;
    let mut elapsed = Duration::ZERO;
    let mut samples = Vec::new();
    for result in results {
        let s = result??;
        if s.latency_us.is_empty() {
            return Err(io::Error::other("worker completed no measured I/O"));
        }
        elapsed = elapsed.max(s.elapsed);
        samples.extend(s.latency_us);
    }
    let secs = elapsed.as_secs_f64();
    let iops = samples.len() as f64 / secs;
    let mib_s = iops * op.size() as f64 / MIB as f64;
    let avg = samples.iter().map(|&us| u64::from(us)).sum::<u64>() as f64 / samples.len() as f64;
    samples.sort_unstable();
    let p99 = samples[(samples.len() * 99 - 1) / 100];
    println!(
        "RESULT,{block_kib},false,{op:?},{},{},{},{},{secs:.3},{iops:.2},{mib_s:.2},{avg:.2},{p99}",
        cfg.workers,
        cfg.file_size / MIB,
        op.size(),
        samples.len()
    );
    Ok(())
}

async fn workload(cfg: &Options, ds: &Arc<Dataset>, block_kib: u32) -> io::Result<()> {
    let (_, available, _, _) = ds.space().await;
    let needed = cfg
        .file_size
        .checked_mul(cfg.workers as u64)
        .ok_or(io::ErrorKind::InvalidInput)?;
    if available <= needed {
        return Err(io::Error::other(format!(
            "need {needed} bytes plus metadata, available {available}"
        )));
    }
    let (objects, gen) = ds.create_objects(cfg.workers).await?;
    let mut handles = Vec::with_capacity(objects.len());
    for obj in objects {
        handles.push(Arc::new(ds.get_inode_handle(obj, gen, true).await?));
    }
    let run = async {
        // The sequential sync write is also the full prefill for both read workloads.
        for op in [Op::SeqWrite, Op::SeqRead, Op::RandRead, Op::RandWrite] {
            phase(cfg, ds, &handles, block_kib, op).await?;
            if matches!(op, Op::SeqWrite) {
                ds.wait_synced().await;
                for hdl in &handles {
                    let attr = ds.get_object_attr(hdl).await?;
                    let info = ds.stat_object(hdl.ino).await?;
                    if attr.size != cfg.file_size
                        || attr.blksize != block_kib << 10
                        || info.doi_metadata_block_size != (block_kib * 2).min(128) << 10
                    {
                        return Err(io::Error::other("unexpected file size or block layout"));
                    }
                }
            }
        }
        Ok(())
    }
    .await;
    ds.wait_synced().await;
    eprintln!("Removing {} benchmark objects", handles.len());
    for hdl in handles {
        let mut hdl = Arc::try_unwrap(hdl).unwrap();
        let deleted = ds.delete_object(&mut hdl).await;
        ds.release_inode_handle(&mut hdl).await;
        deleted?;
    }
    ds.wait_synced().await;
    run
}

async fn matrix(cfg: &Options) -> io::Result<()> {
    println!("HEADER,block_kib,checksum,op,workers,file_mib,io_bytes,operations,seconds,iops,mib_s,avg_us,p99_us");
    let mut create = cfg.create;
    for &block_kib in &cfg.blocks {
        let ds = Arc::new(
            Dataset::init(
                DATASET,
                &cfg.device,
                DatasetType::Data,
                block_kib << 10,
                !create,
                None,
            )
            .await?,
        );
        create = false;
        let result = workload(cfg, &ds, block_kib).await;
        ds.close().await?;
        result?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let cfg = Options::parse().unwrap_or_else(|msg| {
        eprintln!("{msg}");
        std::process::exit(2);
    });
    uzfs_env_init().await;
    config_uzfs(4 << 30, 10);
    let result = matrix(&cfg).await;
    uzfs_env_fini().await;
    result
}

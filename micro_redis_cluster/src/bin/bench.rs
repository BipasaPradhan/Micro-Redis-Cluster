//! Experiment 3: latency of moving and non-moving keys while a node is added

use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use hdrhistogram::Histogram;
use micro_redis_cluster::protocol::{Client, Frame};
use micro_redis_cluster::router::fetch_ring;
use tokio::time::Instant;

#[derive(Parser, Debug)]
#[command(
    name = "bench",
    about = "Latency of moving vs non-moving keys during add-node"
)]
struct Args {
    /// Router address repeated to spread clients over several routers
    #[arg(long = "router", required = true)]
    routers: Vec<String>,

    /// The coordinator's address
    #[arg(long, default_value = "127.0.0.1:7400")]
    coordinator: String,

    /// The running, empty node to add during the run
    #[arg(long)]
    add_node: String,

    /// Concurrent clients (one connection each)
    #[arg(long, default_value_t = 32)]
    clients: usize,

    /// Number of distinct string keys
    #[arg(long, default_value_t = 200_000)]
    keys: usize,

    /// Bytes per value
    #[arg(long, default_value_t = 100)]
    value_size: usize,

    /// Seconds of traffic before the node is added
    #[arg(long, default_value_t = 5.0)]
    before: f64,

    /// Seconds of traffic after the add has finished
    #[arg(long, default_value_t = 5.0)]
    after: f64,

    /// Directory for the results
    #[arg(long, default_value = "results")]
    out: PathBuf,
}

/// One request, as seen by a client
#[derive(Clone, Copy)]
struct Sample {
    start_us: u64,
    latency_us: u64,
    key: u32,
    write: bool,
    ok: bool,
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

fn key_name(i: u32) -> String {
    format!("bench:{i}")
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    fs::create_dir_all(&args.out)?;
    let value = "x".repeat(args.value_size);

    eprintln!(
        "preloading {} keys of {} bytes...",
        args.keys, args.value_size
    );
    preload(&args, &value).await?;
    let ring_before = fetch_ring(&args.coordinator).await?;
    let predicted = ring_before
        .with_node(&args.add_node)
        .map_err(|e| io::Error::other(e.to_string()))?;
    let moving: Vec<bool> = (0..args.keys as u32)
        .map(|k| {
            let name = key_name(k);
            ring_before.owner(name.as_bytes()) != predicted.owner(name.as_bytes())
        })
        .collect();
    let moving_keys: Arc<Vec<u32>> = Arc::new(
        (0..args.keys as u32)
            .filter(|k| moving[*k as usize])
            .collect(),
    );
    let staying_keys: Arc<Vec<u32>> = Arc::new(
        (0..args.keys as u32)
            .filter(|k| !moving[*k as usize])
            .collect(),
    );
    if moving_keys.is_empty() || staying_keys.is_empty() {
        return Err(io::Error::other(
            "need both moving and non-moving keys; use more keys",
        ));
    }

    let epoch = Instant::now();
    let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut clients = Vec::new();
    for c in 0..args.clients {
        let router = args.routers[c % args.routers.len()].clone();
        // even clients: non-moving keys; odd clients: moving keys
        let keys = if c % 2 == 0 {
            staying_keys.clone()
        } else {
            moving_keys.clone()
        };
        let (value, stopped) = (value.clone(), stopped.clone());
        clients.push(tokio::spawn(async move {
            run_client(c as u64, &router, &keys, &value, epoch, &stopped).await
        }));
    }

    tokio::time::sleep(Duration::from_secs_f64(args.before)).await;
    eprintln!("adding {}...", args.add_node);
    let change_start = epoch.elapsed().as_micros() as u64;
    let reply = Client::connect(&args.coordinator)
        .await?
        .call(&["ADDNODE", args.add_node.as_str()])
        .await?;
    let change_end = epoch.elapsed().as_micros() as u64;
    match &reply {
        Frame::SimpleString(s) => eprintln!("  {}", String::from_utf8_lossy(s)),
        other => return Err(io::Error::other(format!("ADDNODE failed: {other:?}"))),
    }

    tokio::time::sleep(Duration::from_secs_f64(args.after)).await;
    stopped.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut samples = Vec::new();
    for client in clients {
        samples.extend(client.await.map_err(io::Error::other)??);
    }
    let ring_after = fetch_ring(&args.coordinator).await?;
    if ring_after.nodes() != predicted.nodes() {
        return Err(io::Error::other(
            "the ring after the change isn't the one predicted",
        ));
    }

    report(&args, &samples, &moving, change_start, change_end)
}

async fn preload(args: &Args, value: &str) -> io::Result<()> {
    let workers = 32.min(args.keys.max(1));
    let mut tasks = Vec::new();
    for w in 0..workers {
        let router = args.routers[w % args.routers.len()].clone();
        let (value, keys) = (value.to_string(), args.keys);
        tasks.push(tokio::spawn(async move {
            let mut client = Client::connect(&router).await?;
            for i in (w..keys).step_by(workers) {
                let key = key_name(i as u32);
                let reply = client.call(&["SET", key.as_str(), value.as_str()]).await?;
                if !matches!(reply, Frame::SimpleString(_)) {
                    return Err(io::Error::other(format!("preload SET failed: {reply:?}")));
                }
            }
            Ok::<(), io::Error>(())
        }));
    }
    for t in tasks {
        t.await.map_err(io::Error::other)??;
    }
    Ok(())
}

async fn run_client(
    id: u64,
    router: &str,
    keys: &[u32],
    value: &str,
    epoch: Instant,
    stopped: &std::sync::atomic::AtomicBool,
) -> io::Result<Vec<Sample>> {
    let mut client = Client::connect(router).await?;
    let mut rng = Rng(id.wrapping_mul(0x2545_F491_4F6C_DD1D) + 1);
    let mut samples = Vec::with_capacity(1 << 16);
    while !stopped.load(std::sync::atomic::Ordering::Relaxed) {
        let key = keys[(rng.next() % keys.len() as u64) as usize];
        let write = rng.next().is_multiple_of(2);
        let name = key_name(key);
        let start = Instant::now();
        let reply = if write {
            client.call(&["SET", name.as_str(), value]).await?
        } else {
            client.call(&["GET", name.as_str()]).await?
        };
        let latency_us = start.elapsed().as_micros() as u64;
        samples.push(Sample {
            start_us: start.duration_since(epoch).as_micros() as u64,
            latency_us,
            key,
            write,
            ok: !matches!(reply, Frame::Error(_)),
        });
    }
    Ok(samples)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Before,
    During,
    After,
}

fn report(
    args: &Args,
    samples: &[Sample],
    moving: &[bool],
    change_start: u64,
    change_end: u64,
) -> io::Result<()> {
    let moving_keys = moving.iter().filter(|m| **m).count();

    // A request counts as "during" if any part of it overlapped the change
    let phase = |s: &Sample| {
        let end = s.start_us + s.latency_us;
        if end < change_start {
            Phase::Before
        } else if s.start_us > change_end {
            Phase::After
        } else {
            Phase::During
        }
    };

    let new_hist = || Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).expect("valid bounds");
    let groups = [
        ("non-moving, before", Phase::Before, false),
        ("non-moving, during", Phase::During, false),
        ("non-moving, after", Phase::After, false),
        ("moving, before", Phase::Before, true),
        ("moving, during", Phase::During, true),
        ("moving, after", Phase::After, true),
    ];
    let errors = samples.iter().filter(|s| !s.ok).count();

    let summary_path = args.out.join("latency-summary.csv");
    let mut summary = fs::File::create(&summary_path)?;
    writeln!(summary, "group,requests,p50_ms,p99_ms,max_ms")?;

    println!();
    println!(
        "{} requests from {} clients, {} errors; {} of {} keys moved ({:.1}%); change took {:.1} ms",
        samples.len(),
        args.clients,
        errors,
        moving_keys,
        args.keys,
        100.0 * moving_keys as f64 / args.keys as f64,
        (change_end - change_start) as f64 / 1000.0
    );
    println!(
        "{:<26} {:>9} {:>9} {:>9} {:>10}",
        "", "requests", "p50 ms", "p99 ms", "max ms"
    );
    for (label, wanted_phase, wanted_moving) in groups {
        let mut hist = new_hist();
        for s in samples
            .iter()
            .filter(|s| phase(s) == wanted_phase && moving[s.key as usize] == wanted_moving)
        {
            hist.saturating_record(s.latency_us.max(1));
        }
        let ms = |us: u64| us as f64 / 1000.0;
        let (p50, p99, max) = if hist.is_empty() {
            (0.0, 0.0, 0.0)
        } else {
            (
                ms(hist.value_at_quantile(0.5)),
                ms(hist.value_at_quantile(0.99)),
                ms(hist.max()),
            )
        };
        println!(
            "{label:<26} {:>9} {p50:>9.3} {p99:>9.3} {max:>10.3}",
            hist.len()
        );
        writeln!(summary, "{label},{},{p50:.4},{p99:.4},{max:.4}", hist.len())?;
    }

    let samples_path = args.out.join("latency-samples.csv");
    let mut csv = fs::File::create(&samples_path)?;
    writeln!(csv, "start_ms,latency_ms,moving,write,ok")?;
    let (from, to) = (
        change_start.saturating_sub(1_000_000),
        change_end + 1_000_000,
    );
    for s in samples
        .iter()
        .filter(|s| s.start_us >= from && s.start_us <= to)
    {
        writeln!(
            csv,
            "{:.3},{:.4},{},{},{}",
            (s.start_us as f64 - change_start as f64) / 1000.0,
            s.latency_us as f64 / 1000.0,
            moving[s.key as usize] as u8,
            s.write as u8,
            s.ok as u8
        )?;
    }
    writeln!(
        fs::File::create(args.out.join("latency-window.csv"))?,
        "change_start_ms,change_end_ms\n0,{:.3}",
        (change_end - change_start) as f64 / 1000.0
    )?;
    println!(
        "written: {}, {} (time 0 = change started)",
        summary_path.display(),
        samples_path.display()
    );
    Ok(())
}

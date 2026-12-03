//! Experiments 1 and 2

use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;

use clap::Parser;
use micro_redis_cluster::ring::{Ring, key_position};

#[derive(Parser, Debug)]
#[command(
    name = "ring-stats",
    about = "Balance and movement of the consistent-hashing ring"
)]
struct Args {
    /// Keys to place in each measurement
    #[arg(long, default_value_t = 1_000_000)]
    keys: usize,

    /// Storage nodes for the balance experiment
    #[arg(long, default_value_t = 4)]
    nodes: usize,

    /// Different node address sets to average the balance over
    #[arg(long, default_value_t = 20)]
    trials: usize,

    /// Virtual nodes per node for the movement experiment
    #[arg(long, default_value_t = 100)]
    movement_vnodes: usize,

    /// Directory for the CSV files
    #[arg(long, default_value = "results")]
    out: PathBuf,
}

fn main() -> io::Result<()> {
    let args = Args::parse();
    fs::create_dir_all(&args.out)?;

    let positions: Vec<u64> = (0..args.keys)
        .map(|i| key_position(format!("key:{i}").as_bytes()))
        .collect();

    balance(&args, &positions)?;
    println!();
    movement(&args, &positions)?;
    Ok(())
}

/// Node addresses for trial `t`: different trials use different ports, so their vnodes land in different places
fn addresses(trial: usize, count: usize) -> Vec<String> {
    (0..count)
        .map(|n| format!("10.0.{trial}.{}:7000", n + 1))
        .collect()
}

/// Keys per node, in the ring's (sorted) node order
fn counts(ring: &Ring, positions: &[u64]) -> Vec<usize> {
    let mut counts = vec![0; ring.nodes().len()];
    for &p in positions {
        let owner = ring.owner_of_position(p);
        let i = ring
            .nodes()
            .iter()
            .position(|n| n == owner)
            .expect("owner is a node");
        counts[i] += 1;
    }
    counts
}

fn balance(args: &Args, positions: &[u64]) -> io::Result<()> {
    let path = args.out.join("balance.csv");
    let mut csv = fs::File::create(&path)?;
    writeln!(csv, "vnodes,trial,max_over_mean,min_over_mean")?;

    println!(
        "Balance: {} keys over {} nodes, {} rings per setting",
        args.keys, args.nodes, args.trials
    );
    println!(
        "{:>7}  {:>17}  {:>17}  {:>17}",
        "vnodes", "max/mean (avg)", "max/mean (worst)", "min/mean (avg)"
    );

    let mean = args.keys as f64 / args.nodes as f64;
    for vnodes in [1, 10, 100, 1000] {
        let (mut max_sum, mut worst, mut min_sum) = (0.0, 0.0f64, 0.0);
        for trial in 0..args.trials {
            let ring = Ring::new(1, addresses(trial, args.nodes), vnodes).expect("valid ring");
            let counts = counts(&ring, positions);
            let max = *counts.iter().max().unwrap() as f64 / mean;
            let min = *counts.iter().min().unwrap() as f64 / mean;
            writeln!(csv, "{vnodes},{trial},{max:.4},{min:.4}")?;
            max_sum += max;
            min_sum += min;
            worst = worst.max(max);
        }
        let trials = args.trials as f64;
        println!(
            "{vnodes:>7}  {:>17.3}  {worst:>17.3}  {:>17.3}",
            max_sum / trials,
            min_sum / trials
        );
    }
    println!("(1.000 = perfectly even; written to {})", path.display());
    Ok(())
}

fn movement(args: &Args, positions: &[u64]) -> io::Result<()> {
    let path = args.out.join("movement.csv");
    let mut csv = fs::File::create(&path)?;
    writeln!(csv, "change,nodes_before,nodes_after,ring,mod_n,ideal")?;

    println!(
        "Movement: fraction of {} keys that change owner ({} vnodes per node)",
        args.keys, args.movement_vnodes
    );
    println!(
        "{:>14}  {:>7}  {:>7}  {:>7}",
        "change", "ring", "mod N", "ideal"
    );

    for before in 2..=10usize {
        let nodes = addresses(0, before + 1);
        let small = Ring::new(1, nodes[..before].to_vec(), args.movement_vnodes).expect("valid");
        let large = Ring::new(2, nodes.clone(), args.movement_vnodes).expect("valid");

        let ring_moved = moved_fraction(positions, |p| {
            small.owner_of_position(p) != large.owner_of_position(p)
        });
        let mod_moved = moved_fraction(positions, |p| p % before as u64 != p % (before + 1) as u64);
        let ideal = 1.0 / (before + 1) as f64;
        writeln!(
            csv,
            "add,{before},{},{ring_moved:.4},{mod_moved:.4},{ideal:.4}",
            before + 1
        )?;
        println!(
            "{:>14}  {ring_moved:>7.3}  {mod_moved:>7.3}  {ideal:>7.3}",
            format!("add {before}->{}", before + 1)
        );
    }
    for before in 3..=10usize {
        let nodes = addresses(0, before);
        let full = Ring::new(1, nodes.clone(), args.movement_vnodes).expect("valid");

        let reduced = full.without_node(&nodes[0]).expect("valid");

        let ring_moved = moved_fraction(positions, |p| {
            full.owner_of_position(p) != reduced.owner_of_position(p)
        });
        let mod_moved = moved_fraction(positions, |p| p % before as u64 != p % (before - 1) as u64);
        let ideal = 1.0 / before as f64;
        writeln!(
            csv,
            "remove,{before},{},{ring_moved:.4},{mod_moved:.4},{ideal:.4}",
            before - 1
        )?;
        println!(
            "{:>14}  {ring_moved:>7.3}  {mod_moved:>7.3}  {ideal:>7.3}",
            format!("remove {before}->{}", before - 1)
        );
    }
    println!("(written to {})", path.display());
    Ok(())
}

fn moved_fraction(positions: &[u64], moved: impl Fn(u64) -> bool) -> f64 {
    positions.iter().filter(|&&p| moved(p)).count() as f64 / positions.len() as f64
}

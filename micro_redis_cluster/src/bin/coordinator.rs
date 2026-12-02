//! The coordinator process: holds the authoritative ring.

use std::process::ExitCode;

use clap::Parser;
use micro_redis_cluster::{coordinator, ring::Ring};

#[derive(Parser, Debug)]
#[command(
    name = "coordinator",
    about = "Holds the authoritative ring of a Micro-Redis cluster"
)]
struct Args {
    /// Address to bind to
    #[arg(long, default_value = "127.0.0.1")]
    host: String,

    /// Port to listen on
    #[arg(short, long, default_value_t = 7400)]
    port: u16,

    #[arg(long, value_delimiter = ',', required = true)]
    nodes: Vec<String>,

    /// Virtual nodes per storage node
    #[arg(long, default_value_t = 100)]
    vnodes: usize,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();

    let ring = match Ring::new(1, args.nodes, args.vnodes) {
        Ok(ring) => ring,
        Err(e) => {
            eprintln!("coordinator: {e}");
            return ExitCode::FAILURE;
        }
    };

    if let Err(e) = coordinator::run(&args.host, args.port, ring).await {
        eprintln!("coordinator: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

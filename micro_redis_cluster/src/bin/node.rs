//! Entry point: read the command-line options and start the server.

use clap::Parser;
use micro_redis_cluster::{cli::Args, server};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    server::run(&args.host, args.port).await
}

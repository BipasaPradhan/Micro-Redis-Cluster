//! A router process: clients connect with redis-cli

use std::process::ExitCode;

use clap::Parser;
use micro_redis_cluster::router;

#[derive(Parser, Debug)]
#[command(
    name = "router",
    about = "Routes Redis commands to the storage node that owns each key"
)]
struct Args {
    /// Address to bind to
    #[arg(long, default_value = "127.0.0.1")]
    host: String,

    /// Port to listen on
    #[arg(short, long, default_value_t = 6379)]
    port: u16,

    /// The coordinator's address
    #[arg(long, default_value = "127.0.0.1:7000")]
    coordinator: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    if let Err(e) = router::run(&args.host, args.port, &args.coordinator).await {
        eprintln!("router: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

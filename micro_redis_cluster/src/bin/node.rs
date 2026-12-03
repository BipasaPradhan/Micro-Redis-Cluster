//! Entry point: read the command-line options and start the server.

use clap::Parser;
use micro_redis_cluster::{cli::Args, server};
use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();

    let advertise = match args.advertised() {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!("node: {e}");
            return ExitCode::FAILURE;
        }
    };

    if let Err(e) = server::run(&args.host, args.port, &advertise, args.standalone).await {
        eprintln!("node: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

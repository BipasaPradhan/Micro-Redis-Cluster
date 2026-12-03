//! cluster-ctl: CLI -> talks only to the coordinator

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use micro_redis_cluster::protocol::{Client, Frame};

#[derive(Parser, Debug)]
#[command(
    name = "cluster-ctl",
    about = "Inspect and change a Micro-Redis cluster"
)]
struct Args {
    /// The coordinator's address
    #[arg(long, default_value = "127.0.0.1:7400")]
    coordinator: String,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Show the epoch, the storage nodes and how many keys each holds
    Status,

    /// Add a running, empty storage node
    AddNode { addr: String },

    /// Drain a storage node and remove it
    RemoveNode { addr: String },
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    match run(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("cluster-ctl: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<(), String> {
    let mut coordinator = Client::connect(&args.coordinator)
        .await
        .map_err(|e| format!("can't reach coordinator {}: {e}", args.coordinator))?;

    let request: Vec<&str> = match &args.command {
        Command::Status => vec!["STATUS"],
        Command::AddNode { addr } => vec!["ADDNODE", addr],
        Command::RemoveNode { addr } => vec!["REMOVENODE", addr],
    };

    let reply = coordinator
        .call(&request)
        .await
        .map_err(|e| format!("lost the coordinator: {e}"))?;

    if let Frame::Error(message) = &reply {
        return Err(String::from_utf8_lossy(message).into_owned());
    }

    match args.command {
        Command::Status => print_status(&reply),
        Command::AddNode { .. } | Command::RemoveNode { .. } => {
            match &reply {
                Frame::SimpleString(summary) => println!("{}", String::from_utf8_lossy(summary)),
                other => println!("{other:?}"),
            }
            Ok(())
        }
    }
}

/// Print a STATUS reply
fn print_status(reply: &Frame) -> Result<(), String> {
    let malformed = || format!("unexpected STATUS reply: {reply:?}");

    let Frame::Array(Some(items)) = reply else {
        return Err(malformed());
    };
    let [
        Frame::Integer(epoch),
        Frame::Integer(vnodes),
        Frame::BulkString(Some(change)),
        Frame::Array(Some(nodes)),
    ] = items.as_slice()
    else {
        return Err(malformed());
    };

    println!("epoch: {epoch}");
    println!("vnodes: {vnodes} per node");
    println!("change: {}", String::from_utf8_lossy(change));
    println!();
    println!("{:<24} {:>10}", "NODE", "KEYS");

    let mut total = 0;
    for node in nodes {
        let Frame::Array(Some(pair)) = node else {
            return Err(malformed());
        };
        let [Frame::BulkString(Some(addr)), keys] = pair.as_slice() else {
            return Err(malformed());
        };
        let addr = String::from_utf8_lossy(addr);
        match keys {
            Frame::Integer(n) => {
                total += n;
                println!("{addr:<24} {n:>10}");
            }
            Frame::Error(e) => println!("{addr:<24} {:>10}  ({})", "?", String::from_utf8_lossy(e)),
            _ => return Err(malformed()),
        }
    }
    println!("{:<24} {total:>10}", "total");
    Ok(())
}

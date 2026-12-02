//! The coordinator: holds the authoritative ring and answers questions about it

use std::io;
use std::sync::{Arc, Mutex};

use tokio::net::{TcpListener, TcpStream};

use crate::commands;
use crate::protocol::{Client, Connection, Frame, Reply};
use crate::ring::Ring;

/// State shared by every connection to the coordinator
struct State {
    ring: Mutex<Ring>,
}

impl State {
    fn ring(&self) -> Ring {
        self.ring.lock().expect("ring lock poisoned").clone()
    }
}

/// Bind to host:port and coordinate the cluster described by `ring`
pub async fn run(host: &str, port: u16, ring: Ring) -> io::Result<()> {
    let listener = TcpListener::bind((host, port)).await?;
    println!(
        "coordinator listening on {}, epoch {}, {} vnodes per node, nodes: {}",
        listener.local_addr()?,
        ring.epoch(),
        ring.vnodes(),
        ring.nodes().join(", ")
    );
    serve(listener, ring).await
}

/// Serve coordinator commands on an already-bound listener
pub async fn serve(listener: TcpListener, ring: Ring) -> io::Result<()> {
    let state = Arc::new(State {
        ring: Mutex::new(ring),
    });
    loop {
        let (socket, addr) = listener.accept().await?;
        let state = state.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket, state).await {
                eprintln!("coordinator: {addr}: {e}");
            }
        });
    }
}

async fn handle_connection(socket: TcpStream, state: Arc<State>) -> io::Result<()> {
    let mut conn = Connection::new(socket);

    while let Some(args) = conn.read_command().await? {
        let reply = execute(&state, &args).await;
        conn.write_reply(reply).await?;
    }
    Ok(())
}

async fn execute(state: &State, args: &[Vec<u8>]) -> Reply {
    let Some((name, rest)) = args.split_first() else {
        return Reply::error("ERR empty command");
    };

    // only known and handled redis commands
    match name.to_ascii_uppercase().as_slice() {
        b"PING" => commands::ping(rest),

        b"RING" => state.ring().to_reply(),

        b"STATUS" => status(state).await,

        b"ADDNODE" | b"REMOVENODE" => {
            Reply::error("ERR membership changes are not implemented yet")
        }
        _ => commands::unknown_command(name),
    }
}

/// The ring plus each node's key count -> asked by nodes
async fn status(state: &State) -> Reply {
    let ring = state.ring();

    let mut nodes = Vec::new();
    for addr in ring.nodes() {
        let keys = match key_count(addr).await {
            Ok(n) => Reply::Integer(n),
            Err(e) => Reply::error(format!("ERR {e}")),
        };
        nodes.push(Reply::Array(vec![
            Reply::Bulk(addr.as_bytes().to_vec()),
            keys,
        ]));
    }

    Reply::Array(vec![
        Reply::Integer(ring.epoch() as i64),
        Reply::Integer(ring.vnodes() as i64),
        Reply::Bulk(b"none".to_vec()), // no membership change in progress
        Reply::Array(nodes),
    ])
}

/// Ask one storage node how many keys it holds
async fn key_count(addr: &str) -> io::Result<i64> {
    let mut node = Client::connect(addr).await?;

    match node.call(&["DBSIZE"]).await? {
        Frame::Integer(n) => Ok(n),
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected DBSIZE reply {other:?}"),
        )),
    }
}

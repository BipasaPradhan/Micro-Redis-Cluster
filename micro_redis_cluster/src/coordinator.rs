//! The coordinator: holds the authoritative ring and answers questions about it

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::net::{TcpListener, TcpStream};

use crate::commands;
use crate::messages::{self, NodeRequest};
use crate::protocol::{Client, Connection, Frame, Reply};
use crate::ring::Ring;

/// How many keys one MIG.DUMP hands over at most
const DUMP_BATCH: usize = 1000;

/// State shared by every connection to the coordinator
struct State {
    ring: Mutex<Ring>,
    progress: Mutex<Option<String>>,
    change: tokio::sync::Mutex<()>,
}

impl State {
    fn new(ring: Ring) -> Self {
        Self {
            ring: Mutex::new(ring),
            progress: Mutex::new(None),
            change: tokio::sync::Mutex::new(()),
        }
    }

    fn ring(&self) -> Ring {
        self.ring.lock().expect("ring lock poisoned").clone()
    }

    fn publish(&self, ring: Ring) {
        *self.ring.lock().expect("ring lock poisoned") = ring;
    }

    fn set_progress(&self, text: Option<String>) {
        if let Some(text) = &text {
            println!("coordinator: {text}");
        }

        *self.progress.lock().expect("progress lock poisoned") = text;
    }

    fn progress(&self) -> Option<String> {
        self.progress
            .lock()
            .expect("progress lock poisoned")
            .clone()
    }
}

/// Install `ring` on its nodes, then bind to host:port and coordinate
pub async fn run(host: &str, port: u16, ring: Ring) -> io::Result<()> {
    install_ring(&ring).await?;
    let listener = TcpListener::bind((host, port)).await?;
    println!(
        "coordinator listening on {}, epoch {}, {} vnodes per node, nodes: {}",
        listener.local_addr()?,
        ring.epoch(),
        ring.vnodes(),
        ring.nodes().join(", ")
    );
    accept_loop(listener, ring).await
}

/// Serve coordinator commands on an already-bound listener (for testing)
pub async fn serve(listener: TcpListener, ring: Ring) -> io::Result<()> {
    install_ring(&ring).await?;
    accept_loop(listener, ring).await
}

async fn accept_loop(listener: TcpListener, ring: Ring) -> io::Result<()> {
    let state = Arc::new(State::new(ring));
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

async fn install_ring(ring: &Ring) -> io::Result<()> {
    for addr in ring.nodes() {
        let mut node = connect_with_retries(addr, Duration::from_secs(10)).await?;
        let reply = node
            .call(&NodeRequest::Commit { ring: ring.clone() }.to_args())
            .await?;
        messages::expect_integer(&reply)
            .map_err(|e| io::Error::other(format!("{addr} refused the initial ring: {e}")))?;
    }
    Ok(())
}

async fn connect_with_retries(addr: &str, patience: Duration) -> io::Result<Client> {
    let deadline = Instant::now() + patience;
    loop {
        match Client::connect(addr).await {
            Ok(client) => return Ok(client),
            Err(e) if Instant::now() >= deadline => {
                return Err(io::Error::new(e.kind(), format!("can't reach {addr}: {e}")));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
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

// only known commands
async fn execute(state: &State, args: &[Vec<u8>]) -> Reply {
    let Some((name, rest)) = args.split_first() else {
        return Reply::error("ERR empty command");
    };

    match (name.to_ascii_uppercase().as_slice(), rest) {
        (b"PING", _) => commands::ping(rest),

        (b"RING", []) => state.ring().to_reply(),

        (b"STATUS", []) => status(state).await,

        (b"ADDNODE", [addr]) => change(state, Change::Add(text(addr))).await,

        (b"REMOVENODE", [addr]) => change(state, Change::Remove(text(addr))).await,

        (b"RING" | b"STATUS" | b"ADDNODE" | b"REMOVENODE", _) => {
            commands::wrong_arity(&String::from_utf8_lossy(name).to_lowercase())
        }

        _ => commands::unknown_command(name),
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The ring, the change in progress, and each node's key count
async fn status(state: &State) -> Reply {
    let ring = state.ring();
    let change = state.progress().unwrap_or_else(|| "none".to_string());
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
        Reply::Bulk(change.into_bytes()),
        Reply::Array(nodes),
    ])
}

/// Ask one storage node how many keys it holds
async fn key_count(addr: &str) -> Result<i64, String> {
    let mut node = Client::connect(addr).await.map_err(|e| e.to_string())?;

    let reply = node
        .call(&NodeRequest::KeyCount.to_args())
        .await
        .map_err(|e| e.to_string())?;
    messages::expect_integer(&reply)
}

enum Change {
    Add(String),
    Remove(String),
}

/// ADDNODE / REMOVENODE: validate, then migrate
async fn change(state: &State, change: Change) -> Reply {
    // One change at a time
    let Ok(_one_at_a_time) = state.change.try_lock() else {
        return Reply::error(
            "ERR another membership change is in progress; try again when it has finished",
        );
    };

    let current = state.ring();
    let (next, what, losers) = match &change {
        Change::Add(addr) => {
            let next = match current.with_node(addr) {
                Ok(next) => next,
                Err(e) => return Reply::error(format!("ERR {e}")),
            };

            match key_count(addr).await {
                Ok(0) => {}
                Ok(n) => return Reply::error(format!("ERR {addr} is not empty ({n} keys)")),
                Err(e) => return Reply::error(format!("ERR can't reach {addr}: {e}")),
            }
            (next, format!("adding {addr}"), current.nodes().to_vec())
        }

        Change::Remove(addr) => {
            let next = match current.without_node(addr) {
                Ok(next) => next,
                Err(e) => return Reply::error(format!("ERR {e}")),
            };
            (next, format!("removing {addr}"), vec![addr.clone()])
        }
    };

    let started = Instant::now();

    match migrate(state, &current, &next, &losers, &what).await {
        Ok(moved) => {
            state.set_progress(None);
            let summary = format!(
                "{what}: done, epoch {}, {moved} keys moved in {} ms",
                next.epoch(),
                started.elapsed().as_millis()
            );
            println!("coordinator: {summary}");
            Reply::Simple(summary)
        }
        Err(e) => {
            let message = format!("{what} FAILED: {e}");
            state.set_progress(Some(message.clone()));
            Reply::error(format!("ERR {message}"))
        }
    }
}

async fn migrate(
    state: &State,
    current: &Ring,
    next: &Ring,
    losers: &[String],
    what: &str,
) -> Result<usize, String> {
    let epochs = format!("epoch {} -> {}", current.epoch(), next.epoch());

    let step = |n: u8, text: String| {
        state.set_progress(Some(format!("{what} ({epochs}): step {n}/5: {text}")))
    };

    let members: BTreeSet<String> = current
        .nodes()
        .iter()
        .chain(next.nodes())
        .cloned()
        .collect();

    let gainers: Vec<String> = members
        .iter()
        .filter(|m| !losers.contains(m))
        .cloned()
        .collect();

    // Connect to everyone first
    step(0, "connecting to nodes".into());
    let mut nodes: HashMap<String, Client> = HashMap::new();

    for addr in &members {
        let client = Client::connect(addr)
            .await
            .map_err(|e| format!("can't reach {addr}: {e}"))?;
        nodes.insert(addr.clone(), client);
    }

    let begin = NodeRequest::Begin {
        current: current.clone(),
        next: next.clone(),
    };

    step(1, format!("BEGIN on {} gaining node(s)", gainers.len()));

    for addr in &gainers {
        ask_integer(&mut nodes, addr, &begin).await?;
    }

    step(2, "publishing the new ring to routers".into());
    state.publish(next.clone());

    step(3, format!("BEGIN on {} losing node(s)", losers.len()));
    let mut leaving = 0;
    for addr in losers {
        leaving += ask_integer(&mut nodes, addr, &begin).await?;
    }

    let mut moved = 0;
    for (i, source) in losers.iter().enumerate() {
        loop {
            step(
                4,
                format!(
                    "copying keys: {moved}/{leaving} moved (from {source}, {}/{})",
                    i + 1,
                    losers.len()
                ),
            );
            let reply = ask(&mut nodes, source, &NodeRequest::Dump { max: DUMP_BATCH }).await?;
            let entries = messages::entries_from_frame(&reply)?;
            if entries.is_empty() {
                break;
            }
            let mut by_destination: BTreeMap<&str, Vec<_>> = BTreeMap::new();

            for (key, value) in entries {
                by_destination
                    .entry(next.owner(&key))
                    .or_default()
                    .push((key, value));
            }

            for (destination, entries) in by_destination {
                if destination == source.as_str() {
                    return Err(format!("{source} handed over a key it keeps"));
                }
                let count = entries.len();
                ask_integer(&mut nodes, destination, &NodeRequest::Load { entries }).await?;
                moved += count;
            }
        }
    }

    step(5, "COMMIT on every node".into());
    let commit = NodeRequest::Commit { ring: next.clone() };

    for addr in gainers.iter().chain(losers) {
        ask_integer(&mut nodes, addr, &commit).await?;
    }
    Ok(moved)
}

/// Send `request` to `addr``
async fn ask(
    nodes: &mut HashMap<String, Client>,
    addr: &str,
    request: &NodeRequest,
) -> Result<Frame, String> {
    let node = nodes
        .get_mut(addr)
        .ok_or_else(|| format!("no connection to {addr}"))?;

    let reply = node
        .call(&request.to_args())
        .await
        .map_err(|e| format!("{addr}: {e}"))?;

    if let Frame::Error(e) = &reply {
        return Err(format!("{addr}: {}", String::from_utf8_lossy(e)));
    }
    Ok(reply)
}

async fn ask_integer(
    nodes: &mut HashMap<String, Client>,
    addr: &str,
    request: &NodeRequest,
) -> Result<usize, String> {
    let reply = ask(nodes, addr, request).await?;
    let n = messages::expect_integer(&reply).map_err(|e| format!("{addr}: {e}"))?;
    Ok(n as usize)
}

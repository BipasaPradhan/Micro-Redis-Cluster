//! The router: speaks RESP to clients and forwards each command to the storage node that owns its key.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

use crate::commands;
use crate::protocol::{Client, Connection, Frame, Reply};
use crate::ring::Ring;

/// How the router handles each command
#[derive(Debug, PartialEq, Eq)]
enum Route {
    /// Answered by the router itself
    Local,

    /// The first argument is the key -> send the whole command to its owner
    OneKey,

    /// Ask each owner about its keys, add up the counts
    Exists,

    /// Not supported by the cluster
    Unknown,
}

fn route(name: &[u8]) -> Route {
    match name {
        b"PING" | b"SELECT" => Route::Local,

        b"GET" | b"SET" | b"LPUSH" | b"RPUSH" | b"LRANGE" | b"LLEN" => Route::OneKey,

        b"EXISTS" => Route::Exists,

        _ => Route::Unknown,
    }
}

struct Router {
    /// Where to fetch the ring from when it's out of date
    #[expect(dead_code)]
    coordinator: String,

    /// The router's current view of the ring
    ring: RwLock<Arc<Ring>>,
}

impl Router {
    fn ring(&self) -> Arc<Ring> {
        self.ring.read().expect("ring lock poisoned").clone()
    }
}

/// Bind to host:port and route for the cluster run by `coordinator`
pub async fn run(host: &str, port: u16, coordinator: &str) -> io::Result<()> {
    let listener = TcpListener::bind((host, port)).await?;
    let ring = fetch_ring_with_retries(coordinator).await?;

    println!(
        "router listening on {}, coordinator {coordinator}, ring epoch {} with {} nodes",
        listener.local_addr()?,
        ring.epoch(),
        ring.nodes().len()
    );

    serve(listener, coordinator, ring).await
}

/// Serve clients on an already-bound listener, starting from `ring`
pub async fn serve(listener: TcpListener, coordinator: &str, ring: Ring) -> io::Result<()> {
    let router = Arc::new(Router {
        coordinator: coordinator.to_string(),
        ring: RwLock::new(Arc::new(ring)),
    });

    loop {
        let (socket, addr) = listener.accept().await?;
        socket.set_nodelay(true)?;
        let router = router.clone();
        tokio::spawn(async move {
            if let Err(e) = Session::new(router).run(socket).await {
                eprintln!("router: {addr}: {e}");
            }
        });
    }
}

/// Ask the coordinator for its current ring
pub async fn fetch_ring(coordinator: &str) -> io::Result<Ring> {
    let mut client = Client::connect(coordinator).await?;
    let reply = client.call(&["RING"]).await?;

    Ring::from_frame(&reply).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

async fn fetch_ring_with_retries(coordinator: &str) -> io::Result<Ring> {
    let mut attempts = 0;
    loop {
        match fetch_ring(coordinator).await {
            Ok(ring) => return Ok(ring),
            Err(e) if attempts < 50 => {
                attempts += 1;
                if attempts == 1 {
                    eprintln!("router: waiting for coordinator {coordinator}: {e}");
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// One client connection to the router
struct Session {
    router: Arc<Router>,
    nodes: HashMap<String, Client>,
}

impl Session {
    fn new(router: Arc<Router>) -> Self {
        Self {
            router,
            nodes: HashMap::new(),
        }
    }

    async fn run(mut self, socket: TcpStream) -> io::Result<()> {
        let mut conn = Connection::new(socket);

        while let Some(args) = conn.read_command().await? {
            let reply = self.execute(&args).await;
            conn.write_frame(reply).await?;
        }
        Ok(())
    }

    /// Run one client command & frame to send back
    async fn execute(&mut self, args: &[Vec<u8>]) -> Frame {
        let Some((name, rest)) = args.split_first() else {
            return error("ERR empty command");
        };
        let upper = name.to_ascii_uppercase();

        match route(&upper) {
            Route::Local => match upper.as_slice() {
                b"PING" => commands::ping(rest).into_resp_frame(),
                _ => commands::select(rest).into_resp_frame(),
            },

            Route::OneKey => {
                let Some(key) = rest.first() else {
                    let name = String::from_utf8_lossy(&upper).to_lowercase();
                    return commands::wrong_arity(&name).into_resp_frame();
                };
                let ring = self.router.ring();
                let owner = ring.owner(key);
                self.forward(owner, args).await
            }

            Route::Exists => self.exists(rest).await,
            Route::Unknown => commands::unknown_command(name).into_resp_frame(),
        }
    }

    /// EXISTS k1 k2 ...: one EXISTS per owning node, then add up the counts
    async fn exists(&mut self, keys: &[Vec<u8>]) -> Frame {
        if keys.is_empty() {
            return commands::wrong_arity("exists").into_resp_frame();
        }

        let ring = self.router.ring();

        let mut by_owner: BTreeMap<&str, Vec<Vec<u8>>> = BTreeMap::new();
        for key in keys {
            by_owner
                .entry(ring.owner(key))
                .or_default()
                .push(key.clone());
        }

        let mut total = 0;
        for (owner, keys) in by_owner {
            let mut command = vec![b"EXISTS".to_vec()];
            command.extend(keys);
            match self.forward(owner, &command).await {
                Frame::Integer(n) => total += n,
                other => return other,
            }
        }
        Frame::Integer(total)
    }

    /// Send `args` to the node at `addr` and return its reply
    async fn forward(&mut self, addr: &str, args: &[Vec<u8>]) -> Frame {
        let result = match self.node(addr).await {
            Ok(node) => node.call(args).await,
            Err(e) => Err(e),
        };
        match result {
            Ok(reply) => reply,
            Err(e) => {
                self.nodes.remove(addr);
                error(&format!("ERR storage node {addr} unavailable: {e}"))
            }
        }
    }

    async fn node(&mut self, addr: &str) -> io::Result<&mut Client> {
        if !self.nodes.contains_key(addr) {
            let client = Client::connect(addr).await?;
            self.nodes.insert(addr.to_string(), client);
        }

        Ok(self.nodes.get_mut(addr).expect("inserted above"))
    }
}

fn error(message: &str) -> Frame {
    Reply::error(message).into_resp_frame()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_are_routed_by_kind() {
        assert_eq!(route(b"PING"), Route::Local);
        assert_eq!(route(b"SELECT"), Route::Local);
        for keyed in ["GET", "SET", "LPUSH", "RPUSH", "LRANGE", "LLEN"] {
            assert_eq!(route(keyed.as_bytes()), Route::OneKey, "{keyed}");
        }
        assert_eq!(route(b"EXISTS"), Route::Exists);
        for unsupported in ["BLPOP", "DBSIZE", "KEYS", "FLUSHALL", "RING"] {
            assert_eq!(
                route(unsupported.as_bytes()),
                Route::Unknown,
                "{unsupported}"
            );
        }
    }
}

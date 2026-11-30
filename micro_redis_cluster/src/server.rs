//! Networking: accept clients and run one task per connection.

use std::io;

use tokio::net::{TcpListener, TcpStream};

use crate::commands::{self, Outcome};
use crate::protocol::Connection;
use crate::session::Session;
use crate::storage::Databases;

/// Bind to host:port and serve clients forever
pub async fn run(host: &str, port: u16) -> io::Result<()> {
    let listener = TcpListener::bind((host, port)).await?;
    println!("micro-redis listening on {}", listener.local_addr()?);
    serve(listener).await
}

/// Accept clients on a binded listener, one task per connection
pub async fn serve(listener: TcpListener) -> io::Result<()> {
    let databases = Databases::new();

    loop {
        let (socket, addr) = listener.accept().await?;
        let databases = databases.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket, databases).await {
                eprintln!("{addr}: {e}");
            }
        });
    }
}

/// Serve one client: read a command, execute it, and send the reply.
async fn handle_connection(socket: TcpStream, databases: Databases) -> io::Result<()> {
    let mut conn = Connection::new(socket);
    let mut session = Session::new(&databases);

    loop {
        let Some(args) = conn.read_command().await? else {
            return Ok(()); // client disconnected
        };

        let reply = match commands::execute(&mut session, &databases, &args) {
            Outcome::Reply(reply) => reply,
            Outcome::Block(blocked) => {
                tokio::select! {
                    reply = blocked.wait() => reply,
                    () = conn.closed() => return Ok(()),
                }
            }
        };
        conn.write_reply(reply).await?;
    }
}

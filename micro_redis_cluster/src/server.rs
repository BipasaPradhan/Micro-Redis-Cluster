//! Networking: accept clients and run one task per connection.

use std::io;

use tokio::net::{TcpListener, TcpStream};

use crate::commands;
use crate::protocol::Connection;
use crate::storage::Db;

/// Bind to host:port and serve clients forever
pub async fn run(host: &str, port: u16, advertise: &str) -> io::Result<()> {
    let listener = TcpListener::bind((host, port)).await?;
    println!(
        "storage node listening on {}, advertised as {advertise}",
        listener.local_addr()?
    );
    serve(listener).await
}

/// Accept clients on a binded listener, one task per connection
pub async fn serve(listener: TcpListener) -> io::Result<()> {
    let db = Db::new();

    loop {
        let (socket, addr) = listener.accept().await?;
        let db = db.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket, db).await {
                eprintln!("{addr}: {e}");
            }
        });
    }
}

/// Serve one client: read a command, execute it, and send the reply.
async fn handle_connection(socket: TcpStream, db: Db) -> io::Result<()> {
    let mut conn = Connection::new(socket);

    while let Some(args) = conn.read_command().await? {
        let reply = commands::execute(&db, &args);
        conn.write_reply(reply).await?;
    }

    Ok(())
}

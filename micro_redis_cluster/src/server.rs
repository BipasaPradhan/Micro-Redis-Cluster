//! Networking: accept clients and run one task per connection.

use std::io;

use tokio::net::{TcpListener, TcpStream};

use crate::commands;
use crate::protocol::Connection;
use crate::storage::Db;

/// Bind to host:port and serve clients forever
pub async fn run(host: &str, port: u16, advertise: &str, standalone: bool) -> io::Result<()> {
    let listener = TcpListener::bind((host, port)).await?;

    let mode = if standalone {
        "standalone"
    } else {
        "cluster node, waiting for a ring"
    };

    println!(
        "storage node listening on {}, advertised as {advertise} ({mode})",
        listener.local_addr()?
    );

    let db = if standalone {
        Db::standalone()
    } else {
        Db::node(advertise.to_string())
    };

    serve_db(listener, db).await
}

/// Serve a standalone database (1 lone node)
pub async fn serve(listener: TcpListener) -> io::Result<()> {
    serve_db(listener, Db::standalone()).await
}

/// Serve a cluster node called by its listening address
pub async fn serve_node(listener: TcpListener) -> io::Result<()> {
    let me = listener.local_addr()?.to_string();
    serve_db(listener, Db::node(me)).await
}

async fn serve_db(listener: TcpListener, db: Db) -> io::Result<()> {
    loop {
        let (socket, addr) = listener.accept().await?;
        socket.set_nodelay(true)?;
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
        let reply = commands::execute(&db, &args).await;
        conn.write_reply(reply).await?;
    }

    Ok(())
}

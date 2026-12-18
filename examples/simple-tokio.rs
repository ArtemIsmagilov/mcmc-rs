use tokio::runtime::Runtime;

use mcmc_rs::{
    ClientHashRing, ClientModN, ClientRendezvous, Connection, PoolManagedConnection,
    ServerSelector, TlsConfig, WatchArg,
};

fn main() -> mcmc_rs::Result<()> {
    let rt = Runtime::new()?;
    rt.block_on(async {
        // Connection mode
        let conn = Connection::default().await?;
        conn.set(b"key", 0, 0, false, b"value").await?;
        let item = conn.get(b"key").await?;
        println!("{item:#?}");
        // Cluster mode
        let client = ClientModN::new(vec![
            PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
            PoolManagedConnection::tcp_connect("127.0.0.1:11213", 2).await?,
        ]);
        client.set(b"key", 0, 0, false, b"value").await?;
        let item = client.get(b"key").await?;
        println!("{item:#?}");
        let client = ClientHashRing::new([
            (
                "node1",
                PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
            ),
            (
                "node2",
                PoolManagedConnection::tcp_connect("127.0.0.1:11213", 2).await?,
            ),
        ]);
        client.set(b"key", 0, 0, false, b"value").await?;
        let item = client.get(b"key").await?;
        println!("{item:#?}");
        let client = ClientRendezvous::new([
            (
                "node1",
                PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
            ),
            (
                "node2",
                PoolManagedConnection::tcp_connect("127.0.0.1:11213", 2).await?,
            ),
        ]);
        client.set(b"key", 0, 0, false, b"value").await?;
        let item = client.get(b"key").await?;
        println!("{item:#?}");
        // Pipeline mode
        let r = conn
            .pipeline()
            .set("key", 0, 0, false, "A")
            .set("key2", 0, 0, false, "A")
            .get("key")
            .get("key2")
            .version()
            .execute()
            .await?;
        println!("{r:#?}");
        // Watch mode
        let conn = Connection::default().await?;
        let mut w = conn.watch(&[WatchArg::Fetchers]).await?;
        let conn = Connection::default().await?;
        conn.get(b"key").await?;
        println!("{:#?}", w.message().await?);
        // TCP connection
        let conn = Connection::default().await?;
        let version = conn.version().await?;
        println!("tcp: {version:?}");
        // Unix connection
        let conn = Connection::unix_connect("/tmp/memcached0.sock").await?;
        let version = conn.version().await?;
        println!("unix: {version:?}");
        // UDP connection
        let conn = Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?;
        let version = conn.version().await?;
        println!("udp: {version:?}");
        // TLS connection
        let conn = Connection::tls_connect(
            "localhost",
            11216,
            TlsConfig::new()
                .add_ca_cert("sets/ca.crt")
                .with_client_identity("sets/client.crt", "sets/client.key"),
        )
        .await?;
        let version = conn.version().await?;
        println!("tls: {version:?}");
        Ok(())
    })
}

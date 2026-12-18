# Minimal Rust client for Memcached

[![ci](https://github.com/ArtemIsmagilov/mcmc-rs/actions/workflows/ci.yaml/badge.svg)](https://github.com/ArtemIsmagilov/mcmc-rs/actions/workflows/ci.yaml)
[![crates.io](https://img.shields.io/crates/v/mcmc-rs.svg)](https://crates.io/crates/mcmc-rs)
[![docs.rs](https://img.shields.io/docsrs/mcmc-rs)](https://docs.rs/mcmc-rs)

Async Memcached client with a typed API and full text-protocol support.

* Transports: TCP, Unix domain sockets, UDP, TLS.
* Runtimes: `smol` and `tokio`.
* Client-side validation of keys and meta-flag tokens.
* `TCP_NODELAY` enabled automatically for TCP and TLS.
* Cluster clients: modulo, consistent hash ring, rendezvous hashing.
* Linux, macOS, Windows, Alpine.

## Features

No default features. Enable one runtime; TLS is optional.

### Runtime (choose one)

| Feature    | Runtime                                                                    |
| ---------- | -------------------------------------------------------------------------- |
| `smol-rt`  | [`smol`](https://docs.rs/smol)/[`async-net`](https://docs.rs/async-net)    |
| `tokio-rt` | [`tokio`](https://docs.rs/tokio)                                           |

```toml
mcmc-rs = { version = "0.17.0", features = ["smol-rt"] }
mcmc-rs = { version = "0.17.0", features = ["tokio-rt"] }
```

### TLS (optional, choose at most one)

Each TLS feature enables its runtime.

| Feature                | Runtime | Backend                           |
| ---------------------- | ------- | --------------------------------- |
| `smol-rustls-tls`      | smol    | rustls via `futures-rustls`       |
| `tokio-rustls-tls`     | tokio   | rustls via `tokio-rustls`         |
| `smol-native-tls-tls`  | smol    | native-tls via `async-native-tls` |
| `tokio-native-tls-tls` | tokio   | native-tls via `tokio-native-tls` |

```toml
mcmc-rs = { version = "0.17.0", features = ["smol-rustls-tls"] }
mcmc-rs = { version = "0.17.0", features = ["tokio-native-tls-tls"] }
```

### rustls roots

The rustls backend starts with an empty root store. Enable one or both:

| Feature                   | Roots                                     |
| ------------------------- | ----------------------------------------- |
| `webpki-roots-tls`        | Bundled Mozilla roots                     |
| `rustls-native-certs-tls` | Operating system trust store              |

```toml
mcmc-rs = { version = "0.17.0", features = ["smol-rustls-tls", "webpki-roots-tls"] }
```

`TlsConfig` controls which roots are trusted:

| Method                              | Effect                                              |
| ----------------------------------- | --------------------------------------------------- |
| `TlsConfig::new()`                  | System roots only                                   |
| `.use_system_certs(bool)`           | Enable or disable system roots (enabled by default) |
| `.add_ca_cert(p)`                   | Add the PEM file at `p` to the trusted roots        |

`add_ca_cert` may be called multiple times. `TlsConfig::with_client_identity(cert, key)` adds a client certificate for mutual TLS. The native-tls backend uses the platform trust store automatically.

### rustls CryptoProvider

`mcmc-rs` does not install a rustls `CryptoProvider`. Install one before the first TLS connection:

```rust
rustls::crypto::aws_lc_rs::default_provider()
    .install_default()
    .expect("failed to install rustls CryptoProvider");
```

Add `rustls = "0.23"` to your dependencies to get the `aws-lc-rs` provider. For `ring`, see the crate documentation. Native-tls backends do not need this.

### Insecure TLS

`TlsConfig::new().danger_accept_all()` disables certificate and hostname verification. Use it for local testing only.

## Quick start

```rust
use smol::block_on;

use mcmc_rs::Connection;

fn main() -> mcmc_rs::Result<()> {
    block_on(async {
        let conn = Connection::default().await?;
        conn.set(b"key", 0, 0, false, b"value").await?;
        let item = conn.get(b"key").await?;
        println!("{item:#?}");
        Ok(())
    })
}
```

With Tokio, wrap the same async code in `tokio::runtime::Runtime::new()?.block_on(...)`.

## Architecture

The API has four connection layers. Each layer builds on the one below it.

| Layer                    | Role                                                         |
| ------------------------ | ------------------------------------------------------------ |
| `Connection`             | One socket or UDP endpoint. Multiplexes concurrent commands. |
| `ManagedConnection`      | Reconnects a `Connection` after transport failures.          |
| `PoolManagedConnection`  | Round-robin pool of managed connections.                     |
| Cluster clients          | Route keys across pools by hashing policy.                   |

All layers are `Send + Sync`, cheap to clone, and take `&self` for commands.

### 1. `Connection`

| Constructor                        | Transport                  |
| ---------------------------------- | -------------------------- |
| `Connection::default()`            | TCP `127.0.0.1:11211`      |
| `Connection::tcp_connect(addr)`    | TCP                        |
| `Connection::unix_connect(path)`   | Unix domain socket         |
| `Connection::udp_connect(bind, to)`| UDP                        |
| `Connection::tls_connect(host, port, cfg)` | TLS (needs a TLS feature) |

```rust,no_run
use mcmc_rs::{Connection, TlsConfig};

async fn connect() -> mcmc_rs::Result<()> {
    let tcp = Connection::tcp_connect("127.0.0.1:11211").await?;
    let udp = Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?;
    let tls = Connection::tls_connect(
        "localhost",
        11216,
        TlsConfig::new().add_ca_cert("ca.crt")
            .with_client_identity("client.crt", "client.key"),
    )
    .await?;

    tcp.set(b"key", 0, 0, false, b"value").await?;
    let _item = tcp.get(b"key").await?;
    let _version = udp.version().await?;
    let _version = tls.version().await?;
    Ok(())
}
```

A clone shares one background actor: a writer batches concurrent commands into one write, and a reader dispatches responses in order. Reads and writes run in parallel. UDP matches replies to requests by id, with at most 128 round trips in flight.

### 2. `ManagedConnection`

Reconnects after transport failures with exponential backoff. Concurrent callers share one reconnect attempt. A command that already reached the wire is not replayed.

```rust,no_run
use std::time::Duration;

use mcmc_rs::{BackoffJitter, ConnectionConfig, ManagedConnection, ManagedConnectionConfig};

async fn run() -> mcmc_rs::Result<()> {
    let config = ManagedConnectionConfig::new()
        .with_backoff(Duration::from_millis(100), Duration::from_secs(5))
        .with_jitter(BackoffJitter::Equal);

    let conn = ManagedConnection::tcp_connect_with_config(
        "127.0.0.1:11211",
        &ConnectionConfig::new(),
        config,
    )
    .await?;
    conn.set(b"key", 0, 0, false, b"value").await?;
    conn.reconnect().await?;
    Ok(())
}
```

Use `ManagedConnection::new(factory)` with any `ConnectionFactory` for custom setup.

### 3. `PoolManagedConnection`

A round-robin pool of managed connections. Each slot reconnects independently. Set the size to the Memcached worker thread count (`-t`, 4 by default).

```rust,no_run
use mcmc_rs::PoolManagedConnection;

async fn run() -> mcmc_rs::Result<()> {
    let pool = PoolManagedConnection::tcp_connect("127.0.0.1:11211", 4).await?;
    let conn = pool.get_connection();
    conn.set(b"key", 0, 0, false, b"value").await?;
    Ok(())
}
```

Use a pool when one socket is the bottleneck: high concurrency, large payloads, or TLS. Otherwise `ManagedConnection` is usually faster.

### 4. Cluster clients

| Client             | Strategy                          | Best for                                     |
| ------------------ | --------------------------------- | -------------------------------------------- |
| `ClientModN`       | Modulo (`hash(key) % N`)          | Static nodes with equal capacity             |
| `ClientHashRing`   | Consistent hash ring, weighted    | Large dynamic clusters, minimal remapping    |
| `ClientRendezvous` | Rendezvous / HRW                  | Small-to-medium dynamic clusters             |

All use `rapidhash` with a fixed seed by default and accept a custom seed or any `std::hash::BuildHasher`. `ClientHashRing` and `ClientRendezvous` add and remove nodes by name at runtime.

```rust,no_run
use mcmc_rs::{ClientHashRing, PoolManagedConnection, ServerSelector};

async fn run() -> mcmc_rs::Result<()> {
    let mut cluster = ClientHashRing::new([
        ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 4).await?),
        ("node2", PoolManagedConnection::tcp_connect("127.0.0.1:11213", 4).await?),
    ]);

    cluster.set(b"key", 0, 0, false, b"value").await?;
    let _item = cluster.get(b"key").await?;
    let _many = cluster.get_multi(&[b"key"]).await?;
    let _versions = cluster.version().await?;

    if let Some(pool) = cluster.remove_server("node2") {
        cluster.add_server("node2", pool);
    }
    Ok(())
}
```

* Keyed commands go to the node that owns the key.
* `get_multi`, `gets_multi`, `gat_multi`, `gats_multi` split keys by node and merge results. Order is not guaranteed.
* Commands without a key (`version`, `stats`, `flush_all`, `auth`, admin) broadcast to one connection per node and return `HashMap<String, Result<T>>`.
* `ClientModN` names nodes by position (`"0"`, `"1"`, ...).
* Implement `ServerSelector` for custom routing.

See [examples/sharding.rs](https://github.com/ArtemIsmagilov/mcmc-rs/blob/main/examples/sharding.rs) for seeds, custom hashers and weights.

### Pipelines and watchers

`Pipeline` sends several commands in one round trip. `ClusterPipeline` routes a batch across nodes and returns results in insertion order.

```rust,no_run
use mcmc_rs::{Connection, PipelineResponse};

async fn run() -> mcmc_rs::Result<()> {
    let conn = Connection::default().await?;
    let results = conn
        .pipeline()
        .set("key", 0, 0, false, "A")
        .get("key")
        .version()
        .execute()
        .await?;

    for result in results {
        match result? {
            PipelineResponse::StorageResult(r) => println!("set: {r:?}"),
            PipelineResponse::OptionItem(item) => println!("get: {item:?}"),
            PipelineResponse::String(version) => println!("version: {version}"),
            _ => {}
        }
    }
    Ok(())
}
```

`WatchStream` exposes Memcached watch events:

```rust,no_run
use mcmc_rs::{Connection, WatchArg};

async fn run() -> mcmc_rs::Result<()> {
    let conn = Connection::default().await?;
    let mut watch = conn.watch(&[WatchArg::Fetchers]).await?;
    while let Some(message) = watch.message().await? {
        println!("{message}");
    }
    Ok(())
}
```

## Timeouts and queues

`ConnectionConfig` sets connect, read and write timeouts and queue sizes. Pass it to the `*_connect_with` constructors.

```rust,no_run
use std::time::Duration;

use mcmc_rs::{Connection, ConnectionConfig};

async fn run() -> mcmc_rs::Result<()> {
    let config = ConnectionConfig::new()
        .with_connect_timeout(Duration::from_millis(500))
        .with_read_timeout(Duration::from_secs(2))
        .with_write_timeout(Duration::from_secs(5))
        .with_request_queue(128)
        .with_pending_queue(2048);

    let conn = Connection::tcp_connect_with("127.0.0.1:11211", &config).await?;
    Ok(())
}
```

| Setting            | Default | Bounds                                              |
| ------------------ | ------- | --------------------------------------------------- |
| `connect_timeout`  | 5 s     | Connect and TLS handshake                           |
| `read_timeout`     | 1 s     | Wait for a response                                 |
| `write_timeout`    | 5 s     | One socket write or flush; UDP send side            |
| `request_queue`    | 64      | Commands waiting to be written                      |
| `pending_queue`    | 1024    | Commands waiting for a response                     |
| `udp_max_in_flight`| 128     | UDP round trips in flight                           |

Timeouts always apply. A timed-out stream read or write closes the connection, because the protocol is out of sync. Timeouts return `MemcachedError::Io` with `ErrorKind::TimedOut`.

## Validation and errors

Keys and meta-flag tokens are checked before anything is sent:

| Input           | Rule                                                     |
| --------------- | -------------------------------------------------------- |
| Key             | Non-empty, at most 250 bytes, no whitespace or control chars |
| Meta-flag token | No whitespace or control chars                           |

Invalid input returns `MemcachedError::InvalidInput`. `Connection` methods return it directly. `Pipeline` methods store it and `Pipeline::execute` returns it.

All fallible calls return `mcmc_rs::Result<T>`, an alias for `Result<T, MemcachedError>`.

## Development

See [CONTRIBUTING.md](https://github.com/ArtemIsmagilov/mcmc-rs/blob/main/CONTRIBUTING.md).

## Links

* [Minimal C client](https://github.com/dormando/mcmc)
* [Golang client](https://github.com/bradfitz/gomemcache/tree/master)
* [Protocol](https://github.com/memcached/memcached/blob/master/doc/protocol.txt)
* Rust clients: [memcache-async](https://github.com/vavrusa/memcache-async), [rust-memcache](https://github.com/aisk/rust-memcache), [async-memcached](https://github.com/Shopify/async-memcached)
* [Memcached docs](https://docs.memcached.org)
* [Distributed hashing](https://www.francofernando.com/blog/distributed-systems/2021-12-24-distributed-hashing/)

# Minimal Rust client for Memcached

[![ci](https://github.com/ArtemIsmagilov/mcmc-rs/actions/workflows/ci.yaml/badge.svg)](https://github.com/ArtemIsmagilov/mcmc-rs/actions/workflows/ci.yaml)
[![crates.io](https://img.shields.io/crates/v/mcmc-rs.svg)](https://crates.io/crates/mcmc-rs)
[![docs.rs](https://img.shields.io/docsrs/mcmc-rs)](https://docs.rs/mcmc-rs)

An async Memcached client with a typed API and complete text-protocol support.

* TCP, Unix domain sockets, UDP and TLS.
* `smol` and `tokio` runtimes.
* Client-side validation of keys and meta-flag tokens.
* `TCP_NODELAY` is enabled automatically for TCP and TLS connections.
* Built-in cluster clients: modulo, consistent hash ring and rendezvous hashing.
* Cross-platform support on `Linux`/`MacOS`/`Windows`/`Alpine`

## Features

The crate has no default features. Enable exactly one async runtime; TLS is
optional and is layered on top of the selected runtime.

### Async runtime (choose exactly one)

| Feature    | Description                                                                    |
| ---------- | ------------------------------------------------------------------------------ |
| `smol-rt`  | [`smol`](https://docs.rs/smol)/[`async-net`](https://docs.rs/async-net) runtime |
| `tokio-rt` | [`tokio`](https://docs.rs/tokio) runtime                                        |

```toml
# smol, no TLS
mcmc-rs = { version = "0.17.0", features = ["smol-rt"] }

# tokio, no TLS
mcmc-rs = { version = "0.17.0", features = ["tokio-rt"] }
```

### TLS (optional)

Each TLS feature also enables its runtime, so listing the TLS feature alone is
enough. Use at most one TLS backend.

| Feature                | Runtime | Backend                           |
| ---------------------- | ------- | --------------------------------- |
| `smol-rustls-tls`      | smol    | rustls via `futures-rustls`       |
| `tokio-rustls-tls`     | tokio   | rustls via `tokio-rustls`         |
| `smol-native-tls-tls`  | smol    | native-tls via `async-native-tls` |
| `tokio-native-tls-tls` | tokio   | native-tls via `tokio-native-tls` |

```toml
# smol + rustls
mcmc-rs = { version = "0.17.0", features = ["smol-rustls-tls"] }

# tokio + native-tls
mcmc-rs = { version = "0.17.0", features = ["tokio-native-tls-tls"] }
```

`Connection::tls_connect` is available only when a TLS feature is enabled.

### rustls certificate roots

The rustls backend starts with an empty root store. Enable one or both of these
features to verify public certificates:

| Feature                   | Description                                        |
| ------------------------- | -------------------------------------------------- |
| `webpki-roots-tls`        | Bundled Mozilla root certificates                  |
| `rustls-native-certs-tls` | Certificates from the operating system trust store |

```toml
mcmc-rs = { version = "0.17.0", features = ["smol-rustls-tls", "webpki-roots-tls"] }
```

`TlsConfig` selects which roots are trusted:
`TlsConfig::with_custom_ca_only` uses only the given PEM file,
`TlsConfig::with_additional_ca` adds it to the system roots, and
`TlsConfig::new` uses the system roots alone. The native-tls backend uses the
platform trust store automatically.

```rust,no_run
use mcmc_rs::{Connection, TlsConfig};

async fn connect() -> mcmc_rs::Result<()> {
    let conn = Connection::tls_connect(
        "localhost",
        11216,
        TlsConfig::with_additional_ca("ca.crt")
            .with_client_identity("client.crt", "client.key"),
    )
    .await?;
    let _version = conn.version().await?;
    Ok(())
}
```

### rustls CryptoProvider

`mcmc-rs` does not install a rustls `CryptoProvider`; install one in your
application before creating the first TLS connection:

```rust
rustls::crypto::aws_lc_rs::default_provider()
    .install_default()
    .expect("failed to install rustls CryptoProvider");
```

The simplest way to enable this provider is to add `rustls = "0.23"` to your
dependencies. For `ring`, see the crate documentation. The native-tls backends
do not use a rustls `CryptoProvider`.

### Insecure TLS

`insecure-tls` enables `TlsConfig::danger_accept_all()`, which disables
certificate and hostname verification. Use it only for local testing.

## Quick start

With `smol-rt` enabled:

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

The same API works with Tokio. See
[examples](https://github.com/ArtemIsmagilov/mcmc-rs/tree/main/examples) for
connections, pipelines, watchers, TLS and sharding.

### Timeouts and queues

`ConnectionConfig` controls the connect, read and write timeouts and the sizes
of the internal queues. Build it once and pass it to the `*_connect_with`
constructors:

```rust
use std::time::Duration;

use mcmc_rs::{Connection, ConnectionConfig};

let config = ConnectionConfig::new()
    .with_connect_timeout(Duration::from_millis(500))
    .with_read_timeout(Duration::from_secs(2))
    .with_write_timeout(Duration::from_secs(5))
    .with_request_queue(128)
    .with_pending_queue(2048);

let connections = vec![
    Connection::tcp_connect_with("127.0.0.1:11211", &config).await?,
    Connection::tcp_connect_with("127.0.0.1:11213", &config).await?,
];
```

Timeouts are always applied; increase them instead of disabling them. The
connect timeout also covers the TLS handshake. Queue sizes are clamped to at
least one entry. `read_timeout` bounds the response wait, while `write_timeout`
bounds a single socket write or flush and, for UDP, the whole send side (the
wait for an in-flight slot, building the command and sending the datagram).
Every timeout is reported as `MemcachedError::Io` with
`std::io::ErrorKind::TimedOut`. A stream read or write that misses its timeout
leaves the protocol out of sync, so the connection is closed instead of reused.

### Sharing a connection

`Connection` is cheap to clone. For TCP, Unix domain sockets and TLS, a clone
shares the same background actor: a writer batches concurrent commands from
different tasks into a single write while an independent reader dispatches the
responses in order. Reads and writes therefore proceed in parallel and a slow
write cannot hold up responses. UDP connections multiplex their round-trips
internally: replies are matched to requests by id, with at most 128 round trips
in flight at once. Most methods take `&self`, so a single connection can be
shared without a `mut` binding.

### Connection layers

The connection API is built from four layers, and each can be used on its own:

* `Connection` (also exported as `MultiplexedConnection`) is the multiplexed
  transport for one socket or UDP endpoint.
* `ManagedConnection` wraps a `Connection` and reconnects it after transport
  failures. Concurrent callers share a single reconnect attempt, with
  exponentially growing backoff and configurable jitter configured through
  `ManagedConnectionConfig`. A command that already reached the wire is not
  replayed after a failure; the next operation uses the new connection.
* `PoolManagedConnection` is a round-robin pool of managed connections.
  `get_connection()` returns a cheap clone of the next slot, and every slot
  reconnects independently. No checkout guard is required because each
  `Connection` already multiplexes concurrent commands.
* The cluster clients (`ClientModN`, `ClientHashRing`, `ClientRendezvous`)
  each own one `PoolManagedConnection` per node and route keys according to
  their hashing policy. Keyed commands use shared references, multi-key
  retrieval is split by node, and commands without a key are broadcast to one
  connection per node with a `HashMap` of per-node results.

#### Choosing the right connection type

All three connection types are `Send + Sync`, clone cheaply, and can be shared
concurrently across tasks and worker threads. Because a single `Connection`
already batches concurrent commands onto one socket, a pool is not always
faster:

* **Use `Connection`** for short-lived scripts, tests, or when your
  application manages reconnects itself.
* **Use `ManagedConnection`** as the default for most production services: it
  gives you automatic reconnection with backoff while keeping single-socket
  batching efficiency, which is faster for small payloads and moderate
  concurrency.
* **Use `PoolManagedConnection`** when a single socket becomes the bottleneck
  (high concurrency across multiple worker threads or large payloads):
  * Memcached assigns each client socket to a single server worker thread. A
    pool lets Memcached process requests across all its worker threads (`-t`).
  * On the client side, separate reader/writer actors parallelize TLS
    encryption, response parsing, and kernel socket buffers across CPU cores.
  * Failures are isolated to one slot (`1 / N` of traffic) instead of stalling
    all in-flight requests on a single socket.
  * As a rule of thumb, set the pool size to match the server's worker thread
    count (4 by default in Memcached).

```rust,no_run
use mcmc_rs::{ClientHashRing, PoolManagedConnection, ServerSelector, StorageResult};

async fn run() -> mcmc_rs::Result<()> {
    let node1 = PoolManagedConnection::tcp_connect("127.0.0.1:11211", 4).await?;
    let node2 = PoolManagedConnection::tcp_connect("127.0.0.1:11213", 4).await?;
    let cluster = ClientHashRing::new([("node1", node1), ("node2", node2)]);

    cluster.set(b"key", 0, 0, false, b"value").await?;
    let _item = cluster.get(b"key").await?;
    let _many = cluster.get_multi(&[b"key"]).await?;
    let _versions = cluster.version().await?;
    Ok(())
}
```

Use `ManagedConnection::new(factory)` with any `ConnectionFactory` (a closure
returning `Connection::tcp_connect`, for example) when connections need custom
setup. `ManagedConnection::reconnect()` forces a fresh connection immediately.
`ManagedConnectionConfig::with_jitter(BackoffJitter::Equal)` selects equal
jitter, while `BackoffJitter::None` keeps reconnect delays deterministic.

## Client-side sharding

`mcmc-rs` provides three cluster clients implementing the `ServerSelector`
trait over per-node `PoolManagedConnection` handles:

| Client             | Strategy                          | Hashing                                | Best for                                                  |
| ------------------ | --------------------------------- | -------------------------------------- | --------------------------------------------------------- |
| `ClientModN`       | Modulo (`hash(key) % N`)          | `rapidhash` (default) or custom hasher | Static node lists with equal node capacity                |
| `ClientHashRing`   | Consistent hash ring (`O(log V)`) | `rapidhash` (default) or custom hasher | Large dynamic clusters, weighted nodes, minimal remapping |
| `ClientRendezvous` | Rendezvous / HRW (`O(N)`)         | `rapidhash` (default) or custom hasher | Small-to-medium dynamic clusters, no virtual nodes        |

All cluster clients use `rapidhash` with a fixed default seed and support
custom seeds or any `std::hash::BuildHasher`. `ClientModN` works with a fixed
`Vec<PoolManagedConnection>`, and its broadcast results are keyed by the
stringified pool position (`"0"`, `"1"`, ...). `ClientHashRing` and
`ClientRendezvous` identify nodes by name and support adding or removing them
at runtime:

```rust,no_run
use mcmc_rs::{ClientRendezvous, PoolManagedConnection, ServerSelector};

async fn run() -> mcmc_rs::Result<()> {
    let client = ClientRendezvous::new([
        (
            "node1",
            PoolManagedConnection::tcp_connect("127.0.0.1:11211", 4).await?,
        ),
        (
            "node2",
            PoolManagedConnection::tcp_connect("127.0.0.1:11213", 4).await?,
        ),
    ]);

    let _removed = client.remove_server("node2");
    client.set(b"key", 0, 0, false, b"value").await?;
    Ok(())
}
```

Keyed and multi-key commands take `&self`, so a client can be shared across
tasks without a `mut` binding. Only topology changes (`add_server`,
`remove_server` and `add_server_with_weight`) take `&mut self`.

See
[examples/sharding.rs](https://github.com/ArtemIsmagilov/mcmc-rs/blob/main/examples/sharding.rs)
for seeded hashing, custom hashers and weighted nodes.

### Multi-key retrieval

All three cluster clients implement `get_multi`, `gets_multi`, `gat_multi` and
`gats_multi`. Keys are grouped by target node, one command is sent to each node
concurrently, and the results are merged into a `Vec<Item>`. The returned order
is not guaranteed to match the input order. An empty key slice returns an empty
vector without sending anything.

Commands without a key (`version`, `stats`, `flush_all`, `auth`, and the
administrative commands) are broadcast to one round-robin connection per node
and return `Result<HashMap<String, Result<T>>>`, preserving per-node errors.

You can implement `ServerSelector` for custom routing strategies.
`select_pool`, `select_pools` and `pools` return results based on the configured
node list, so an empty selector reports `MemcachedError::ClientConfig` instead
of panicking.

## Key and flag validation

Keys and meta-flag tokens are validated before anything is written to the
socket:

* a key must be non-empty, at most 250 bytes long, and must not contain
  whitespace or control characters;
* a meta-flag token must not contain whitespace or control characters.

Invalid input returns `MemcachedError::InvalidInput`. `Connection` methods
return this error directly, while `Pipeline` methods return `Self`, so the error
is reported later by `Pipeline::execute`.

## Development

Tests, benchmarks, profiling, fuzzing and other maintainer commands are in
[CONTRIBUTING.md](https://github.com/ArtemIsmagilov/mcmc-rs/blob/main/CONTRIBUTING.md).

## Links

* [Minimal C client](https://github.com/dormando/mcmc)
* [Golang Client](https://github.com/bradfitz/gomemcache/tree/master)
* [Protocol](https://github.com/memcached/memcached/blob/master/doc/protocol.txt)
* Rust Clients
  * [https://github.com/vavrusa/memcache-async]
  * [https://github.com/aisk/rust-memcache]
  * [https://github.com/Shopify/async-memcached]
* [Memcached doc](https://docs.memcached.org)
* [Managed pool](https://docs.rs/deadpool/0.12.2/deadpool/)
* [Distributed hashing with ModN, HashRing, Rendezvous](https://www.francofernando.com/blog/distributed-systems/2021-12-24-distributed-hashing/)
* [Sharding algorithms](https://chaotic.land/ru/posts/2024/09/data-sharding-algorithms/)

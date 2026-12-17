//! Async client for [Memcached](https://memcached.org/).
//!
//! `mcmc-rs` implements the Memcached text protocol over TCP, Unix domain
//! sockets, UDP and TLS. Select the runtime with a Cargo feature.
//!
//! # Features
//!
//! No default features. At minimum, enable one runtime:
//!
//! | Feature    | Runtime                                                    |
//! | ---------- | ---------------------------------------------------------- |
//! | `smol-rt`  | [`smol`](https://docs.rs/smol)/[`async-net`](https://docs.rs/async-net) |
//! | `tokio-rt` | [`tokio`](https://docs.rs/tokio)                           |
//!
//! Exactly one runtime is supported.
//!
//! ## TLS (optional, choose at most one)
//!
//! Each TLS feature enables its runtime.
//!
//! | Feature                | Runtime | Backend                              |
//! | ---------------------- | ------- | ------------------------------------ |
//! | `smol-rustls-tls`      | smol    | rustls via `futures-rustls`          |
//! | `tokio-rustls-tls`     | tokio   | rustls via `tokio-rustls`            |
//! | `smol-native-tls-tls`  | smol    | native-tls via `async-native-tls`    |
//! | `tokio-native-tls-tls` | tokio   | native-tls via `tokio-native-tls`    |
//!
//! ### rustls roots
//!
//! The rustls backend starts with an empty root store. Enable one or both:
//!
//! | Feature                   | Roots                          |
//! | ------------------------- | ------------------------------ |
//! | `webpki-roots-tls`        | Bundled Mozilla roots          |
//! | `rustls-native-certs-tls` | Operating system trust store   |
//!
//! [`TlsConfig`] selects the roots:
//!
//! | Constructor                         | Trusts                               |
//! | ----------------------------------- | ------------------------------------ |
//! | [`TlsConfig::new`]                  | System roots only                    |
//! | [`TlsConfig::with_custom_ca_only`]  | Only the given PEM file              |
//! | [`TlsConfig::with_additional_ca`]   | System roots and the given PEM file  |
//!
//! [`TlsConfig::with_client_identity`] adds a client certificate for mutual
//! TLS. Native-tls uses the platform trust store automatically.
//!
//! ### rustls CryptoProvider
//!
//! `mcmc-rs` does not install a rustls `CryptoProvider`. Install one before
//! the first TLS connection:
//!
//! ```ignore
//! rustls::crypto::aws_lc_rs::default_provider()
//!     .install_default()
//!     .expect("failed to install rustls CryptoProvider");
//! ```
//!
//! Add `rustls = "0.23"` to your dependencies to get `aws-lc-rs`. For `ring`,
//! enable the `ring` feature on `rustls` and install
//! `rustls::crypto::ring::default_provider()`. Native-tls does not use a
//! rustls `CryptoProvider`.
//!
//! ### Insecure TLS
//!
//! The `insecure-tls` feature enables [`TlsConfig::danger_accept_all`], which
//! disables certificate and hostname verification. Use it for local testing
//! only.
//!
//! # Quick start
//!
//! ```
//! use smol::block_on;
//!
//! use mcmc_rs::{Connection, StorageResult};
//!
//! fn main() -> mcmc_rs::Result<()> {
//!     block_on(async {
//!         let conn = Connection::default().await?;
//!         assert_eq!(
//!             conn.set(b"doc_main", 0, 0, false, b"value").await?,
//!             StorageResult::Stored
//!         );
//!         let item = conn.get(b"doc_main").await?.unwrap();
//!         assert_eq!(item.data_block, b"value");
//!         Ok(())
//!     })
//! }
//! ```
//!
//! With `tokio-rt`, wrap the same async code in a Tokio runtime.
//!
//! # Architecture
//!
//! The API has four connection layers. Each layer builds on the one below it.
//!
//! | Layer                   | Role                                                         |
//! | ----------------------- | ------------------------------------------------------------ |
//! | [`Connection`]          | One socket or UDP endpoint. Multiplexes concurrent commands. |
//! | [`ManagedConnection`]   | Reconnects a `Connection` after transport failures.          |
//! | [`PoolManagedConnection`] | Round-robin pool of managed connections.                   |
//! | Cluster clients         | Route keys across pools by hashing policy.                   |
//!
//! All layers are `Send + Sync`, cheap to clone, and take `&self` for commands.
//!
//! ## 1. Connection
//!
//! | Constructor                          | Transport                  |
//! | ------------------------------------ | -------------------------- |
//! | [`Connection::default`]              | TCP `127.0.0.1:11211`      |
//! | [`Connection::tcp_connect`]          | TCP                        |
//! | [`Connection::unix_connect`]         | Unix domain socket         |
//! | [`Connection::udp_connect`]          | UDP                        |
//! | [`Connection::tls_connect`]          | TLS (needs a TLS feature)  |
//!
//! TCP and TLS enable `TCP_NODELAY` automatically.
//!
//! A clone shares one background actor: a writer batches concurrent commands
//! into one write, and a reader dispatches responses in order. Reads and
//! writes run in parallel. UDP matches replies to requests by id, with at most
//! 128 round trips in flight.
//!
//! ```no_run
//! use mcmc_rs::{Connection, TlsConfig};
//!
//! async fn connect() -> mcmc_rs::Result<()> {
//!     let tcp = Connection::tcp_connect("127.0.0.1:11211").await?;
//!     let udp = Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?;
//!     let tls = Connection::tls_connect(
//!         "localhost",
//!         11216,
//!         TlsConfig::with_additional_ca("ca.crt")
//!             .with_client_identity("client.crt", "client.key"),
//!     )
//!     .await?;
//!
//!     tcp.set(b"key", 0, 0, false, b"value").await?;
//!     let _item = tcp.get(b"key").await?;
//!     let _version = udp.version().await?;
//!     let _version = tls.version().await?;
//!     Ok(())
//! }
//! ```
//!
//! ## 2. ManagedConnection
//!
//! Reconnects after transport failures with exponential backoff. Concurrent
//! callers share one reconnect attempt. A command that already reached the
//! wire is not replayed.
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use mcmc_rs::{BackoffJitter, ConnectionConfig, ManagedConnection, ManagedConnectionConfig};
//!
//! async fn run() -> mcmc_rs::Result<()> {
//!     let config = ManagedConnectionConfig::new()
//!         .with_backoff(Duration::from_millis(100), Duration::from_secs(5))
//!         .with_jitter(BackoffJitter::Equal);
//!
//!     let conn = ManagedConnection::tcp_connect_with_config(
//!         "127.0.0.1:11211",
//!         &ConnectionConfig::new(),
//!         config,
//!     )
//!     .await?;
//!     conn.set(b"key", 0, 0, false, b"value").await?;
//!     conn.reconnect().await?;
//!     Ok(())
//! }
//! ```
//!
//! Use [`ManagedConnection::new`] with any [`ConnectionFactory`] for custom
//! setup.
//!
//! ## 3. PoolManagedConnection
//!
//! A round-robin pool of managed connections. Each slot reconnects
//! independently. Set the size to the Memcached worker thread count (`-t`,
//! 4 by default).
//!
//! ```no_run
//! use mcmc_rs::PoolManagedConnection;
//!
//! async fn run() -> mcmc_rs::Result<()> {
//!     let pool = PoolManagedConnection::tcp_connect("127.0.0.1:11211", 4).await?;
//!     let conn = pool.get_connection();
//!     conn.set(b"key", 0, 0, false, b"value").await?;
//!     Ok(())
//! }
//! ```
//!
//! Use a pool when one socket is the bottleneck: high concurrency, large
//! payloads, or TLS. Otherwise [`ManagedConnection`] is usually faster.
//!
//! ## 4. Cluster clients
//!
//! | Client              | Strategy                  | Best for                                 |
//! | ------------------- | ------------------------- | ---------------------------------------- |
//! | [`ClientModN`]      | Modulo (`hash(key) % N`)  | Static nodes with equal capacity         |
//! | [`ClientHashRing`]  | Consistent hash ring      | Large dynamic clusters, minimal remapping|
//! | [`ClientRendezvous`]| Rendezvous / HRW          | Small-to-medium dynamic clusters         |
//!
//! All use `rapidhash` with a fixed seed by default and accept a custom seed
//! or any [`std::hash::BuildHasher`]. [`ClientHashRing`] and
//! [`ClientRendezvous`] add and remove nodes by name at runtime.
//!
//! ```no_run
//! use mcmc_rs::{ClientHashRing, PoolManagedConnection, ServerSelector};
//!
//! async fn run() -> mcmc_rs::Result<()> {
//!     let mut cluster = ClientHashRing::new([
//!         ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 4).await?),
//!         ("node2", PoolManagedConnection::tcp_connect("127.0.0.1:11213", 4).await?),
//!     ]);
//!
//!     cluster.set(b"key", 0, 0, false, b"value").await?;
//!     let _item = cluster.get(b"key").await?;
//!     let _many = cluster.get_multi(&[b"key"]).await?;
//!     let _versions = cluster.version().await?;
//!
//!     if let Some(pool) = cluster.remove_server("node2") {
//!         cluster.add_server("node2", pool);
//!     }
//!     Ok(())
//! }
//! ```
//!
//! * Keyed commands go to the node that owns the key.
//! * `get_multi`, `gets_multi`, `gat_multi`, `gats_multi` split keys by node
//!   and merge results. Order is not guaranteed.
//! * Commands without a key (`version`, `stats`, `flush_all`, `auth`, admin)
//!   broadcast to one connection per node and return `HashMap<String, Result<T>>`.
//! * [`ClientModN`] names nodes by position (`"0"`, `"1"`, ...).
//! * Implement [`ServerSelector`] for custom routing.
//!
//! ## Pipelines and watchers
//!
//! [`Pipeline`] sends several commands in one round trip. [`ClusterPipeline`]
//! routes a batch across nodes and returns results in insertion order.
//!
//! ```no_run
//! use mcmc_rs::{Connection, PipelineResponse};
//!
//! async fn run() -> mcmc_rs::Result<()> {
//!     let conn = Connection::default().await?;
//!     let results = conn
//!         .pipeline()
//!         .set("key", 0, 0, false, "A")
//!         .get("key")
//!         .version()
//!         .execute()
//!         .await?;
//!
//!     for result in results {
//!         match result? {
//!             PipelineResponse::StorageResult(r) => println!("set: {r:?}"),
//!             PipelineResponse::OptionItem(item) => println!("get: {item:?}"),
//!             PipelineResponse::String(version) => println!("version: {version}"),
//!             _ => {}
//!         }
//!     }
//!     Ok(())
//! }
//! ```
//!
//! [`WatchStream`] exposes Memcached watch events:
//!
//! ```no_run
//! use mcmc_rs::{Connection, WatchArg};
//!
//! async fn run() -> mcmc_rs::Result<()> {
//!     let conn = Connection::default().await?;
//!     let mut watch = conn.watch(&[WatchArg::Fetchers]).await?;
//!     while let Some(message) = watch.message().await? {
//!         println!("{message}");
//!     }
//!     Ok(())
//! }
//! ```
//!
//! # Timeouts and queues
//!
//! [`ConnectionConfig`] sets timeouts and queue sizes. Pass it to the
//! `*_connect_with` constructors.
//!
//! | Setting             | Default | Bounds                                    |
//! | ------------------- | ------- | ----------------------------------------- |
//! | `connect_timeout`   | 5 s     | Connect and TLS handshake                 |
//! | `read_timeout`      | 1 s     | Wait for a response                       |
//! | `write_timeout`     | 5 s     | One socket write or flush; UDP send side  |
//! | `request_queue`     | 64      | Commands waiting to be written            |
//! | `pending_queue`     | 1024    | Commands waiting for a response           |
//! | `udp_max_in_flight` | 128     | UDP round trips in flight                 |
//!
//! Timeouts always apply. A timed-out stream read or write closes the
//! connection, because the protocol is out of sync. Timeouts return
//! [`MemcachedError::Io`] with [`std::io::ErrorKind::TimedOut`].
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use mcmc_rs::{Connection, ConnectionConfig};
//!
//! async fn run() -> mcmc_rs::Result<()> {
//!     let config = ConnectionConfig::new()
//!         .with_connect_timeout(Duration::from_millis(500))
//!         .with_read_timeout(Duration::from_secs(2))
//!         .with_write_timeout(Duration::from_secs(5))
//!         .with_request_queue(128)
//!         .with_pending_queue(2048);
//!
//!     let conn = Connection::tcp_connect_with("127.0.0.1:11211", &config).await?;
//!     Ok(())
//! }
//! ```
//!
//! # Validation and errors
//!
//! Keys and meta-flag tokens are checked before anything is sent:
//!
//! | Input           | Rule                                                         |
//! | --------------- | ------------------------------------------------------------ |
//! | Key             | Non-empty, at most 250 bytes, no whitespace or control chars |
//! | Meta-flag token | No whitespace or control chars                               |
//!
//! Invalid input returns [`MemcachedError::InvalidInput`]. [`Connection`]
//! methods return it directly. [`Pipeline`] methods store it and
//! [`Pipeline::execute`] returns it.
//!
//! All fallible calls return [`Result`], an alias for
//! `std::result::Result<T, MemcachedError>`.

use std::collections::HashMap;
use std::hash::BuildHasher;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};

use futures_concurrency::prelude::*;
use hashring::HashRing;
use hrw::Rendezvous;
use rapidhash::quality::SeedableState;

mod managed;
mod pool;

#[cfg(any(
    feature = "smol-rustls-tls",
    feature = "tokio-rustls-tls",
    feature = "smol-native-tls-tls",
    feature = "tokio-native-tls-tls"
))]
pub use managed::TlsConnectionFactory;
#[cfg(unix)]
pub use managed::UnixConnectionFactory;
pub use managed::{
    BackoffJitter, ConnectFuture, ConnectionFactory, ManagedConnection, ManagedConnectionConfig,
    TcpConnectionFactory, UdpConnectionFactory,
};
pub use pool::PoolManagedConnection;

/// A connection that multiplexes concurrent commands over one socket.
///
/// This is an alias for [`Connection`], which already uses a split
/// writer/reader actor and cheap clones.
pub type MultiplexedConnection = Connection;

#[cfg(not(any(feature = "smol-rt", feature = "tokio-rt")))]
compile_error!("enable exactly one of the features - \"smol-rt\" or \"tokio-rt\"");

// Runtime abstraction. The rest of the crate uses the names re-exported here
// and does not depend on the concrete runtime. Exactly one runtime is expected;
// if both are enabled, smol takes priority so that `--all-features` builds and
// documentation can still be produced.
#[cfg(feature = "smol-rt")]
mod rt {
    pub use smol::channel;
    pub use smol::io::{
        AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
        ReadHalf, WriteHalf,
    };
    pub use smol::io::{BufReader, Cursor};
    #[cfg(unix)]
    pub use smol::net::unix::UnixStream;
    pub use smol::net::{TcpStream, UdpSocket};

    /// Splits a stream into halves that can be read and written independently.
    pub fn split<S>(stream: S) -> (ReadHalf<S>, WriteHalf<S>)
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        smol::io::split(stream)
    }

    /// Spawns the connection actor on the smol global executor.
    pub fn spawn<F>(future: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        smol::spawn(future).detach();
    }

    /// Waits for `future`, returning `None` once `duration` has elapsed.
    ///
    /// The timer is created only when the future is still pending after the
    /// first poll, so an operation that completes immediately (a buffered write,
    /// a free in-flight slot) never touches the reactor's timer wheel.
    pub async fn timeout<T>(
        duration: std::time::Duration,
        future: impl Future<Output = T>,
    ) -> Option<T> {
        let mut future = std::pin::pin!(future);
        let mut timer: Option<smol::Timer> = None;
        std::future::poll_fn(|cx| {
            if let std::task::Poll::Ready(value) = future.as_mut().poll(cx) {
                return std::task::Poll::Ready(Some(value));
            }
            let timer = timer.get_or_insert_with(|| smol::Timer::after(duration));
            match std::pin::Pin::new(timer).poll(cx) {
                std::task::Poll::Ready(_) => std::task::Poll::Ready(None),
                std::task::Poll::Pending => std::task::Poll::Pending,
            }
        })
        .await
    }
}
#[cfg(all(feature = "tokio-rt", not(feature = "smol-rt")))]
mod rt {
    pub use async_channel as channel;
    pub use std::io::Cursor;
    pub use tokio::io::{
        AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
        BufReader,
    };
    pub use tokio::io::{ReadHalf, WriteHalf};
    #[cfg(unix)]
    pub use tokio::net::UnixStream;
    pub use tokio::net::{TcpStream, UdpSocket};

    /// Splits a stream into halves that can be read and written independently.
    pub fn split<S>(stream: S) -> (ReadHalf<S>, WriteHalf<S>)
    where
        S: AsyncRead + AsyncWrite,
    {
        tokio::io::split(stream)
    }

    /// Spawns the connection actor on the current Tokio runtime.
    pub fn spawn<F>(future: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        tokio::spawn(future);
    }

    /// Waits for `future`, returning `None` once `duration` has elapsed.
    ///
    /// The timer is created only when the future is still pending after the
    /// first poll, so an operation that completes immediately (a buffered write,
    /// a free in-flight slot) never touches the timer wheel.
    pub async fn timeout<T>(
        duration: std::time::Duration,
        future: impl Future<Output = T>,
    ) -> Option<T> {
        let mut future = std::pin::pin!(future);
        let mut timer: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
        std::future::poll_fn(|cx| {
            if let std::task::Poll::Ready(value) = future.as_mut().poll(cx) {
                return std::task::Poll::Ready(Some(value));
            }
            let timer = timer.get_or_insert_with(|| Box::pin(tokio::time::sleep(duration)));
            match timer.as_mut().poll(cx) {
                std::task::Poll::Ready(()) => std::task::Poll::Ready(None),
                std::task::Poll::Pending => std::task::Poll::Pending,
            }
        })
        .await
    }
}
#[cfg(any(feature = "smol-rt", feature = "tokio-rt"))]
use rt::*;

// TLS backend abstraction. The public API is the same for both backends; only
// the connector and stream types are selected here. If more than one backend
// is enabled, rustls takes priority over native-tls.
#[cfg(feature = "smol-rustls-tls")]
mod rustls_tls {
    pub use futures_rustls::TlsConnector;
    pub use futures_rustls::client::TlsStream;
    pub use futures_rustls::rustls;
    pub use futures_rustls::rustls::pki_types::pem::PemObject;
}
#[cfg(all(feature = "tokio-rustls-tls", not(feature = "smol-rustls-tls")))]
mod rustls_tls {
    pub use tokio_rustls::TlsConnector;
    pub use tokio_rustls::client::TlsStream;
    pub use tokio_rustls::rustls;
    pub use tokio_rustls::rustls::pki_types::pem::PemObject;
}
#[cfg(any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"))]
use rustls_tls::*;

#[cfg(all(
    feature = "smol-native-tls-tls",
    not(any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"))
))]
mod native_tls_tls {
    pub use async_native_tls::TlsConnector;
    pub use async_native_tls::TlsStream;
}
#[cfg(all(feature = "tokio-native-tls-tls", not(feature = "smol-native-tls-tls")))]
mod native_tls_tls {
    pub use tokio_native_tls::TlsConnector;
    pub use tokio_native_tls::TlsStream;
}
#[cfg(all(
    any(feature = "smol-native-tls-tls", feature = "tokio-native-tls-tls"),
    not(any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"))
))]
use native_tls_tls::*;

// Custom rustls verifier used for `ServerVerification::DangerAcceptAll` with
// the `insecure-tls` feature. It deliberately accepts every certificate.
#[cfg(all(
    any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"),
    feature = "insecure-tls"
))]
mod danger {
    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use rustls::{DigitallySignedStruct, Error, SignatureScheme};

    #[derive(Debug)]
    pub(super) struct NoCertificateVerification(CryptoProvider);

    impl NoCertificateVerification {
        pub(super) fn new(provider: CryptoProvider) -> Self {
            Self(provider)
        }
    }

    impl ServerCertVerifier for NoCertificateVerification {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            verify_tls12_signature(
                message,
                cert,
                dss,
                &self.0.signature_verification_algorithms,
            )
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            verify_tls13_signature(
                message,
                cert,
                dss,
                &self.0.signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.0.signature_verification_algorithms.supported_schemes()
        }
    }
}

use thiserror::Error;

#[cfg(any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"))]
#[derive(Error, Debug)]
pub enum RustlsTlsError {
    #[error("invalid CA certificate: {0}")]
    InvalidCa(#[from] rustls::pki_types::pem::Error),

    #[error("TLS error: {0}")]
    Tls(#[from] rustls::Error),

    #[error("invalid server name: {0}")]
    InvalidServerName(#[from] rustls::pki_types::InvalidDnsNameError),

    #[cfg(feature = "rustls-native-certs-tls")]
    #[error("failed to load platform certificates: {0}")]
    PlatformCerts(#[from] rustls_native_certs::Error),
}

#[derive(Error, Debug)]
pub enum ProtocolError {
    #[error("Client sent a nonexistent command name")]
    UnknownCommand,

    #[error("The input doesn't conform to the protocol. Client error: {0}")]
    Client(String),

    #[error("Internal server error: {0}")]
    Server(String),
}

#[derive(Error, Debug)]
pub enum MemcachedError {
    #[cfg(any(feature = "smol-native-tls-tls", feature = "tokio-native-tls-tls"))]
    #[error("NativeTls TLS error: {0}")]
    NativeTlsError(#[from] native_tls::Error),

    #[cfg(any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"))]
    #[error("Rustls TLS error: {0}")]
    RustlsTls(#[from] RustlsTlsError),

    #[error("Protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Unexpected error: {0}")]
    Unexpected(String),

    #[error("Wrong configuration: {0}")]
    ClientConfig(String),

    /// A key or meta-flag token rejected by client-side validation.
    #[error("Invalid input: {0}")]
    InvalidInput(String),
}

pub type Result<T> = std::result::Result<T, MemcachedError>;

fn check_error(line: &[u8]) -> MemcachedError {
    if line == b"ERROR\r\n" {
        return MemcachedError::Protocol(ProtocolError::UnknownCommand);
    };
    // Some commands answer a plain `ERROR` followed by a human-readable
    // reason (for example `lru_crawler enable`). It is still a complete
    // protocol response.
    if let Some(message) = line.strip_prefix(b"ERROR ") {
        return MemcachedError::Protocol(ProtocolError::Server(owned_trim(message)));
    }
    if let Some(line) = line.strip_prefix(b"CLIENT_ERROR ") {
        return MemcachedError::Protocol(ProtocolError::Client(
            String::from_utf8_lossy(line.trim_ascii()).into_owned(),
        ));
    }
    if let Some(line) = line.strip_prefix(b"SERVER_ERROR ") {
        return MemcachedError::Protocol(ProtocolError::Server(
            String::from_utf8_lossy(line.trim_ascii()).into_owned(),
        ));
    };
    MemcachedError::Unexpected(String::from_utf8_lossy(line).into_owned())
}

/// Whether an error from a response parser leaves the stream unusable.
///
/// Protocol errors are complete server replies (`ERROR`, `CLIENT_ERROR`,
/// `SERVER_ERROR`); the response stream is still in sync and later commands
/// can be read normally. Anything else may have left unread bytes behind.
fn is_reader_fatal(error: &MemcachedError) -> bool {
    !matches!(error, MemcachedError::Protocol(_))
}

fn parse_err_bytes(line: &[u8]) -> MemcachedError {
    parse_err(String::from_utf8_lossy(line))
}

fn owned_trim(value: &[u8]) -> String {
    String::from_utf8_lossy(value.trim_ascii()).into_owned()
}

fn validate_key(key: &[u8]) -> Result<()> {
    if key.is_empty() {
        return Err(MemcachedError::InvalidInput(
            "key must not be empty".to_owned(),
        ));
    }
    if key.len() > 250 {
        return Err(MemcachedError::InvalidInput(
            "key length must not exceed 250 bytes".to_owned(),
        ));
    }
    if key.iter().any(|&b| b <= 0x20 || b == 0x7f) {
        return Err(MemcachedError::InvalidInput(
            "key must not contain whitespace or control characters".to_owned(),
        ));
    }
    Ok(())
}

fn validate_flag(token: &[u8]) -> Result<()> {
    if token.is_empty() {
        return Err(MemcachedError::InvalidInput(
            "flag token must not be empty".to_owned(),
        ));
    }
    if token.iter().any(|&b| b <= 0x20 || b == 0x7f) {
        return Err(MemcachedError::InvalidInput(
            "flag token must not contain whitespace or control characters".to_owned(),
        ));
    }
    Ok(())
}

const MAX_ITEM_SIZE: usize = 128 * 1024 * 1024; // 128 MiB

fn parse_err<T: std::fmt::Display>(msg: T) -> MemcachedError {
    MemcachedError::Unexpected(msg.to_string())
}

#[derive(Debug, PartialEq)]
pub enum StorageResult {
    Stored,
    NotStored,
    Exists,
    NotFound,
    NoReply,
}

#[derive(Debug, PartialEq)]
pub enum DeleteResult {
    Deleted,
    NotFound,
    NoReply,
}

#[derive(Debug, PartialEq)]
pub enum TouchResult {
    Touched,
    NotFound,
    NoReply,
}

#[derive(Debug, PartialEq)]
pub enum IncrDecrResult {
    Value(u64),
    NotFound,
    NoReply,
}

#[derive(Debug, PartialEq)]
pub enum LruCrawlerResult {
    Ok,
    Busy(String),
    BadClass(String),
}

#[derive(Debug, PartialEq)]
pub enum LruCrawlerDumpResult {
    Ok(Vec<String>),
    Busy(String),
    BadClass(String),
}

#[derive(Debug, PartialEq)]
pub enum SlabsReassignResult {
    Ok,
    Busy(String),
    BadClass(String),
    NoSpare(String),
    NotFull(String),
    UnSafe(String),
    Same(String),
}

#[derive(Debug, PartialEq)]
pub enum MgStatus {
    WithBody,
    WithoutBody,
    NotFound,
}

#[derive(Debug, PartialEq)]
pub enum MdStatus {
    Deleted,
    NotFound,
    Exists,
}

#[derive(Debug, PartialEq)]
pub enum MaStatus {
    WithBody,
    WithoutBody,
    NotFound,
    NotStored,
    Exists,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatsArg {
    Settings,
    Items,
    Sizes,
    Slabs,
    Conns,
    Proxy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlabsAutomoveArg {
    Zero,
    One,
    Two,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LruCrawlerArg {
    Enable,
    Disable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LruCrawlerCrawlArg<'a> {
    Classids(&'a [usize]),
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LruCrawlerMetadumpArg<'a> {
    Classids(&'a [usize]),
    All,
    Hash,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LruCrawlerMgdumpArg<'a> {
    Classids(&'a [usize]),
    All,
    Hash,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchArg {
    Fetchers,
    Mutations,
    Evictions,
    Connevents,
    Proxyreqs,
    Proxyevents,
    Proxyuser,
    Deletions,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LruMode {
    Flat,
    Segmented,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LruArg {
    Tune {
        percent_hot: u8,
        percent_warm: u8,
        max_hot_factor: f32,
        max_warm_factor: f32,
    },
    Mode(LruMode),
    TempTtl(i64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerbosityArg {
    Off,
    Error,
    Info,
    Debug,
}

#[derive(Debug, PartialEq)]
pub struct Item {
    pub key: String,
    pub flags: u32,
    pub cas_unique: Option<u64>,
    pub data_block: Vec<u8>,
}

#[derive(Debug, PartialEq)]
pub enum PipelineResponse {
    OptionItem(Option<Item>),
    VecItem(Vec<Item>),
    String(String),
    OptionString(Option<String>),
    VecString(Vec<String>),
    Unit(()),
    IncrDecrResult(IncrDecrResult),
    HashMap(HashMap<String, String>),
    MetaGet(MgItem),
    MetaSet(MsItem),
    MetaDelete(MdItem),
    MetaArithmetic(MaItem),
    StorageResult(StorageResult),
    DeleteResult(DeleteResult),
    TouchResult(TouchResult),
    LruCrawlerResult(LruCrawlerResult),
    LruCrawlerDumpResult(LruCrawlerDumpResult),
    SlabsReassignResult(SlabsReassignResult),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipelineExpect {
    RetrievalOne,
    RetrievalMulti,
    Storage { noreply: bool },
    Delete { noreply: bool },
    IncrDecr { noreply: bool },
    Touch { noreply: bool },
    Version,
    Ok { noreply: bool },
    Stats,
    LruCrawler,
    SlabsReassign,
    LruCrawlerMetaDump,
    LruCrawlerMgDump,
    Mn,
    Me,
    MetaGet,
    MetaSet,
    MetaDelete,
    MetaArithmetic,
    Auth,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MsMode {
    Add,
    Append,
    Prepend,
    Replace,
    Set,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaMode {
    Incr,
    Decr,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MsFlag {
    /// Treat the key as binary. The caller passes the key already
    /// base64-encoded; the library does not encode it.
    Base64Key,
    ReturnCas,
    CompareCas(u64),
    NewCas(u64),
    SetFlags(u32),
    Invalidate,
    ReturnKey,
    Opaque(String),
    ReturnSize,
    Ttl(i64),
    Mode(MsMode),
    Autovivify(i64),
    ProxyHint(String),
    LocationHint(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MgFlag {
    /// Treat the key as binary. The caller passes the key already
    /// base64-encoded; the library does not encode it.
    Base64Key,
    ReturnCas,
    CheckCas(u64),
    ReturnFlags,
    ReturnHit,
    ReturnKey,
    ReturnLastAccess,
    Opaque(String),
    ReturnSize,
    ReturnTtl,
    UnBump,
    ReturnValue,
    NewCas(u64),
    Autovivify(i64),
    RecacheTtl(i64),
    UpdateTtl(i64),
    ProxyHint(String),
    LocationHint(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MdFlag {
    /// Treat the key as binary. The caller passes the key already
    /// base64-encoded; the library does not encode it.
    Base64Key,
    CompareCas(u64),
    NewCas(u64),
    Invalidate,
    ReturnKey,
    Opaque(String),
    UpdateTtl(i64),
    LeaveKey,
    ProxyHint(String),
    LocationHint(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaFlag {
    /// Treat the key as binary. The caller passes the key already
    /// base64-encoded; the library does not encode it.
    Base64Key,
    CompareCas(u64),
    NewCas(u64),
    AutoCreate(i64),
    InitValue(u64),
    DeltaApply(u64),
    UpdateTtl(i64),
    Mode(MaMode),
    Opaque(String),
    ReturnTtl,
    ReturnCas,
    ReturnValue,
    ReturnKey,
    ProxyHint(String),
    LocationHint(String),
}

#[derive(Debug, PartialEq)]
pub struct MgItem {
    pub status: MgStatus,
    pub base64_key: bool,
    pub cas: Option<u64>,
    pub flags: Option<u32>,
    pub hit: Option<u8>,
    pub key: Option<String>,
    pub last_access_ttl: Option<i64>,
    pub opaque: Option<String>,
    pub size: Option<usize>,
    pub ttl: Option<i64>,
    pub data_block: Option<Vec<u8>>,
    pub won_recache: bool,
    pub stale: bool,
    pub already_win: bool,
}

#[derive(Debug, PartialEq)]
pub struct MsItem {
    pub status: StorageResult,
    pub cas: Option<u64>,
    pub key: Option<String>,
    pub opaque: Option<String>,
    pub size: Option<usize>,
    pub base64_key: bool,
}

#[derive(Debug, PartialEq)]
pub struct MdItem {
    pub status: MdStatus,
    pub key: Option<String>,
    pub opaque: Option<String>,
    pub base64_key: bool,
}

#[derive(Debug, PartialEq)]
pub struct MaItem {
    pub status: MaStatus,
    pub opaque: Option<String>,
    pub ttl: Option<i64>,
    pub cas: Option<u64>,
    pub number: Option<u64>,
    pub key: Option<String>,
    pub base64_key: bool,
}

/// Root certificates used to verify a TLS server.
#[derive(Default, Debug, Clone, Copy)]
pub enum TrustStore<'a> {
    /// Trust only the system trust store (or the bundled roots for rustls).
    #[default]
    SystemOnly,
    /// Trust only the certificates in the given PEM file.
    CustomOnly(&'a str),
    /// Trust the system trust store and the certificates in the given PEM file.
    SystemAndCustom(&'a str),
}

/// Server certificate verification policy.
#[derive(Debug, Clone, Copy)]
pub enum ServerVerification<'a> {
    /// Verify the server certificate using the given trust store.
    Verify(TrustStore<'a>),
    /// Accept any certificate and hostname.
    ///
    /// Available only with the `insecure-tls` feature. Intended for local
    /// testing only.
    #[cfg(feature = "insecure-tls")]
    DangerAcceptAll,
}

impl Default for ServerVerification<'_> {
    fn default() -> Self {
        Self::Verify(TrustStore::SystemOnly)
    }
}

/// Client certificate chain and private key in PEM format.
#[derive(Debug, Clone, Copy)]
pub struct ClientIdentity<'a> {
    /// Path to the PEM-encoded client certificate chain.
    pub cert_chain_path: &'a str,
    /// Path to the PEM-encoded private key.
    pub private_key_path: &'a str,
}

/// TLS settings for [`Connection::tls_connect`].
///
/// [`TlsConfig::new`] verifies the server against the system trust store and
/// does not present a client certificate. Use the builder-style methods to
/// customize verification and mutual TLS.
#[derive(Default, Debug, Clone, Copy)]
pub struct TlsConfig<'a> {
    /// How the server certificate is verified.
    pub verification: ServerVerification<'a>,
    /// Optional client certificate chain and private key.
    pub identity: Option<ClientIdentity<'a>>,
}
impl<'a> TlsConfig<'a> {
    /// Creates a configuration that verifies the server against the system
    /// trust store.
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_system_only() -> Self {
        Self::new()
    }

    /// Creates a configuration that trusts only the certificates in `ca_path`.
    pub fn with_custom_ca_only(ca_path: &'a str) -> Self {
        Self {
            verification: ServerVerification::Verify(TrustStore::CustomOnly(ca_path)),
            identity: None,
        }
    }

    /// Creates a configuration that trusts the system roots and the
    /// certificates in `ca_path`.
    pub fn with_additional_ca(ca_path: &'a str) -> Self {
        Self {
            verification: ServerVerification::Verify(TrustStore::SystemAndCustom(ca_path)),
            identity: None,
        }
    }

    /// Creates a configuration that accepts any server certificate and
    /// hostname.
    ///
    /// Available only with the `insecure-tls` feature. Intended for local
    /// testing only.
    #[cfg(feature = "insecure-tls")]
    pub fn danger_accept_all() -> Self {
        Self {
            verification: ServerVerification::DangerAcceptAll,
            identity: None,
        }
    }

    /// Presents a client certificate chain and private key for mutual TLS.
    ///
    /// Both files must be PEM-encoded.
    pub fn with_client_identity(
        mut self,
        cert_chain_path: &'a str,
        private_key_path: &'a str,
    ) -> Self {
        self.identity = Some(ClientIdentity {
            cert_chain_path,
            private_key_path,
        });
        self
    }
}

async fn parse_storage_rp<S: AsyncBufRead + Unpin>(
    s: &mut S,
    noreply: bool,
) -> Result<StorageResult> {
    parse_storage_rp_with(s, noreply, &mut Vec::new()).await
}

async fn parse_storage_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    noreply: bool,
    line: &mut Vec<u8>,
) -> Result<StorageResult> {
    if noreply {
        return Ok(StorageResult::NoReply);
    }
    line.clear();
    s.read_until(b'\n', line).await?;
    match line.as_slice() {
        b"STORED\r\n" => Ok(StorageResult::Stored),
        b"NOT_STORED\r\n" => Ok(StorageResult::NotStored),
        b"EXISTS\r\n" => Ok(StorageResult::Exists),
        b"NOT_FOUND\r\n" => Ok(StorageResult::NotFound),
        _ => Err(check_error(line)),
    }
}

/// Parses a single `VALUE` header plus the following data block.
async fn parse_item_line<S: AsyncBufRead + Unpin>(s: &mut S, line: &[u8]) -> Result<Item> {
    let mut split = line.split(|&b| b == b' ');
    split.next();
    let key = split.next().ok_or_else(|| parse_err_bytes(line))?;
    let flags = atoi::atoi(split.next().ok_or_else(|| parse_err_bytes(line))?)
        .ok_or_else(|| parse_err_bytes(line))?;
    let bytes = atoi::atoi(
        split
            .next()
            .ok_or_else(|| parse_err_bytes(line))?
            .trim_ascii(),
    )
    .ok_or_else(|| parse_err_bytes(line))?;
    let cas_unique = match split.next() {
        Some(x) => Some(atoi::atoi(x.trim_ascii()).ok_or_else(|| parse_err_bytes(line))?),
        None => None,
    };
    if bytes > MAX_ITEM_SIZE {
        return Err(parse_err("item size too large"));
    }
    let mut data_block = vec![0; bytes + 2];
    s.read_exact(&mut data_block).await?;
    data_block.truncate(bytes);
    Ok(Item {
        key: String::from_utf8_lossy(key).into_owned(),
        flags,
        cas_unique,
        data_block,
    })
}

async fn parse_retrieval_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<Vec<Item>> {
    parse_retrieval_rp_with(s, &mut Vec::new()).await
}

async fn parse_retrieval_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<Vec<Item>> {
    let mut items = Vec::new();
    while s.read_until(b'\n', line).await? > 0 && line.starts_with(b"VALUE") {
        items.push(parse_item_line(s, line).await?);
        line.clear();
    }
    match line.as_slice() {
        b"END\r\n" => Ok(items),
        _ => Err(check_error(line)),
    }
}

/// Single-key retrieval avoids allocating a `Vec` for the response.
async fn parse_retrieval_one_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<Option<Item>> {
    if s.read_until(b'\n', line).await? == 0 || !line.starts_with(b"VALUE") {
        return match line.as_slice() {
            b"END\r\n" => Ok(None),
            _ => Err(check_error(line)),
        };
    }
    let item = parse_item_line(s, line).await?;
    line.clear();
    s.read_until(b'\n', line).await?;
    match line.as_slice() {
        b"END\r\n" => Ok(Some(item)),
        _ => Err(check_error(line)),
    }
}

async fn parse_version_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<String> {
    parse_version_rp_with(s, &mut Vec::new()).await
}

async fn parse_version_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<String> {
    line.clear();
    s.read_until(b'\n', line).await?;
    if let Some(value) = line.strip_prefix(b"VERSION ") {
        Ok(String::from_utf8_lossy(value.trim_ascii()).into_owned())
    } else {
        Err(check_error(line))
    }
}

async fn parse_ok_rp<S: AsyncBufRead + Unpin>(s: &mut S, noreply: bool) -> Result<()> {
    parse_ok_rp_with(s, noreply, &mut Vec::new()).await
}

async fn parse_ok_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    noreply: bool,
    line: &mut Vec<u8>,
) -> Result<()> {
    if noreply {
        return Ok(());
    }
    line.clear();
    s.read_until(b'\n', line).await?;
    match line.as_slice() {
        b"OK\r\n" => Ok(()),
        _ => Err(check_error(line)),
    }
}

async fn parse_delete_rp<S: AsyncBufRead + Unpin>(
    s: &mut S,
    noreply: bool,
) -> Result<DeleteResult> {
    parse_delete_rp_with(s, noreply, &mut Vec::new()).await
}

async fn parse_delete_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    noreply: bool,
    line: &mut Vec<u8>,
) -> Result<DeleteResult> {
    if noreply {
        return Ok(DeleteResult::NoReply);
    }
    line.clear();
    s.read_until(b'\n', line).await?;
    match line.as_slice() {
        b"DELETED\r\n" => Ok(DeleteResult::Deleted),
        b"NOT_FOUND\r\n" => Ok(DeleteResult::NotFound),
        _ => Err(check_error(line)),
    }
}

async fn parse_auth_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<()> {
    parse_auth_rp_with(s, &mut Vec::new()).await
}

async fn parse_auth_rp_with<S: AsyncBufRead + Unpin>(s: &mut S, line: &mut Vec<u8>) -> Result<()> {
    line.clear();
    s.read_until(b'\n', line).await?;
    match line.as_slice() {
        b"STORED\r\n" => Ok(()),
        _ => Err(check_error(line)),
    }
}

async fn parse_incr_decr_rp<S: AsyncBufRead + Unpin>(
    s: &mut S,
    noreply: bool,
) -> Result<IncrDecrResult> {
    parse_incr_decr_rp_with(s, noreply, &mut Vec::new()).await
}

async fn parse_incr_decr_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    noreply: bool,
    line: &mut Vec<u8>,
) -> Result<IncrDecrResult> {
    if noreply {
        return Ok(IncrDecrResult::NoReply);
    }
    line.clear();
    s.read_until(b'\n', line).await?;
    if line == b"NOT_FOUND\r\n" {
        return Ok(IncrDecrResult::NotFound);
    }
    match atoi::atoi(line.trim_ascii()) {
        Some(v) => Ok(IncrDecrResult::Value(v)),
        None => Err(check_error(line)),
    }
}

async fn parse_touch_rp<S: AsyncBufRead + Unpin>(s: &mut S, noreply: bool) -> Result<TouchResult> {
    parse_touch_rp_with(s, noreply, &mut Vec::new()).await
}

async fn parse_touch_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    noreply: bool,
    line: &mut Vec<u8>,
) -> Result<TouchResult> {
    if noreply {
        return Ok(TouchResult::NoReply);
    }
    line.clear();
    s.read_until(b'\n', line).await?;
    match line.as_slice() {
        b"TOUCHED\r\n" => Ok(TouchResult::Touched),
        b"NOT_FOUND\r\n" => Ok(TouchResult::NotFound),
        _ => Err(check_error(line)),
    }
}

async fn parse_stats_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<HashMap<String, String>> {
    parse_stats_rp_with(s, &mut Vec::new()).await
}

async fn parse_stats_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<HashMap<String, String>> {
    let mut items = HashMap::new();
    line.clear();
    while s.read_until(b'\n', line).await? > 0 && line.starts_with(b"STAT") {
        // Split only twice: a statistic value may itself contain spaces.
        let mut split = line.splitn(3, |&b| b == b' ');
        split.next();
        let (k, v) = (
            split.next().ok_or_else(|| parse_err_bytes(line))?,
            split
                .next()
                .ok_or_else(|| parse_err_bytes(line))?
                .trim_ascii(),
        );
        items.insert(
            String::from_utf8_lossy(k).into_owned(),
            String::from_utf8_lossy(v).into_owned(),
        );
        line.clear();
    }
    match line.as_slice() {
        b"END\r\n" => Ok(items),
        _ => Err(check_error(line)),
    }
}

async fn parse_lru_crawler_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<LruCrawlerResult> {
    parse_lru_crawler_rp_with(s, &mut Vec::new()).await
}

async fn parse_lru_crawler_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<LruCrawlerResult> {
    line.clear();
    s.read_until(b'\n', line).await?;
    if line == b"OK\r\n" {
        return Ok(LruCrawlerResult::Ok);
    }
    if let Some(value) = line.strip_prefix(b"BUSY ") {
        return Ok(LruCrawlerResult::Busy(
            String::from_utf8_lossy(value.trim_ascii()).into_owned(),
        ));
    }
    if let Some(value) = line.strip_prefix(b"BADCLASS ") {
        return Ok(LruCrawlerResult::BadClass(
            String::from_utf8_lossy(value.trim_ascii()).into_owned(),
        ));
    }
    Err(check_error(line))
}

async fn parse_lru_crawler_metadump_rp<S: AsyncBufRead + Unpin>(
    s: &mut S,
) -> Result<LruCrawlerDumpResult> {
    parse_lru_crawler_metadump_rp_with(s, &mut Vec::new()).await
}

async fn parse_lru_crawler_metadump_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<LruCrawlerDumpResult> {
    let mut items = Vec::new();
    line.clear();
    s.read_until(b'\n', line).await?;
    if let Some(value) = line.strip_prefix(b"BUSY ") {
        return Ok(LruCrawlerDumpResult::Busy(
            String::from_utf8_lossy(value.trim_ascii()).into_owned(),
        ));
    }
    if let Some(value) = line.strip_prefix(b"BADCLASS ") {
        return Ok(LruCrawlerDumpResult::BadClass(
            String::from_utf8_lossy(value.trim_ascii()).into_owned(),
        ));
    }
    if line == b"OK\r\n" {
        while {
            line.clear();
            s.read_until(b'\n', line).await? > 0
        } && line.starts_with(b"key=")
        {
            items.push(String::from_utf8_lossy(line.trim_ascii()).into_owned())
        }
    }
    match line.as_slice() {
        b"END\r\n" => Ok(LruCrawlerDumpResult::Ok(items)),
        _ => Err(check_error(line)),
    }
}

async fn parse_lru_crawler_mgdump_rp<S: AsyncBufRead + Unpin>(
    s: &mut S,
) -> Result<LruCrawlerDumpResult> {
    parse_lru_crawler_mgdump_rp_with(s, &mut Vec::new()).await
}

async fn parse_lru_crawler_mgdump_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<LruCrawlerDumpResult> {
    let mut items = Vec::new();
    line.clear();
    s.read_until(b'\n', line).await?;
    if let Some(value) = line.strip_prefix(b"BUSY ") {
        return Ok(LruCrawlerDumpResult::Busy(
            String::from_utf8_lossy(value.trim_ascii()).into_owned(),
        ));
    }
    if let Some(value) = line.strip_prefix(b"BADCLASS ") {
        return Ok(LruCrawlerDumpResult::BadClass(
            String::from_utf8_lossy(value.trim_ascii()).into_owned(),
        ));
    }
    if line == b"OK\r\n" {
        while {
            line.clear();
            s.read_until(b'\n', line).await? > 0
        } && line.starts_with(b"mg ")
        {
            items.push(String::from_utf8_lossy(line).into_owned())
        }
    }
    match line.as_slice() {
        b"EN\r\n" => Ok(LruCrawlerDumpResult::Ok(items)),
        _ => Err(check_error(line)),
    }
}

async fn parse_mn_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<()> {
    parse_mn_rp_with(s, &mut Vec::new()).await
}

async fn parse_mn_rp_with<S: AsyncBufRead + Unpin>(s: &mut S, line: &mut Vec<u8>) -> Result<()> {
    line.clear();
    s.read_until(b'\n', line).await?;
    match line.as_slice() {
        b"MN\r\n" => Ok(()),
        _ => Err(check_error(line)),
    }
}

async fn parse_me_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<Option<String>> {
    parse_me_rp_with(s, &mut Vec::new()).await
}

async fn parse_me_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<Option<String>> {
    line.clear();
    s.read_until(b'\n', line).await?;
    if line == b"EN\r\n" {
        Ok(None)
    } else if let Some(value) = line.strip_prefix(b"ME ") {
        Ok(Some(
            String::from_utf8_lossy(value.trim_ascii()).into_owned(),
        ))
    } else {
        Err(check_error(line))
    }
}

async fn parse_mg_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<MgItem> {
    parse_mg_rp_with(s, &mut Vec::new()).await
}

async fn parse_mg_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<MgItem> {
    line.clear();
    s.read_until(b'\n', line).await?;
    let status;
    let (
        mut base64_key,
        mut cas,
        mut flags,
        mut hit,
        mut key,
        mut last_access_ttl,
        mut opaque,
        mut size,
        mut ttl,
        mut data_block,
        mut won_recache,
        mut stale,
        mut already_win,
    ) = (
        false, None, None, None, None, None, None, None, None, None, false, false, false,
    );
    let mut split = line.trim_ascii().split(|&b| b == b' ');
    let data_len: Option<usize> = if line.starts_with(b"VA") {
        status = MgStatus::WithBody;
        split.next();
        Some(
            atoi::atoi(
                split
                    .next()
                    .ok_or_else(|| parse_err_bytes(line))?
                    .trim_ascii(),
            )
            .ok_or_else(|| parse_err_bytes(line))?,
        )
    } else if line.starts_with(b"HD") {
        status = MgStatus::WithoutBody;
        split.next();
        None
    } else if line.starts_with(b"EN") {
        status = MgStatus::NotFound;
        split.next();
        None
    } else {
        return Err(check_error(line));
    };
    for flag in split {
        let Some((&tag, f)) = flag.split_first() else {
            return Err(parse_err_bytes(line));
        };
        match tag {
            b'b' => base64_key = true,
            b'c' => cas = Some(atoi::atoi(f).ok_or_else(|| parse_err_bytes(line))?),
            b'f' => flags = Some(atoi::atoi(f).ok_or_else(|| parse_err_bytes(line))?),
            b'h' => hit = Some(atoi::atoi(f).ok_or_else(|| parse_err_bytes(line))?),
            b'k' => key = Some(String::from_utf8_lossy(f).into_owned()),
            b'l' => last_access_ttl = Some(atoi::atoi(f).ok_or_else(|| parse_err_bytes(line))?),
            b'O' => opaque = Some(String::from_utf8_lossy(f).into_owned()),
            b's' => size = Some(atoi::atoi(f).ok_or_else(|| parse_err_bytes(line))?),
            b't' => ttl = Some(atoi::atoi(f).ok_or_else(|| parse_err_bytes(line))?),
            b'W' => won_recache = true,
            b'X' => stale = true,
            b'Z' => already_win = true,
            other => {
                return Err(parse_err(format!("unexpected mg flag: {}", other as char)));
            }
        }
    }
    if let Some(bytes) = data_len {
        if bytes > MAX_ITEM_SIZE {
            return Err(parse_err("item size too large"));
        }
        let mut buf = vec![0; bytes + 2];
        s.read_exact(&mut buf).await?;
        buf.truncate(bytes);
        data_block = Some(buf);
    }
    Ok(MgItem {
        status,
        base64_key,
        cas,
        flags,
        hit,
        key,
        last_access_ttl,
        opaque,
        size,
        ttl,
        data_block,
        won_recache,
        stale,
        already_win,
    })
}

async fn parse_ms_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<MsItem> {
    parse_ms_rp_with(s, &mut Vec::new()).await
}

async fn parse_ms_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<MsItem> {
    line.clear();
    s.read_until(b'\n', line).await?;
    let (mut cas, mut key, mut opaque, mut size, mut base64_key) = (None, None, None, None, false);
    let status = if line.starts_with(b"HD") {
        StorageResult::Stored
    } else if line.starts_with(b"NS") {
        StorageResult::NotStored
    } else if line.starts_with(b"EX") {
        StorageResult::Exists
    } else if line.starts_with(b"NF") {
        StorageResult::NotFound
    } else {
        return Err(check_error(line));
    };
    let mut split = line.trim_ascii().split(|&b| b == b' ');
    split.next();
    for flag in split {
        let Some((&tag, f)) = flag.split_first() else {
            return Err(parse_err_bytes(line));
        };
        match tag {
            b'c' => cas = Some(atoi::atoi(f).ok_or_else(|| parse_err_bytes(line))?),
            b'k' => key = Some(String::from_utf8_lossy(f).into_owned()),
            b'O' => opaque = Some(String::from_utf8_lossy(f).into_owned()),
            b's' => size = Some(atoi::atoi(f).ok_or_else(|| parse_err_bytes(line))?),
            b'b' => base64_key = true,
            other => {
                return Err(parse_err(format!("unexpected ms flag: {}", other as char)));
            }
        }
    }
    Ok(MsItem {
        status,
        cas,
        opaque,
        key,
        size,
        base64_key,
    })
}

async fn parse_md_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<MdItem> {
    parse_md_rp_with(s, &mut Vec::new()).await
}

async fn parse_md_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<MdItem> {
    line.clear();
    s.read_until(b'\n', line).await?;
    let (mut key, mut opaque, mut base64_key) = (None, None, false);
    let status = if line.starts_with(b"HD") {
        MdStatus::Deleted
    } else if line.starts_with(b"NF") {
        MdStatus::NotFound
    } else if line.starts_with(b"EX") {
        MdStatus::Exists
    } else {
        return Err(check_error(line));
    };
    let mut split = line.trim_ascii().split(|&b| b == b' ');
    split.next();
    for flag in split {
        let Some((&tag, f)) = flag.split_first() else {
            return Err(parse_err_bytes(line));
        };
        match tag {
            b'k' => key = Some(String::from_utf8_lossy(f).into_owned()),
            b'O' => opaque = Some(String::from_utf8_lossy(f).into_owned()),
            b'b' => base64_key = true,
            other => {
                return Err(parse_err(format!("unexpected md flag: {}", other as char)));
            }
        }
    }
    Ok(MdItem {
        status,
        key,
        opaque,
        base64_key,
    })
}

async fn parse_ma_rp<S: AsyncBufRead + Unpin>(s: &mut S) -> Result<MaItem> {
    parse_ma_rp_with(s, &mut Vec::new()).await
}

async fn parse_ma_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<MaItem> {
    line.clear();
    s.read_until(b'\n', line).await?;
    let status;
    let (mut opaque, mut ttl, mut cas, mut number, mut key, mut base64_key) =
        (None, None, None, None, None, false);
    let mut split = line.trim_ascii().split(|&b| b == b' ');
    let data_len: Option<usize> = if line.starts_with(b"VA") {
        split.next();
        status = MaStatus::WithBody;
        Some(
            atoi::atoi(
                split
                    .next()
                    .ok_or_else(|| parse_err_bytes(line))?
                    .trim_ascii(),
            )
            .ok_or_else(|| parse_err_bytes(line))?,
        )
    } else if line.starts_with(b"HD") {
        split.next();
        status = MaStatus::WithoutBody;
        None
    } else if line.starts_with(b"NS") {
        split.next();
        status = MaStatus::NotStored;
        None
    } else if line.starts_with(b"EX") {
        split.next();
        status = MaStatus::Exists;
        None
    } else if line.starts_with(b"NF") {
        split.next();
        status = MaStatus::NotFound;
        None
    } else {
        return Err(check_error(line));
    };
    for flag in split {
        let Some((&tag, f)) = flag.split_first() else {
            return Err(parse_err_bytes(line));
        };
        match tag {
            b'O' => opaque = Some(String::from_utf8_lossy(f).into_owned()),
            b't' => ttl = Some(atoi::atoi(f).ok_or_else(|| parse_err_bytes(line))?),
            b'c' => cas = Some(atoi::atoi(f).ok_or_else(|| parse_err_bytes(line))?),
            b'k' => key = Some(String::from_utf8_lossy(f).into_owned()),
            b'b' => base64_key = true,
            other => {
                return Err(parse_err(format!("unexpected ma flag: {}", other as char)));
            }
        }
    }
    if let Some(bytes) = data_len {
        if bytes > MAX_ITEM_SIZE {
            return Err(parse_err("item size too large"));
        }
        let mut buf = vec![0; bytes + 2];
        s.read_exact(&mut buf).await?;
        buf.truncate(bytes);
        number = Some(atoi::atoi(&buf).ok_or_else(|| parse_err_bytes(&buf))?);
    }
    Ok(MaItem {
        status,
        opaque,
        ttl,
        cas,
        number,
        key,
        base64_key,
    })
}

async fn parse_slabs_reassign_rp<S: AsyncBufRead + Unpin>(
    s: &mut S,
) -> Result<SlabsReassignResult> {
    parse_slabs_reassign_rp_with(s, &mut Vec::new()).await
}

async fn parse_slabs_reassign_rp_with<S: AsyncBufRead + Unpin>(
    s: &mut S,
    line: &mut Vec<u8>,
) -> Result<SlabsReassignResult> {
    line.clear();
    s.read_until(b'\n', line).await?;
    if line == b"OK\r\n" {
        return Ok(SlabsReassignResult::Ok);
    }
    if let Some(value) = line.strip_prefix(b"BUSY ") {
        return Ok(SlabsReassignResult::Busy(owned_trim(value)));
    }
    if let Some(value) = line.strip_prefix(b"BADCLASS ") {
        return Ok(SlabsReassignResult::BadClass(owned_trim(value)));
    }
    if let Some(value) = line.strip_prefix(b"NOSPARE ") {
        return Ok(SlabsReassignResult::NoSpare(owned_trim(value)));
    }
    if let Some(value) = line.strip_prefix(b"NOTFULL ") {
        return Ok(SlabsReassignResult::NotFull(owned_trim(value)));
    }
    if let Some(value) = line.strip_prefix(b"UNSAFE ") {
        return Ok(SlabsReassignResult::UnSafe(owned_trim(value)));
    }
    if let Some(value) = line.strip_prefix(b"SAME ") {
        return Ok(SlabsReassignResult::Same(owned_trim(value)));
    }
    Err(check_error(line))
}

/// Appends an integer to a byte buffer without going through the `fmt`
/// machinery.
fn push_int<T: itoa::Integer>(w: &mut Vec<u8>, value: T) {
    let mut buf = itoa::Buffer::new();
    w.extend_from_slice(buf.format(value).as_bytes());
}

fn build_storage_cmd_into(
    w: &mut Vec<u8>,
    command_name: &[u8],
    key: &[u8],
    flags: u32,
    exptime: i64,
    cas_unique: Option<u64>,
    noreply: bool,
    data_block: &[u8],
) -> Result<()> {
    validate_key(key)?;
    w.reserve(command_name.len() + key.len() + data_block.len() + 96);
    w.extend_from_slice(command_name);
    w.push(b' ');
    w.extend(key);
    w.push(b' ');
    push_int(w, flags);
    w.push(b' ');
    push_int(w, exptime);
    w.push(b' ');
    push_int(w, data_block.len());
    if let Some(x) = cas_unique {
        w.push(b' ');
        push_int(w, x);
    }
    if noreply {
        w.extend(b" noreply")
    }
    w.extend(b"\r\n");
    w.extend(data_block);
    w.extend(b"\r\n");
    Ok(())
}

fn build_storage_cmd(
    command_name: &[u8],
    key: &[u8],
    flags: u32,
    exptime: i64,
    cas_unique: Option<u64>,
    noreply: bool,
    data_block: &[u8],
) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_storage_cmd_into(
        &mut w,
        command_name,
        key,
        flags,
        exptime,
        cas_unique,
        noreply,
        data_block,
    )?;
    Ok(w)
}

fn build_retrieval_cmd_into<K: AsRef<[u8]>>(
    w: &mut Vec<u8>,
    command_name: &[u8],
    exptime: Option<i64>,
    keys: &[K],
) -> Result<()> {
    for k in keys {
        validate_key(k.as_ref())?
    }
    w.reserve(
        command_name.len()
            + 2
            + keys.iter().map(|k| k.as_ref().len() + 1).sum::<usize>()
            + if exptime.is_some() { 21 } else { 0 },
    );
    w.extend_from_slice(command_name);
    if let Some(x) = exptime {
        w.push(b' ');
        push_int(w, x);
    }
    keys.iter().for_each(|x| {
        w.push(b' ');
        w.extend(x.as_ref())
    });
    w.extend(b"\r\n");
    Ok(())
}

fn build_retrieval_cmd(
    command_name: &[u8],
    exptime: Option<i64>,
    keys: &[&[u8]],
) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_retrieval_cmd_into(&mut w, command_name, exptime, keys)?;
    Ok(w)
}

fn build_version_cmd() -> &'static [u8] {
    b"version\r\n"
}

fn build_quit_cmd() -> &'static [u8] {
    b"quit\r\n"
}

fn build_shutdown_cmd(graceful: bool) -> &'static [u8] {
    if graceful {
        b"shutdown graceful\r\n"
    } else {
        b"shutdown\r\n"
    }
}

fn build_cache_memlimit_cmd_into(w: &mut Vec<u8>, limit: usize, noreply: bool) {
    w.extend_from_slice(b"cache_memlimit ");
    push_int(w, limit);
    if noreply {
        w.extend(b" noreply");
    }
    w.extend(b"\r\n");
}

fn build_cache_memlimit_cmd(limit: usize, noreply: bool) -> Vec<u8> {
    let mut w = Vec::new();
    build_cache_memlimit_cmd_into(&mut w, limit, noreply);
    w
}

fn build_flush_all_cmd_into(w: &mut Vec<u8>, exptime: Option<i64>, noreply: bool) {
    w.extend_from_slice(b"flush_all");
    if let Some(x) = exptime {
        w.push(b' ');
        push_int(w, x);
    }
    if noreply {
        w.extend(b" noreply")
    }
    w.extend(b"\r\n");
}

fn build_flush_all_cmd(exptime: Option<i64>, noreply: bool) -> Vec<u8> {
    let mut w = Vec::new();
    build_flush_all_cmd_into(&mut w, exptime, noreply);
    w
}

fn build_delete_cmd_into(w: &mut Vec<u8>, key: &[u8], noreply: bool) -> Result<()> {
    validate_key(key)?;
    w.extend_from_slice(b"delete ");
    w.extend(key);
    if noreply {
        w.extend(b" noreply")
    }
    w.extend(b"\r\n");
    Ok(())
}

fn build_delete_cmd(key: &[u8], noreply: bool) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_delete_cmd_into(&mut w, key, noreply)?;
    Ok(w)
}

/// Rejects credentials that would break the ASCII auth framing.
///
/// The payload is `username password` with a single space as the separator, so
/// whitespace or a line break in either part would inject commands.
fn validate_auth_part(part: &[u8]) -> Result<()> {
    if part.iter().any(|&b| b <= 0x20 || b == 0x7f) {
        return Err(MemcachedError::InvalidInput(
            "username and password must not contain whitespace or control characters".to_owned(),
        ));
    }
    Ok(())
}

fn build_auth_cmd_into(w: &mut Vec<u8>, username: &[u8], password: &[u8]) -> Result<()> {
    validate_auth_part(username)?;
    validate_auth_part(password)?;
    w.extend_from_slice(b"set _ _ _ ");
    push_int(w, username.len() + password.len() + 1);
    w.extend(b"\r\n");
    w.extend(username);
    w.push(b' ');
    w.extend(password);
    w.extend(b"\r\n");
    Ok(())
}

fn build_auth_cmd(username: &[u8], password: &[u8]) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_auth_cmd_into(&mut w, username, password)?;
    Ok(w)
}

fn build_incr_decr_cmd_into(
    w: &mut Vec<u8>,
    command_name: &[u8],
    key: &[u8],
    value: u64,
    noreply: bool,
) -> Result<()> {
    validate_key(key)?;
    w.extend_from_slice(command_name);
    w.push(b' ');
    w.extend(key);
    w.push(b' ');
    push_int(w, value);
    if noreply {
        w.extend(b" noreply");
    }
    w.extend(b"\r\n");
    Ok(())
}

fn build_incr_decr_cmd(
    command_name: &[u8],
    key: &[u8],
    value: u64,
    noreply: bool,
) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_incr_decr_cmd_into(&mut w, command_name, key, value, noreply)?;
    Ok(w)
}

fn build_touch_cmd_into(w: &mut Vec<u8>, key: &[u8], exptime: i64, noreply: bool) -> Result<()> {
    validate_key(key)?;
    w.extend_from_slice(b"touch ");
    w.extend(key);
    w.push(b' ');
    push_int(w, exptime);
    if noreply {
        w.extend(b" noreply");
    }
    w.extend(b"\r\n");
    Ok(())
}

fn build_touch_cmd(key: &[u8], exptime: i64, noreply: bool) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_touch_cmd_into(&mut w, key, exptime, noreply)?;
    Ok(w)
}

fn build_stats_cmd(arg: Option<StatsArg>) -> &'static [u8] {
    match arg {
        Some(a) => match a {
            StatsArg::Settings => b"stats settings\r\n",
            StatsArg::Items => b"stats items\r\n",
            StatsArg::Sizes => b"stats sizes\r\n",
            StatsArg::Slabs => b"stats slabs\r\n",
            StatsArg::Conns => b"stats conns\r\n",
            StatsArg::Proxy => b"stats proxy\r\n",
        },
        None => b"stats\r\n",
    }
}

fn build_slabs_automove_cmd(arg: SlabsAutomoveArg) -> &'static [u8] {
    match arg {
        SlabsAutomoveArg::Zero => b"slabs automove 0\r\n",
        SlabsAutomoveArg::One => b"slabs automove 1\r\n",
        SlabsAutomoveArg::Two => b"slabs automove 2\r\n",
    }
}

fn build_lru_crawler_cmd(arg: LruCrawlerArg) -> &'static [u8] {
    match arg {
        LruCrawlerArg::Enable => b"lru_crawler enable\r\n",
        LruCrawlerArg::Disable => b"lru_crawler disable\r\n",
    }
}

fn build_lru_crawler_sleep_cmd_into(w: &mut Vec<u8>, microseconds: usize) {
    w.extend_from_slice(b"lru_crawler sleep ");
    push_int(w, microseconds);
    w.extend(b"\r\n");
}

fn build_lru_crawler_sleep_cmd(microseconds: usize) -> Vec<u8> {
    let mut w = Vec::new();
    build_lru_crawler_sleep_cmd_into(&mut w, microseconds);
    w
}

fn build_lru_crawler_tocrawl_cmd_into(w: &mut Vec<u8>, arg: u32) {
    w.extend_from_slice(b"lru_crawler tocrawl ");
    push_int(w, arg);
    w.extend(b"\r\n");
}

fn build_lru_crawler_tocrawl_cmd(arg: u32) -> Vec<u8> {
    let mut w = Vec::new();
    build_lru_crawler_tocrawl_cmd_into(&mut w, arg);
    w
}

fn build_lru_crawler_crawl_cmd_into(w: &mut Vec<u8>, arg: LruCrawlerCrawlArg) {
    w.extend_from_slice(b"lru_crawler crawl ");
    match arg {
        LruCrawlerCrawlArg::Classids(ids) => ids.iter().enumerate().for_each(|(index, id)| {
            if index != 0 {
                w.push(b',');
            }
            push_int(w, *id);
        }),
        LruCrawlerCrawlArg::All => w.extend(b"all"),
    }
    w.extend(b"\r\n");
}

fn build_lru_crawler_crawl_cmd(arg: LruCrawlerCrawlArg) -> Vec<u8> {
    let mut w = Vec::new();
    build_lru_crawler_crawl_cmd_into(&mut w, arg);
    w
}

fn build_slabs_reassign_cmd_into(w: &mut Vec<u8>, source_class: isize, dest_class: isize) {
    w.extend_from_slice(b"slabs reassign ");
    push_int(w, source_class);
    w.push(b' ');
    push_int(w, dest_class);
    w.extend(b"\r\n");
}

fn build_slabs_reassign_cmd(source_class: isize, dest_class: isize) -> Vec<u8> {
    let mut w = Vec::new();
    build_slabs_reassign_cmd_into(&mut w, source_class, dest_class);
    w
}

fn build_lru_crawler_metadump_cmd_into(w: &mut Vec<u8>, arg: LruCrawlerMetadumpArg) {
    w.extend_from_slice(b"lru_crawler metadump ");
    match arg {
        LruCrawlerMetadumpArg::Classids(ids) => ids.iter().enumerate().for_each(|(index, id)| {
            if index != 0 {
                w.push(b',');
            }
            push_int(w, *id);
        }),
        LruCrawlerMetadumpArg::All => w.extend(b"all"),
        LruCrawlerMetadumpArg::Hash => w.extend(b"hash"),
    }
    w.extend(b"\r\n");
}

fn build_lru_crawler_metadump_cmd(arg: LruCrawlerMetadumpArg) -> Vec<u8> {
    let mut w = Vec::new();
    build_lru_crawler_metadump_cmd_into(&mut w, arg);
    w
}

fn build_lru_crawler_mgdump_cmd_into(w: &mut Vec<u8>, arg: LruCrawlerMgdumpArg) {
    w.extend_from_slice(b"lru_crawler mgdump ");
    match arg {
        LruCrawlerMgdumpArg::Classids(ids) => ids.iter().enumerate().for_each(|(index, id)| {
            if index != 0 {
                w.push(b',');
            }
            push_int(w, *id);
        }),
        LruCrawlerMgdumpArg::All => w.extend(b"all"),
        LruCrawlerMgdumpArg::Hash => w.extend(b"hash"),
    }
    w.extend(b"\r\n");
}

fn build_lru_crawler_mgdump_cmd(arg: LruCrawlerMgdumpArg) -> Vec<u8> {
    let mut w = Vec::new();
    build_lru_crawler_mgdump_cmd_into(&mut w, arg);
    w
}

fn build_mn_cmd() -> &'static [u8] {
    b"mn\r\n"
}

fn build_me_cmd_into(w: &mut Vec<u8>, key: &[u8]) -> Result<()> {
    validate_key(key)?;
    w.extend_from_slice(b"me ");
    w.extend(key);
    w.extend(b"\r\n");
    Ok(())
}

fn build_me_cmd(key: &[u8]) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_me_cmd_into(&mut w, key)?;
    Ok(w)
}

fn build_watch_cmd(arg: &[WatchArg]) -> Vec<u8> {
    let mut w = Vec::from(b"watch");
    arg.iter().for_each(|a| {
        w.extend(match a {
            WatchArg::Fetchers => b" fetchers".as_slice(),
            WatchArg::Mutations => b" mutations",
            WatchArg::Evictions => b" evictions",
            WatchArg::Connevents => b" connevents",
            WatchArg::Proxyreqs => b" proxyreqs",
            WatchArg::Proxyevents => b" proxyevents",
            WatchArg::Proxyuser => b" proxyuser",
            WatchArg::Deletions => b" deletions",
        })
    });
    w.extend(b"\r\n");
    w
}

fn write_mc_cmd<F>(
    w: &mut Vec<u8>,
    command_name: &[u8],
    key: &[u8],
    write_flags: F,
    data_block: Option<&[u8]>,
) -> Result<()>
where
    F: FnOnce(&mut Vec<u8>) -> Result<()>,
{
    validate_key(key)?;
    w.reserve(command_name.len() + key.len() + data_block.map_or(0, |x| x.len()) + 32);
    w.extend_from_slice(command_name);
    w.push(b' ');
    w.extend(key);
    if let Some(x) = data_block {
        w.push(b' ');
        push_int(w, x.len());
        write_flags(w)?;
        w.extend(b"\r\n");
        w.extend(x);
        w.extend(b"\r\n");
    } else {
        write_flags(w)?;
        w.extend(b"\r\n");
    }
    Ok(())
}

fn build_mc_cmd_into<F>(
    w: &mut Vec<u8>,
    command_name: &[u8],
    key: &[u8],
    write_flags: F,
    data_block: Option<&[u8]>,
) -> Result<()>
where
    F: FnOnce(&mut Vec<u8>) -> Result<()>,
{
    validate_key(key)?;
    w.reserve(command_name.len() + key.len() + data_block.map_or(0, |x| x.len()) + 32);
    w.extend_from_slice(command_name);
    w.push(b' ');
    w.extend(key);
    if let Some(x) = data_block {
        w.push(b' ');
        push_int(w, x.len());
        write_flags(w)?;
        w.extend(b"\r\n");
        w.extend(x);
        w.extend(b"\r\n");
    } else {
        write_flags(w)?;
        w.extend(b"\r\n");
    }
    Ok(())
}

fn build_mc_cmd(
    command_name: &[u8],
    key: &[u8],
    flags: &[u8],
    data_block: Option<&[u8]>,
) -> Result<Vec<u8>> {
    let mut w = Vec::with_capacity(
        command_name.len() + key.len() + flags.len() + data_block.map_or(0, |x| x.len()) + 32,
    );
    build_mc_cmd_into(
        &mut w,
        command_name,
        key,
        |w| {
            w.extend_from_slice(flags);
            Ok(())
        },
        data_block,
    )?;
    Ok(w)
}

fn build_ms_flags_into(w: &mut Vec<u8>, flags: &[MsFlag]) -> Result<()> {
    for x in flags {
        match x {
            MsFlag::Base64Key => w.extend(b" b"),
            MsFlag::ReturnCas => w.extend(b" c"),
            MsFlag::CompareCas(token) => {
                w.extend(b" C");
                push_int(w, *token);
            }
            MsFlag::NewCas(token) => {
                w.extend(b" E");
                push_int(w, *token);
            }
            MsFlag::SetFlags(token) => {
                w.extend(b" F");
                push_int(w, *token);
            }
            MsFlag::Invalidate => w.extend(b" I"),
            MsFlag::ReturnKey => w.extend(b" k"),
            MsFlag::Opaque(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" O");
                w.extend(token.as_bytes());
            }
            MsFlag::ReturnSize => w.extend(b" s"),
            MsFlag::Ttl(token) => {
                w.extend(b" T");
                push_int(w, *token);
            }
            MsFlag::Mode(token) => match token {
                MsMode::Add => w.extend(b" ME"),
                MsMode::Append => w.extend(b" MA"),
                MsMode::Prepend => w.extend(b" MP"),
                MsMode::Replace => w.extend(b" MR"),
                MsMode::Set => w.extend(b" MS"),
            },
            MsFlag::Autovivify(token) => {
                w.extend(b" N");
                push_int(w, *token);
            }
            MsFlag::ProxyHint(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" P");
                w.extend(token.as_bytes());
            }
            MsFlag::LocationHint(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" L");
                w.extend(token.as_bytes());
            }
        }
    }
    Ok(())
}

fn build_ms_flags(flags: &[MsFlag]) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_ms_flags_into(&mut w, flags)?;
    Ok(w)
}

fn build_mg_flags_into(w: &mut Vec<u8>, flags: &[MgFlag]) -> Result<()> {
    for x in flags {
        match x {
            MgFlag::Base64Key => w.extend(b" b"),
            MgFlag::ReturnCas => w.extend(b" c"),
            MgFlag::CheckCas(token) => {
                w.extend(b" C");
                push_int(w, *token);
            }
            MgFlag::ReturnFlags => w.extend(b" f"),
            MgFlag::ReturnHit => w.extend(b" h"),
            MgFlag::ReturnKey => w.extend(b" k"),
            MgFlag::ReturnLastAccess => w.extend(b" l"),
            MgFlag::Opaque(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" O");
                w.extend(token.as_bytes());
            }
            MgFlag::ReturnSize => w.extend(b" s"),
            MgFlag::ReturnTtl => w.extend(b" t"),
            MgFlag::UnBump => w.extend(b" u"),
            MgFlag::ReturnValue => w.extend(b" v"),
            MgFlag::NewCas(token) => {
                w.extend(b" E");
                push_int(w, *token);
            }
            MgFlag::Autovivify(token) => {
                w.extend(b" N");
                push_int(w, *token);
            }
            MgFlag::RecacheTtl(token) => {
                w.extend(b" R");
                push_int(w, *token);
            }
            MgFlag::UpdateTtl(token) => {
                w.extend(b" T");
                push_int(w, *token);
            }
            MgFlag::ProxyHint(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" P");
                w.extend(token.as_bytes());
            }
            MgFlag::LocationHint(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" L");
                w.extend(token.as_bytes());
            }
        }
    }
    Ok(())
}

fn build_mg_flags(flags: &[MgFlag]) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_mg_flags_into(&mut w, flags)?;
    Ok(w)
}

fn build_md_flags_into(w: &mut Vec<u8>, flags: &[MdFlag]) -> Result<()> {
    for x in flags {
        match x {
            MdFlag::Base64Key => w.extend(b" b"),
            MdFlag::CompareCas(token) => {
                w.extend(b" C");
                push_int(w, *token);
            }
            MdFlag::NewCas(token) => {
                w.extend(b" E");
                push_int(w, *token);
            }
            MdFlag::Invalidate => w.extend(b" I"),
            MdFlag::ReturnKey => w.extend(b" k"),
            MdFlag::Opaque(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" O");
                w.extend(token.as_bytes());
            }
            MdFlag::UpdateTtl(token) => {
                w.extend(b" T");
                push_int(w, *token);
            }
            MdFlag::LeaveKey => w.extend(b" x"),
            MdFlag::ProxyHint(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" P");
                w.extend(token.as_bytes());
            }
            MdFlag::LocationHint(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" L");
                w.extend(token.as_bytes());
            }
        }
    }
    Ok(())
}

fn build_md_flags(flags: &[MdFlag]) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_md_flags_into(&mut w, flags)?;
    Ok(w)
}

fn build_ma_flags_into(w: &mut Vec<u8>, flags: &[MaFlag]) -> Result<()> {
    for x in flags {
        match x {
            MaFlag::Base64Key => w.extend(b" b"),
            MaFlag::CompareCas(token) => {
                w.extend(b" C");
                push_int(w, *token);
            }
            MaFlag::NewCas(token) => {
                w.extend(b" E");
                push_int(w, *token);
            }
            MaFlag::AutoCreate(token) => {
                w.extend(b" N");
                push_int(w, *token);
            }
            MaFlag::InitValue(token) => {
                w.extend(b" J");
                push_int(w, *token);
            }
            MaFlag::DeltaApply(token) => {
                w.extend(b" D");
                push_int(w, *token);
            }
            MaFlag::UpdateTtl(token) => {
                w.extend(b" T");
                push_int(w, *token);
            }
            MaFlag::Mode(token) => match token {
                MaMode::Incr => w.extend(b" M+"),
                MaMode::Decr => w.extend(b" M-"),
            },
            MaFlag::Opaque(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" O");
                w.extend(token.as_bytes());
            }
            MaFlag::ReturnTtl => w.extend(b" t"),
            MaFlag::ReturnCas => w.extend(b" c"),
            MaFlag::ReturnValue => w.extend(b" v"),
            MaFlag::ReturnKey => w.extend(b" k"),
            MaFlag::ProxyHint(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" P");
                w.extend(token.as_bytes());
            }
            MaFlag::LocationHint(token) => {
                validate_flag(token.as_bytes())?;
                w.extend(b" L");
                w.extend(token.as_bytes());
            }
        }
    }
    Ok(())
}

fn build_ma_flags(flags: &[MaFlag]) -> Result<Vec<u8>> {
    let mut w = Vec::new();
    build_ma_flags_into(&mut w, flags)?;
    Ok(w)
}

fn build_lru_cmd_into(w: &mut Vec<u8>, arg: LruArg) {
    match arg {
        LruArg::Tune {
            percent_hot,
            percent_warm,
            max_hot_factor,
            max_warm_factor,
        } => {
            w.extend(b"lru tune ");
            push_int(w, percent_hot);
            w.push(b' ');
            push_int(w, percent_warm);
            write!(w, " {max_hot_factor} {max_warm_factor}\r\n").unwrap();
        }
        LruArg::Mode(mode) => match mode {
            LruMode::Flat => w.extend(b"lru mode flat\r\n"),
            LruMode::Segmented => w.extend(b"lru mode segmented\r\n"),
        },
        LruArg::TempTtl(ttl) => {
            w.extend(b"lru temp_ttl ");
            push_int(w, ttl);
            w.extend(b"\r\n");
        }
    }
}

fn build_lru_cmd(arg: LruArg) -> Vec<u8> {
    let mut w = Vec::new();
    build_lru_cmd_into(&mut w, arg);
    w
}

fn build_verbosity_cmd_into(w: &mut Vec<u8>, arg: VerbosityArg, noreply: bool) {
    let a = match arg {
        VerbosityArg::Off => 0,
        VerbosityArg::Error => 1,
        VerbosityArg::Info => 2,
        VerbosityArg::Debug => 3,
    };
    w.extend_from_slice(b"verbosity ");
    push_int(w, a);
    if noreply {
        w.extend(b" noreply");
    }
    w.extend(b"\r\n");
}

fn build_verbosity_cmd(arg: VerbosityArg, noreply: bool) -> Vec<u8> {
    let mut w = Vec::new();
    build_verbosity_cmd_into(&mut w, arg, noreply);
    w
}

fn build_refresh_certs_cmd() -> &'static [u8] {
    b"refresh_certs\r\n"
}

/// The default time a response may take before the request is cancelled.
///
/// Memcached UDP never retransmits, so a lost datagram would otherwise hang the
/// call forever. A stream response that never arrives desynchronizes the
/// protocol, so the actor stops instead of keeping the request in the pending
/// queue. The value can be changed with [`ConnectionConfig`].
///
/// Timing out only stops the client from waiting; it cannot undo a command that
/// the server already received. A call that fails with an I/O timeout may
/// therefore still have been applied, so non-idempotent commands
/// (`incr`, `decr`, `append`, `prepend`, `cas`) are not safe to retry blindly.
/// Retry only after checking the value or with an application-level guard.
const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// The default time a transport connect or TLS handshake may take.
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The default time a socket write or flush may block before the connection is
/// closed.
///
/// A write that times out may have put only part of a command on the wire, so
/// the stream cannot be reused. UDP is datagram based: a timed out send only
/// fails that round trip.
const WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The default number of UDP round trips that may be in flight on one socket.
///
/// The sender waits for a free slot, so a burst of callers neither grows the
/// in-flight table without limit nor fails with an error. The bound is also the
/// client-side flow control: a UDP socket has a single receive queue, Linux
/// charges every queued datagram roughly a kilobyte of overhead against the
/// default 208 KiB receive buffer, and Memcached UDP never retransmits. A much
/// larger limit therefore turns a scheduling hiccup into dropped replies and
/// one second timeouts; 128 keeps enough pipelining for small requests while
/// leaving the receive queue room to absorb a burst.
///
/// This is backpressure, not a delivery guarantee: a request beyond the limit
/// waits for a slot as part of the send side bounded by `write_timeout`, and
/// UDP stays lossy. Large or multi-datagram replies can still overflow the
/// socket buffer, and datagrams lost by the network or the server are not
/// retransmitted.
const UDP_MAX_IN_FLIGHT: usize = 128;

/// Request ids are 16-bit, so a socket cannot have more round trips in flight.
const UDP_MAX_REQUESTS: usize = u16::MAX as usize + 1;

/// The header of a UDP request: the request id, the sequence number, the
/// datagram count and two reserved bytes.
const UDP_HEADER_LEN: usize = 8;

/// Requests that have been sent and are waiting for their replies.
type UdpWaiters = HashMap<u16, UdpWaiter>;

struct UdpWaiter {
    reply: futures_channel::oneshot::Sender<Result<Vec<u8>>>,
    /// One entry per datagram of the response, in datagram order.
    chunks: Vec<Option<Vec<u8>>>,
    received: usize,
}

fn udp_stopped() -> MemcachedError {
    MemcachedError::Unexpected("UDP connection reader stopped".to_owned())
}

/// A sent UDP request. Dropping it without reading the reply (a `noreply`
/// command, or a timeout) releases its in-flight slot and forgets the request.
struct UdpReply {
    receiver: futures_channel::oneshot::Receiver<Result<Vec<u8>>>,
    read_timeout: std::time::Duration,
    _slot: UdpSlot,
}

/// Returns the in-flight token when it is dropped, even if the send side is
/// cancelled by a timeout.
struct UdpToken {
    slots: channel::Sender<()>,
}

impl Drop for UdpToken {
    fn drop(&mut self) {
        let _ = self.slots.try_send(());
    }
}

/// The resources reserved by one UDP round trip.
struct UdpSlot {
    request_id: u16,
    waiters: Arc<std::sync::Mutex<UdpWaiters>>,
    _token: UdpToken,
}

impl Drop for UdpSlot {
    fn drop(&mut self) {
        let mut waiters = self
            .waiters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        waiters.remove(&self.request_id);
    }
}

/// Fills the UDP request header for a single-datagram request.
///
/// `buf` must be at least [`UDP_HEADER_LEN`] bytes long; the command, if any,
/// is already stored after it.
fn encode_udp_request(buf: &mut [u8], request_id: u16) {
    buf[0..2].copy_from_slice(&request_id.to_be_bytes());
    // Datagram `0` of `1`: the whole request travels in a single datagram.
    buf[2..6].copy_from_slice(&[0, 0, 0, 1]);
    buf[6..8].copy_from_slice(&[0, 0]);
}

/// Sends one UDP request built into a pooled buffer.
///
/// `build` appends the command after the reserved [`UDP_HEADER_LEN`] bytes.
async fn udp_call(s: &UdpConn, build: impl FnOnce(&mut Vec<u8>) -> Result<()>) -> Result<UdpReply> {
    // The whole send side shares one `write_timeout` budget: waiting for an
    // in-flight slot, building the command and handing the datagram to the
    // socket. This is backpressure, not a lossless send: a slot held when this
    // future is cancelled is returned when `UdpToken` is dropped, and a lost
    // reply keeps its slot until `read_timeout` expires.
    let sent = rt::timeout(s.write_timeout, async {
        s.slots.recv().await.map_err(|_| udp_stopped())?;
        let token = UdpToken {
            slots: s.slot_back.clone(),
        };

        let (reply, receiver) = futures_channel::oneshot::channel();
        let request_id = s.register(reply)?;
        let slot = UdpSlot {
            request_id,
            waiters: Arc::clone(&s.waiters),
            _token: token,
        };

        let mut buf = s.pool.take();
        buf.clear();
        buf.resize(UDP_HEADER_LEN, 0);
        if let Err(error) = build(&mut buf) {
            s.pool.put(buf);
            return Err(error);
        }
        encode_udp_request(&mut buf[..UDP_HEADER_LEN], request_id);
        let result = s.socket.send(&buf).await;
        // A datagram is handed to the kernel as a whole, so the buffer can be
        // reused before the reply arrives.
        s.pool.put(buf);
        result?;
        Ok((receiver, slot))
    })
    .await;

    match sent {
        Some(Ok((receiver, slot))) => Ok(UdpReply {
            receiver,
            read_timeout: s.read_timeout,
            _slot: slot,
        }),
        Some(Err(error)) => Err(error),
        None => Err(timed_out("write").into()),
    }
}

async fn udp_recv_rp(reply: UdpReply) -> Result<Vec<u8>> {
    let UdpReply {
        receiver,
        read_timeout,
        _slot,
    } = reply;
    match rt::timeout(read_timeout, receiver).await {
        Some(Ok(result)) => result,
        Some(Err(_)) => Err(udp_stopped()),
        None => Err(timed_out("UDP request").into()),
    }
}

/// Routes one response datagram to the request that waits for it.
fn udp_dispatch(waiters: &std::sync::Mutex<UdpWaiters>, data: &[u8]) {
    // A datagram without a complete header cannot be attributed to a request.
    if data.len() < UDP_HEADER_LEN {
        return;
    }
    let request_id = u16::from_be_bytes([data[0], data[1]]);
    let sequence = u16::from_be_bytes([data[2], data[3]]) as usize;
    let total = u16::from_be_bytes([data[4], data[5]]) as usize;

    let mut waiters = waiters
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(waiter) = waiters.get(&request_id) else {
        // A late, duplicate or stray datagram; its request is already gone.
        return;
    };
    let invalid = total == 0 || total > 1024 || sequence >= total;
    let inconsistent = !waiter.chunks.is_empty() && waiter.chunks.len() != total;
    if invalid || inconsistent {
        let message = if invalid {
            "Invalid UDP datagram sequence"
        } else {
            "Inconsistent UDP datagram count"
        };
        let waiter = waiters
            .remove(&request_id)
            .expect("the waiter was just looked up");
        let _ = waiter
            .reply
            .send(Err(MemcachedError::Unexpected(message.to_owned())));
        return;
    }
    // Almost every reply fits in one datagram. Hand its payload over directly
    // instead of staging it in the chunk table and copying it a second time.
    if total == 1 {
        let waiter = waiters
            .remove(&request_id)
            .expect("the waiter was just looked up");
        let _ = waiter.reply.send(Ok(data[UDP_HEADER_LEN..].to_vec()));
        return;
    }
    let Some(waiter) = waiters.get_mut(&request_id) else {
        return;
    };
    if waiter.chunks.is_empty() {
        waiter.chunks.resize(total, None);
    }
    if waiter.chunks[sequence].is_none() {
        waiter.chunks[sequence] = Some(data[UDP_HEADER_LEN..].to_vec());
        waiter.received += 1;
    }
    if waiter.received != total {
        return;
    }
    let waiter = waiters
        .remove(&request_id)
        .expect("the waiter was just looked up");
    let payload_len: usize = waiter.chunks.iter().flatten().map(Vec::len).sum();
    let mut payload = Vec::with_capacity(payload_len);
    for chunk in waiter.chunks.iter().flatten() {
        payload.extend_from_slice(chunk);
    }
    let _ = waiter.reply.send(Ok(payload));
}

/// Reads response datagrams for one UDP socket until the connection is gone.
///
/// A connected UDP socket has a single receive queue, so exactly one task may
/// read from it. Replies carry the request id in their header, which lets many
/// round trips share the socket without a lock around send and receive.
fn spawn_udp_reader(
    socket: Arc<UdpSocket>,
    waiters: Arc<std::sync::Mutex<UdpWaiters>>,
    stop: channel::Receiver<()>,
    slot_back: channel::Sender<()>,
    closed: Arc<AtomicBool>,
) {
    rt::spawn(async move {
        let mut buf = vec![0u8; 65536];
        loop {
            let received = (async { socket.recv(&mut buf).await.ok() }, async {
                let _ = stop.recv().await;
                None
            })
                .race()
                .await;
            match received {
                Some(n) => udp_dispatch(&waiters, &buf[..n]),
                None => break,
            }
        }
        closed.store(true, Ordering::Release);
        let mut waiters = waiters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (_, waiter) in waiters.drain() {
            let _ = waiter.reply.send(Err(udp_stopped()));
        }
        drop(waiters);
        // Closes the slot channel, so later sends fail fast instead of waiting.
        slot_back.close();
    });
}

async fn version_cmd_udp(s: &UdpConn) -> Result<String> {
    let r = udp_call(s, |w| {
        w.extend_from_slice(build_version_cmd());
        Ok(())
    })
    .await?;
    parse_version_rp(&mut Cursor::new(udp_recv_rp(r).await?)).await
}

pub async fn version_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(s: &mut S) -> Result<String> {
    s.write_all(build_version_cmd()).await?;
    parse_version_rp(s).await
}

async fn quit_cmd_udp(s: &UdpConn) -> Result<()> {
    udp_call(s, |w| {
        w.extend_from_slice(build_quit_cmd());
        Ok(())
    })
    .await
    .map(|_| ())
}

pub async fn quit_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(s: &mut S) -> Result<()> {
    Ok(s.write_all(build_quit_cmd()).await?)
}

async fn shutdown_cmd_udp(s: &UdpConn, graceful: bool) -> Result<()> {
    udp_call(s, |w| {
        w.extend_from_slice(build_shutdown_cmd(graceful));
        Ok(())
    })
    .await
    .map(|_| ())
}

pub async fn shutdown_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    graceful: bool,
) -> Result<()> {
    Ok(s.write_all(build_shutdown_cmd(graceful)).await?)
}

async fn cache_memlimit_cmd_udp(s: &UdpConn, limit: usize, noreply: bool) -> Result<()> {
    let r = udp_call(s, |w| {
        build_cache_memlimit_cmd_into(w, limit, noreply);
        Ok(())
    })
    .await?;
    if noreply {
        Ok(())
    } else {
        parse_ok_rp(&mut Cursor::new(udp_recv_rp(r).await?), noreply).await
    }
}

pub async fn cache_memlimit_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    limit: usize,
    noreply: bool,
) -> Result<()> {
    s.write_all(&build_cache_memlimit_cmd(limit, noreply))
        .await?;
    parse_ok_rp(s, noreply).await
}

async fn flush_all_cmd_udp(s: &UdpConn, exptime: Option<i64>, noreply: bool) -> Result<()> {
    let r = udp_call(s, |w| {
        build_flush_all_cmd_into(w, exptime, noreply);
        Ok(())
    })
    .await?;
    if noreply {
        Ok(())
    } else {
        parse_ok_rp(&mut Cursor::new(udp_recv_rp(r).await?), noreply).await
    }
}

pub async fn flush_all_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    exptime: Option<i64>,
    noreply: bool,
) -> Result<()> {
    s.write_all(&build_flush_all_cmd(exptime, noreply)).await?;
    parse_ok_rp(s, noreply).await
}

async fn storage_cmd_udp(
    s: &UdpConn,
    command_name: &[u8],
    key: &[u8],
    flags: u32,
    exptime: i64,
    cas_unique: Option<u64>,
    noreply: bool,
    data_block: &[u8],
) -> Result<StorageResult> {
    let r = udp_call(s, |w| {
        build_storage_cmd_into(
            w,
            command_name,
            key,
            flags,
            exptime,
            cas_unique,
            noreply,
            data_block,
        )
    })
    .await?;
    if noreply {
        Ok(StorageResult::NoReply)
    } else {
        parse_storage_rp(&mut Cursor::new(udp_recv_rp(r).await?), noreply).await
    }
}

pub async fn storage_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    command_name: &[u8],
    key: &[u8],
    flags: u32,
    exptime: i64,
    cas_unique: Option<u64>,
    noreply: bool,
    data_block: &[u8],
) -> Result<StorageResult> {
    s.write_all(&build_storage_cmd(
        command_name,
        key,
        flags,
        exptime,
        cas_unique,
        noreply,
        data_block,
    )?)
    .await?;
    parse_storage_rp(s, noreply).await
}

async fn delete_cmd_udp(s: &UdpConn, key: &[u8], noreply: bool) -> Result<DeleteResult> {
    let r = udp_call(s, |w| build_delete_cmd_into(w, key, noreply)).await?;
    if noreply {
        Ok(DeleteResult::NoReply)
    } else {
        parse_delete_rp(&mut Cursor::new(udp_recv_rp(r).await?), noreply).await
    }
}

pub async fn delete_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    key: &[u8],
    noreply: bool,
) -> Result<DeleteResult> {
    s.write_all(&build_delete_cmd(key, noreply)?).await?;
    parse_delete_rp(s, noreply).await
}

pub async fn auth_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    username: &[u8],
    password: &[u8],
) -> Result<()> {
    s.write_all(&build_auth_cmd(username, password)?).await?;
    parse_auth_rp(s).await
}

async fn incr_decr_cmd_udp(
    s: &UdpConn,
    command_name: &[u8],
    key: &[u8],
    value: u64,
    noreply: bool,
) -> Result<IncrDecrResult> {
    let r = udp_call(s, |w| {
        build_incr_decr_cmd_into(w, command_name, key, value, noreply)
    })
    .await?;
    if noreply {
        Ok(IncrDecrResult::NoReply)
    } else {
        parse_incr_decr_rp(&mut Cursor::new(udp_recv_rp(r).await?), noreply).await
    }
}

pub async fn incr_decr_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    command_name: &[u8],
    key: &[u8],
    value: u64,
    noreply: bool,
) -> Result<IncrDecrResult> {
    s.write_all(&build_incr_decr_cmd(command_name, key, value, noreply)?)
        .await?;
    parse_incr_decr_rp(s, noreply).await
}

async fn touch_cmd_udp(
    s: &UdpConn,
    key: &[u8],
    exptime: i64,
    noreply: bool,
) -> Result<TouchResult> {
    let r = udp_call(s, |w| build_touch_cmd_into(w, key, exptime, noreply)).await?;
    if noreply {
        Ok(TouchResult::NoReply)
    } else {
        parse_touch_rp(&mut Cursor::new(udp_recv_rp(r).await?), noreply).await
    }
}

pub async fn touch_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    key: &[u8],
    exptime: i64,
    noreply: bool,
) -> Result<TouchResult> {
    s.write_all(&build_touch_cmd(key, exptime, noreply)?)
        .await?;
    parse_touch_rp(s, noreply).await
}

async fn retrieval_one_cmd_udp(
    s: &UdpConn,
    command_name: &[u8],
    exptime: Option<i64>,
    key: &[u8],
) -> Result<Option<Item>> {
    let r = udp_call(s, |w| {
        build_retrieval_cmd_into(w, command_name, exptime, &[key])
    })
    .await?;
    parse_retrieval_one_rp_with(&mut Cursor::new(udp_recv_rp(r).await?), &mut Vec::new()).await
}

pub async fn retrieval_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    command_name: &[u8],
    exptime: Option<i64>,
    keys: &[&[u8]],
) -> Result<Vec<Item>> {
    s.write_all(&build_retrieval_cmd(command_name, exptime, keys)?)
        .await?;
    parse_retrieval_rp(s).await
}

async fn stats_cmd_udp(s: &UdpConn, arg: Option<StatsArg>) -> Result<HashMap<String, String>> {
    let r = udp_call(s, |w| {
        w.extend_from_slice(build_stats_cmd(arg));
        Ok(())
    })
    .await?;
    parse_stats_rp(&mut Cursor::new(udp_recv_rp(r).await?)).await
}

pub async fn stats_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    arg: Option<StatsArg>,
) -> Result<HashMap<String, String>> {
    s.write_all(build_stats_cmd(arg)).await?;
    parse_stats_rp(s).await
}

async fn slabs_automove_cmd_udp(s: &UdpConn, arg: SlabsAutomoveArg) -> Result<()> {
    let r = udp_call(s, |w| {
        w.extend_from_slice(build_slabs_automove_cmd(arg));
        Ok(())
    })
    .await?;
    parse_ok_rp(&mut Cursor::new(udp_recv_rp(r).await?), false).await
}

pub async fn slabs_automove_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    arg: SlabsAutomoveArg,
) -> Result<()> {
    s.write_all(build_slabs_automove_cmd(arg)).await?;
    parse_ok_rp(s, false).await
}

async fn lru_crawler_cmd_udp(s: &UdpConn, arg: LruCrawlerArg) -> Result<()> {
    let r = udp_call(s, |w| {
        w.extend_from_slice(build_lru_crawler_cmd(arg));
        Ok(())
    })
    .await?;
    parse_ok_rp(&mut Cursor::new(udp_recv_rp(r).await?), false).await
}

pub async fn lru_crawler_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    arg: LruCrawlerArg,
) -> Result<()> {
    s.write_all(build_lru_crawler_cmd(arg)).await?;
    parse_ok_rp(s, false).await
}

async fn lru_crawler_sleep_cmd_udp(s: &UdpConn, microseconds: usize) -> Result<()> {
    let r = udp_call(s, |w| {
        build_lru_crawler_sleep_cmd_into(w, microseconds);
        Ok(())
    })
    .await?;
    parse_ok_rp(&mut Cursor::new(udp_recv_rp(r).await?), false).await
}

pub async fn lru_crawler_sleep_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    microseconds: usize,
) -> Result<()> {
    s.write_all(&build_lru_crawler_sleep_cmd(microseconds))
        .await?;
    parse_ok_rp(s, false).await
}

async fn lru_crawler_tocrawl_cmd_udp(s: &UdpConn, arg: u32) -> Result<()> {
    let r = udp_call(s, |w| {
        build_lru_crawler_tocrawl_cmd_into(w, arg);
        Ok(())
    })
    .await?;
    parse_ok_rp(&mut Cursor::new(udp_recv_rp(r).await?), false).await
}

pub async fn lru_crawler_tocrawl_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    arg: u32,
) -> Result<()> {
    s.write_all(&build_lru_crawler_tocrawl_cmd(arg)).await?;
    parse_ok_rp(s, false).await
}

async fn lru_crawler_crawl_cmd_udp(
    s: &UdpConn,
    arg: LruCrawlerCrawlArg<'_>,
) -> Result<LruCrawlerResult> {
    let r = udp_call(s, |w| {
        build_lru_crawler_crawl_cmd_into(w, arg);
        Ok(())
    })
    .await?;
    parse_lru_crawler_rp(&mut Cursor::new(udp_recv_rp(r).await?)).await
}

pub async fn lru_crawler_crawl_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    arg: LruCrawlerCrawlArg<'_>,
) -> Result<LruCrawlerResult> {
    s.write_all(&build_lru_crawler_crawl_cmd(arg)).await?;
    parse_lru_crawler_rp(s).await
}

async fn slabs_reassign_cmd_udp(
    s: &UdpConn,
    source_class: isize,
    dest_class: isize,
) -> Result<SlabsReassignResult> {
    let r = udp_call(s, |w| {
        build_slabs_reassign_cmd_into(w, source_class, dest_class);
        Ok(())
    })
    .await?;
    parse_slabs_reassign_rp(&mut Cursor::new(udp_recv_rp(r).await?)).await
}

pub async fn slabs_reassign_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    source_class: isize,
    dest_class: isize,
) -> Result<SlabsReassignResult> {
    s.write_all(&build_slabs_reassign_cmd(source_class, dest_class))
        .await?;
    parse_slabs_reassign_rp(s).await
}

pub async fn lru_crawler_metadump_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    arg: LruCrawlerMetadumpArg<'_>,
) -> Result<LruCrawlerDumpResult> {
    s.write_all(&build_lru_crawler_metadump_cmd(arg)).await?;
    parse_lru_crawler_metadump_rp(s).await
}

pub async fn lru_crawler_mgdump_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    arg: LruCrawlerMgdumpArg<'_>,
) -> Result<LruCrawlerDumpResult> {
    s.write_all(&build_lru_crawler_mgdump_cmd(arg)).await?;
    parse_lru_crawler_mgdump_rp(s).await
}

async fn mn_cmd_udp(s: &UdpConn) -> Result<()> {
    let r = udp_call(s, |w| {
        w.extend_from_slice(build_mn_cmd());
        Ok(())
    })
    .await?;
    parse_mn_rp(&mut Cursor::new(udp_recv_rp(r).await?)).await
}

pub async fn mn_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(s: &mut S) -> Result<()> {
    s.write_all(build_mn_cmd()).await?;
    parse_mn_rp(s).await
}

async fn me_cmd_udp(s: &UdpConn, key: &[u8]) -> Result<Option<String>> {
    let r = udp_call(s, |w| build_me_cmd_into(w, key)).await?;
    parse_me_rp(&mut Cursor::new(udp_recv_rp(r).await?)).await
}

pub async fn me_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    key: &[u8],
) -> Result<Option<String>> {
    s.write_all(&build_me_cmd(key)?).await?;
    parse_me_rp(s).await
}

/// Reads one pipeline response with the parser that matches `expect`.
///
/// Shared by [`execute_cmd`] and the connection actor so both interpret the
/// response stream the same way.
async fn parse_pipeline_response<S: AsyncBufRead + Unpin>(
    s: &mut S,
    expect: PipelineExpect,
    line: &mut Vec<u8>,
) -> Result<PipelineResponse> {
    line.clear();
    match expect {
        PipelineExpect::RetrievalOne => parse_retrieval_one_rp_with(s, line)
            .await
            .map(PipelineResponse::OptionItem),
        PipelineExpect::RetrievalMulti => parse_retrieval_rp_with(s, line)
            .await
            .map(PipelineResponse::VecItem),
        PipelineExpect::Auth => parse_auth_rp_with(s, line)
            .await
            .map(PipelineResponse::Unit),
        PipelineExpect::Storage { noreply } => parse_storage_rp_with(s, noreply, line)
            .await
            .map(PipelineResponse::StorageResult),
        PipelineExpect::Version => parse_version_rp_with(s, line)
            .await
            .map(PipelineResponse::String),
        PipelineExpect::Delete { noreply } => parse_delete_rp_with(s, noreply, line)
            .await
            .map(PipelineResponse::DeleteResult),
        PipelineExpect::IncrDecr { noreply } => parse_incr_decr_rp_with(s, noreply, line)
            .await
            .map(PipelineResponse::IncrDecrResult),
        PipelineExpect::Touch { noreply } => parse_touch_rp_with(s, noreply, line)
            .await
            .map(PipelineResponse::TouchResult),
        PipelineExpect::Ok { noreply } => parse_ok_rp_with(s, noreply, line)
            .await
            .map(PipelineResponse::Unit),
        PipelineExpect::LruCrawler => parse_lru_crawler_rp_with(s, line)
            .await
            .map(PipelineResponse::LruCrawlerResult),
        PipelineExpect::SlabsReassign => parse_slabs_reassign_rp_with(s, line)
            .await
            .map(PipelineResponse::SlabsReassignResult),
        PipelineExpect::Mn => parse_mn_rp_with(s, line).await.map(PipelineResponse::Unit),
        PipelineExpect::Stats => parse_stats_rp_with(s, line)
            .await
            .map(PipelineResponse::HashMap),
        PipelineExpect::LruCrawlerMetaDump => parse_lru_crawler_metadump_rp_with(s, line)
            .await
            .map(PipelineResponse::LruCrawlerDumpResult),
        PipelineExpect::LruCrawlerMgDump => parse_lru_crawler_mgdump_rp_with(s, line)
            .await
            .map(PipelineResponse::LruCrawlerDumpResult),
        PipelineExpect::MetaGet => parse_mg_rp_with(s, line)
            .await
            .map(PipelineResponse::MetaGet),
        PipelineExpect::MetaSet => parse_ms_rp_with(s, line)
            .await
            .map(PipelineResponse::MetaSet),
        PipelineExpect::MetaDelete => parse_md_rp_with(s, line)
            .await
            .map(PipelineResponse::MetaDelete),
        PipelineExpect::MetaArithmetic => parse_ma_rp_with(s, line)
            .await
            .map(PipelineResponse::MetaArithmetic),
        PipelineExpect::Me => parse_me_rp_with(s, line)
            .await
            .map(PipelineResponse::OptionString),
    }
}

pub async fn execute_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    cmds: &[(Vec<u8>, PipelineExpect)],
) -> Result<Vec<Result<PipelineResponse>>> {
    let capacity = cmds.iter().map(|x| x.0.len()).sum();
    let mut buf = Vec::with_capacity(capacity);
    cmds.iter().for_each(|x| buf.extend(&x.0));
    s.write_all(&buf).await?;
    let mut result = Vec::with_capacity(cmds.len());
    let mut line = Vec::with_capacity(256);
    for x in cmds {
        let response = parse_pipeline_response(s, x.1, &mut line).await;
        match response {
            Ok(response) => result.push(Ok(response)),
            // A protocol response (`ERROR`, `CLIENT_ERROR`, ...) is complete and
            // the stream is still in sync; a fatal error means the response
            // stream is unusable, so the remaining commands cannot be parsed.
            Err(error) if is_reader_fatal(&error) => return Err(error),
            Err(error) => result.push(Err(error)),
        }
    }
    Ok(result)
}

#[cfg(test)]
async fn watch_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    arg: &[WatchArg],
) -> Result<()> {
    s.write_all(&build_watch_cmd(arg)).await?;
    parse_ok_rp(s, false).await
}

async fn ms_cmd_udp(
    s: &UdpConn,
    key: &[u8],
    flags: &[MsFlag],
    data_block: &[u8],
) -> Result<MsItem> {
    let r = udp_call(s, |w| {
        build_mc_cmd_into(
            w,
            b"ms",
            key,
            |w| build_ms_flags_into(w, flags),
            Some(data_block),
        )
    })
    .await?;
    parse_ms_rp(&mut Cursor::new(udp_recv_rp(r).await?)).await
}

pub async fn ms_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    key: &[u8],
    flags: &[MsFlag],
    data_block: &[u8],
) -> Result<MsItem> {
    s.write_all(&build_mc_cmd(
        b"ms",
        key,
        &build_ms_flags(flags)?,
        Some(data_block),
    )?)
    .await?;
    parse_ms_rp(s).await
}

async fn mg_cmd_udp(s: &UdpConn, key: &[u8], flags: &[MgFlag]) -> Result<MgItem> {
    let r = udp_call(s, |w| {
        build_mc_cmd_into(w, b"mg", key, |w| build_mg_flags_into(w, flags), None)
    })
    .await?;
    parse_mg_rp(&mut Cursor::new(udp_recv_rp(r).await?)).await
}

pub async fn mg_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    key: &[u8],
    flags: &[MgFlag],
) -> Result<MgItem> {
    s.write_all(&build_mc_cmd(b"mg", key, &build_mg_flags(flags)?, None)?)
        .await?;
    parse_mg_rp(s).await
}

async fn md_cmd_udp(s: &UdpConn, key: &[u8], flags: &[MdFlag]) -> Result<MdItem> {
    let r = udp_call(s, |w| {
        build_mc_cmd_into(w, b"md", key, |w| build_md_flags_into(w, flags), None)
    })
    .await?;
    parse_md_rp(&mut Cursor::new(udp_recv_rp(r).await?)).await
}

pub async fn md_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    key: &[u8],
    flags: &[MdFlag],
) -> Result<MdItem> {
    s.write_all(&build_mc_cmd(b"md", key, &build_md_flags(flags)?, None)?)
        .await?;
    parse_md_rp(s).await
}

async fn ma_cmd_udp(s: &UdpConn, key: &[u8], flags: &[MaFlag]) -> Result<MaItem> {
    let r = udp_call(s, |w| {
        build_mc_cmd_into(w, b"ma", key, |w| build_ma_flags_into(w, flags), None)
    })
    .await?;
    parse_ma_rp(&mut Cursor::new(udp_recv_rp(r).await?)).await
}

pub async fn ma_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    key: &[u8],
    flags: &[MaFlag],
) -> Result<MaItem> {
    s.write_all(&build_mc_cmd(b"ma", key, &build_ma_flags(flags)?, None)?)
        .await?;
    parse_ma_rp(s).await
}

async fn lru_cmd_udp(s: &UdpConn, arg: LruArg) -> Result<()> {
    let r = udp_call(s, |w| {
        build_lru_cmd_into(w, arg);
        Ok(())
    })
    .await?;
    parse_ok_rp(&mut Cursor::new(udp_recv_rp(r).await?), false).await
}

pub async fn lru_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(s: &mut S, arg: LruArg) -> Result<()> {
    s.write_all(&build_lru_cmd(arg)).await?;
    parse_ok_rp(s, false).await
}

async fn verbosity_cmd_udp(s: &UdpConn, arg: VerbosityArg, noreply: bool) -> Result<()> {
    let r = udp_call(s, |w| {
        build_verbosity_cmd_into(w, arg, noreply);
        Ok(())
    })
    .await?;
    if noreply {
        return Ok(());
    }
    parse_ok_rp(&mut Cursor::new(udp_recv_rp(r).await?), noreply).await
}

pub async fn verbosity_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(
    s: &mut S,
    arg: VerbosityArg,
    noreply: bool,
) -> Result<()> {
    s.write_all(&build_verbosity_cmd(arg, noreply)).await?;
    parse_ok_rp(s, noreply).await
}

async fn refresh_certs_cmd_udp(s: &UdpConn) -> Result<()> {
    let r = udp_call(s, |w| {
        w.extend_from_slice(build_refresh_certs_cmd());
        Ok(())
    })
    .await?;
    parse_ok_rp(&mut Cursor::new(udp_recv_rp(r).await?), false).await
}

pub async fn refresh_certs_cmd<S: AsyncBufRead + AsyncWrite + Unpin>(s: &mut S) -> Result<()> {
    s.write_all(build_refresh_certs_cmd()).await?;
    parse_ok_rp(s, false).await
}

#[cfg(any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"))]
async fn get_tls_stream_from_rustls(
    hostname: &str,
    port: u16,
    tls_config: TlsConfig<'_>,
) -> Result<TlsStream<TcpStream>> {
    let builder = rustls::ClientConfig::builder();
    let builder = match tls_config.verification {
        ServerVerification::Verify(store) => {
            let mut root_store = rustls::RootCertStore::empty();
            if matches!(
                store,
                TrustStore::SystemOnly | TrustStore::SystemAndCustom(_)
            ) {
                #[cfg(feature = "webpki-roots-tls")]
                root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
                #[cfg(feature = "rustls-native-certs-tls")]
                {
                    let result = rustls_native_certs::load_native_certs();
                    if result.certs.is_empty()
                        && let Some(err) = result.errors.into_iter().next()
                    {
                        return Err(RustlsTlsError::from(err).into());
                    }
                    for cert in result.certs {
                        root_store.add(cert).map_err(RustlsTlsError::from)?;
                    }
                }
            }
            if let TrustStore::CustomOnly(path) | TrustStore::SystemAndCustom(path) = store {
                for cert_der in rustls::pki_types::CertificateDer::pem_file_iter(path)
                    .map_err(RustlsTlsError::from)?
                {
                    root_store
                        .add(cert_der.map_err(RustlsTlsError::from)?)
                        .map_err(RustlsTlsError::from)?;
                }
            }
            builder.with_root_certificates(root_store)
        }
        #[cfg(feature = "insecure-tls")]
        ServerVerification::DangerAcceptAll => {
            let provider = rustls::crypto::CryptoProvider::get_default().ok_or(
                MemcachedError::ClientConfig("CryptoProvider not found".to_owned()),
            )?;
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(danger::NoCertificateVerification::new(
                    (**provider).clone(),
                )))
        }
    };
    let config = if let Some(c) = tls_config.identity {
        let mut cert_chain = Vec::new();
        for c in rustls::pki_types::CertificateDer::pem_file_iter(c.cert_chain_path)
            .map_err(RustlsTlsError::from)?
        {
            cert_chain.push(c.map_err(RustlsTlsError::from)?);
        }
        let key_der = rustls::pki_types::PrivateKeyDer::from_pem_file(c.private_key_path)
            .map_err(RustlsTlsError::from)?;
        builder
            .with_client_auth_cert(cert_chain, key_der)
            .map_err(RustlsTlsError::from)?
    } else {
        builder.with_no_client_auth()
    };
    let domain = hostname
        .to_owned()
        .try_into()
        .map_err(RustlsTlsError::from)?;
    let connector = TlsConnector::from(Arc::new(config));
    let tcp_stream = TcpStream::connect((hostname, port)).await?;
    tcp_stream.set_nodelay(true)?;
    Ok(connector.connect(domain, tcp_stream).await?)
}

#[cfg(all(
    any(feature = "smol-native-tls-tls", feature = "tokio-native-tls-tls"),
    not(any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"))
))]
async fn get_tls_stream_from_native_tls(
    hostname: &str,
    port: u16,
    tls_config: TlsConfig<'_>,
) -> Result<TlsStream<TcpStream>> {
    use std::fs;
    let use_sni = hostname.parse::<std::net::IpAddr>().is_err();
    let mut builder = native_tls::TlsConnector::builder();
    builder.use_sni(use_sni);
    match tls_config.verification {
        ServerVerification::Verify(s) => {
            if matches!(s, TrustStore::CustomOnly(_)) {
                builder.disable_built_in_roots(true);
            }
            if let TrustStore::CustomOnly(i) | TrustStore::SystemAndCustom(i) = s {
                for cert in native_tls::Certificate::stack_from_pem(&fs::read(i)?)? {
                    builder.add_root_certificate(cert);
                }
            }
        }
        #[cfg(feature = "insecure-tls")]
        ServerVerification::DangerAcceptAll => {
            builder
                .danger_accept_invalid_certs(true)
                .danger_accept_invalid_hostnames(true);
        }
    }
    if let Some(c) = tls_config.identity {
        builder.identity(native_tls::Identity::from_pkcs8(
            &fs::read(c.cert_chain_path)?,
            &fs::read(c.private_key_path)?,
        )?);
    }
    #[cfg(feature = "smol-native-tls-tls")]
    let connector = TlsConnector::from(builder);
    #[cfg(all(feature = "tokio-native-tls-tls", not(feature = "smol-native-tls-tls")))]
    let connector = TlsConnector::from(builder.build()?);
    let tcp_stream = TcpStream::connect((hostname, port)).await?;
    tcp_stream.set_nodelay(true)?;
    Ok(connector.connect(hostname, tcp_stream).await?)
}

fn unexpected_response() -> MemcachedError {
    MemcachedError::Unexpected("unexpected response from connection actor".to_owned())
}

fn actor_stopped() -> MemcachedError {
    MemcachedError::Unexpected("connection actor stopped".to_owned())
}

/// A pool of byte buffers reused by command builders.
///
/// Building a command directly into a pooled buffer removes the allocation
/// that a fresh `Vec` per command would require. The actor returns the buffer
/// after the command has been written.
#[derive(Clone, Default)]
struct BufferPool {
    buffers: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
}

impl BufferPool {
    fn take(&self) -> Vec<u8> {
        match self.buffers.lock() {
            Ok(mut buffers) => buffers.pop().unwrap_or_default(),
            Err(poisoned) => poisoned.into_inner().pop().unwrap_or_default(),
        }
    }

    fn put(&self, mut buffer: Vec<u8>) {
        // Do not keep unusually large buffers alive forever.
        if buffer.capacity() > 64 * 1024 {
            return;
        }
        buffer.clear();
        let mut buffers = match self.buffers.lock() {
            Ok(buffers) => buffers,
            Err(poisoned) => poisoned.into_inner(),
        };
        if buffers.len() < 128 {
            buffers.push(buffer);
        }
    }
}

/// The default number of requests that may wait for the writer before callers
/// are throttled.
///
/// The writer drains this queue immediately, so the limit only matters when
/// commands arrive faster than they can be written to the socket.
const REQUEST_QUEUE: usize = 64;

/// The default number of written commands that may wait for their responses.
///
/// This bounds the number of requests that are on the wire but not yet
/// answered: once it is reached the writer stops taking new work.
const PENDING_QUEUE: usize = 1024;

/// A request sent to the connection actor.
enum Request {
    /// A single text-protocol command.
    Command {
        cmd: Vec<u8>,
        expect: PipelineExpect,
        reply: futures_channel::oneshot::Sender<Result<PipelineResponse>>,
    },
    /// A pipeline: several commands written together, responses in order.
    Batch {
        bytes: Vec<u8>,
        expects: Vec<PipelineExpect>,
        reply: futures_channel::oneshot::Sender<Result<Vec<Result<PipelineResponse>>>>,
    },
    /// Enters watch mode. The actor stops serving normal requests afterwards.
    Watch {
        cmd: Vec<u8>,
        reply: futures_channel::oneshot::Sender<Result<()>>,
        messages: channel::Sender<Option<String>>,
        cancel: channel::Receiver<()>,
    },
    /// Writes a terminal command and stops the actor.
    Quit {
        cmd: Vec<u8>,
        reply: futures_channel::oneshot::Sender<Result<()>>,
    },
}

/// Cloneable handle to a connection actor.
///
/// Cloning a handle is cheap and creates a fresh request context that shares
/// the same socket. Concurrent callers are multiplexed by the actor: a writer
/// task batches pending commands into one write, while an independent reader
/// task dispatches the responses in order. Because reading and writing run in
/// separate tasks, a slow write never holds up responses that are already on
/// the wire.
#[derive(Clone)]
struct Handle {
    tx: channel::Sender<Request>,
    pool: BufferPool,
    read_timeout: std::time::Duration,
    closed: Arc<AtomicBool>,
}

impl Handle {
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

impl Handle {
    fn spawn<S>(stream: S, config: &ConnectionConfig) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (tx, rx) = channel::bounded(config.request_queue.max(1));
        let (pending, pending_rx) = channel::bounded(config.pending_queue.max(1));
        let pool = BufferPool::default();
        let (read, write) = rt::split(stream);
        let closed = Arc::new(AtomicBool::new(false));
        let reader = Reader {
            stream: BufReader::new(read),
            rx: pending_rx,
            read_timeout: config.read_timeout,
            closed: Arc::clone(&closed),
        };
        let writer = Writer {
            stream: write,
            rx,
            pending,
            pool: pool.clone(),
            write_timeout: config.write_timeout,
            closed: Arc::clone(&closed),
        };
        rt::spawn(async move {
            reader.run().await;
        });
        rt::spawn(async move {
            writer.run().await;
        });
        Self {
            tx,
            pool,
            read_timeout: config.read_timeout,
            closed,
        }
    }

    async fn call_with(
        &self,
        expect: PipelineExpect,
        build: impl FnOnce(&mut Vec<u8>) -> Result<()>,
    ) -> Result<PipelineResponse> {
        let mut cmd = self.pool.take();
        if let Err(error) = build(&mut cmd) {
            self.pool.put(cmd);
            return Err(error);
        }
        let (reply, response) = futures_channel::oneshot::channel();
        // A bounded queue makes callers wait instead of growing it without
        // limit; the writer frees capacity as soon as it picks a request up.
        // The timeout covers the wait for a queue slot as well as the response.
        let result = rt::timeout(self.read_timeout, async {
            if let Err(error) = self.tx.send(Request::Command { cmd, expect, reply }).await {
                if let Request::Command { cmd, .. } = error.0 {
                    self.pool.put(cmd);
                }
                return Err(actor_stopped());
            }
            response.await.unwrap_or_else(|_| Err(actor_stopped()))
        })
        .await;
        result.unwrap_or_else(|| Err(timed_out("request").into()))
    }

    async fn call_batch(
        &self,
        bytes: Vec<u8>,
        expects: Vec<PipelineExpect>,
    ) -> Result<Vec<Result<PipelineResponse>>> {
        if expects.is_empty() {
            return Ok(Vec::new());
        }
        let (reply, response) = futures_channel::oneshot::channel();
        let result = rt::timeout(self.read_timeout, async {
            if let Err(error) = self
                .tx
                .send(Request::Batch {
                    bytes,
                    expects,
                    reply,
                })
                .await
            {
                if let Request::Batch { bytes, .. } = error.0 {
                    self.pool.put(bytes);
                }
                return Err(actor_stopped());
            }
            response.await.unwrap_or_else(|_| Err(actor_stopped()))
        })
        .await;
        result.unwrap_or_else(|| Err(timed_out("request").into()))
    }

    async fn quit(&self, cmd: Vec<u8>) -> Result<()> {
        let (reply, response) = futures_channel::oneshot::channel();
        let result = rt::timeout(self.read_timeout, async {
            self.tx
                .send(Request::Quit { cmd, reply })
                .await
                .map_err(|_| actor_stopped())?;
            response.await.unwrap_or_else(|_| Err(actor_stopped()))
        })
        .await;
        // Close the request channel even on timeout so the actor stops instead
        // of waiting for another request.
        self.tx.close();
        result.unwrap_or_else(|| Err(timed_out("request").into()))
    }

    async fn watch(
        &self,
        cmd: Vec<u8>,
    ) -> Result<(channel::Receiver<Option<String>>, channel::Sender<()>)> {
        let (messages, receiver) = channel::unbounded();
        let (cancel, cancelled) = channel::unbounded();
        let (reply, response) = futures_channel::oneshot::channel();
        let result: Option<Result<()>> = rt::timeout(self.read_timeout, async {
            self.tx
                .send(Request::Watch {
                    cmd,
                    reply,
                    messages,
                    cancel: cancelled,
                })
                .await
                .map_err(|_| actor_stopped())?;
            response.await.unwrap_or_else(|_| Err(actor_stopped()))?;
            Ok(())
        })
        .await;
        result.unwrap_or_else(|| Err(timed_out("request").into()))?;
        Ok((receiver, cancel))
    }

    async fn version(&self) -> Result<String> {
        match self
            .call_with(PipelineExpect::Version, |w| {
                w.extend_from_slice(build_version_cmd());
                Ok(())
            })
            .await?
        {
            PipelineResponse::String(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn storage(
        &self,
        command_name: &[u8],
        key: &[u8],
        flags: u32,
        exptime: i64,
        cas_unique: Option<u64>,
        noreply: bool,
        data_block: &[u8],
    ) -> Result<StorageResult> {
        match self
            .call_with(PipelineExpect::Storage { noreply }, |w| {
                build_storage_cmd_into(
                    w,
                    command_name,
                    key,
                    flags,
                    exptime,
                    cas_unique,
                    noreply,
                    data_block,
                )
            })
            .await?
        {
            PipelineResponse::StorageResult(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn auth(&self, username: &[u8], password: &[u8]) -> Result<()> {
        match self
            .call_with(PipelineExpect::Auth, |w| {
                build_auth_cmd_into(w, username, password)
            })
            .await?
        {
            PipelineResponse::Unit(()) => Ok(()),
            _ => Err(unexpected_response()),
        }
    }

    async fn delete(&self, key: &[u8], noreply: bool) -> Result<DeleteResult> {
        match self
            .call_with(PipelineExpect::Delete { noreply }, |w| {
                build_delete_cmd_into(w, key, noreply)
            })
            .await?
        {
            PipelineResponse::DeleteResult(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn incr_decr(
        &self,
        command_name: &[u8],
        key: &[u8],
        value: u64,
        noreply: bool,
    ) -> Result<IncrDecrResult> {
        match self
            .call_with(PipelineExpect::IncrDecr { noreply }, |w| {
                build_incr_decr_cmd_into(w, command_name, key, value, noreply)
            })
            .await?
        {
            PipelineResponse::IncrDecrResult(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn touch(&self, key: &[u8], exptime: i64, noreply: bool) -> Result<TouchResult> {
        match self
            .call_with(PipelineExpect::Touch { noreply }, |w| {
                build_touch_cmd_into(w, key, exptime, noreply)
            })
            .await?
        {
            PipelineResponse::TouchResult(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn retrieval(
        &self,
        command_name: &[u8],
        exptime: Option<i64>,
        keys: &[&[u8]],
    ) -> Result<Vec<Item>> {
        match self
            .call_with(PipelineExpect::RetrievalMulti, |w| {
                build_retrieval_cmd_into(w, command_name, exptime, keys)
            })
            .await?
        {
            PipelineResponse::VecItem(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn retrieval_one(
        &self,
        command_name: &[u8],
        exptime: Option<i64>,
        key: &[u8],
    ) -> Result<Option<Item>> {
        match self
            .call_with(PipelineExpect::RetrievalOne, |w| {
                build_retrieval_cmd_into(w, command_name, exptime, &[key])
            })
            .await?
        {
            PipelineResponse::OptionItem(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn stats(&self, arg: Option<StatsArg>) -> Result<HashMap<String, String>> {
        match self
            .call_with(PipelineExpect::Stats, |w| {
                w.extend_from_slice(build_stats_cmd(arg));
                Ok(())
            })
            .await?
        {
            PipelineResponse::HashMap(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn mn(&self) -> Result<()> {
        match self
            .call_with(PipelineExpect::Mn, |w| {
                w.extend_from_slice(build_mn_cmd());
                Ok(())
            })
            .await?
        {
            PipelineResponse::Unit(()) => Ok(()),
            _ => Err(unexpected_response()),
        }
    }

    async fn ok_with(
        &self,
        noreply: bool,
        build: impl FnOnce(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        match self
            .call_with(PipelineExpect::Ok { noreply }, build)
            .await?
        {
            PipelineResponse::Unit(()) => Ok(()),
            _ => Err(unexpected_response()),
        }
    }

    async fn lru_crawler(&self, arg: LruCrawlerCrawlArg<'_>) -> Result<LruCrawlerResult> {
        match self
            .call_with(PipelineExpect::LruCrawler, |w| {
                build_lru_crawler_crawl_cmd_into(w, arg);
                Ok(())
            })
            .await?
        {
            PipelineResponse::LruCrawlerResult(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn slabs_reassign(
        &self,
        source_class: isize,
        dest_class: isize,
    ) -> Result<SlabsReassignResult> {
        match self
            .call_with(PipelineExpect::SlabsReassign, |w| {
                build_slabs_reassign_cmd_into(w, source_class, dest_class);
                Ok(())
            })
            .await?
        {
            PipelineResponse::SlabsReassignResult(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn lru_crawler_metadump(
        &self,
        arg: LruCrawlerMetadumpArg<'_>,
    ) -> Result<LruCrawlerDumpResult> {
        match self
            .call_with(PipelineExpect::LruCrawlerMetaDump, |w| {
                build_lru_crawler_metadump_cmd_into(w, arg);
                Ok(())
            })
            .await?
        {
            PipelineResponse::LruCrawlerDumpResult(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn lru_crawler_mgdump(
        &self,
        arg: LruCrawlerMgdumpArg<'_>,
    ) -> Result<LruCrawlerDumpResult> {
        match self
            .call_with(PipelineExpect::LruCrawlerMgDump, |w| {
                build_lru_crawler_mgdump_cmd_into(w, arg);
                Ok(())
            })
            .await?
        {
            PipelineResponse::LruCrawlerDumpResult(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn me(&self, key: &[u8]) -> Result<Option<String>> {
        match self
            .call_with(PipelineExpect::Me, |w| build_me_cmd_into(w, key))
            .await?
        {
            PipelineResponse::OptionString(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn mg(&self, key: &[u8], flags: &[MgFlag]) -> Result<MgItem> {
        match self
            .call_with(PipelineExpect::MetaGet, |w| {
                write_mc_cmd(w, b"mg", key, |w| build_mg_flags_into(w, flags), None)
            })
            .await?
        {
            PipelineResponse::MetaGet(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn ms(&self, key: &[u8], flags: &[MsFlag], data_block: &[u8]) -> Result<MsItem> {
        match self
            .call_with(PipelineExpect::MetaSet, |w| {
                write_mc_cmd(
                    w,
                    b"ms",
                    key,
                    |w| build_ms_flags_into(w, flags),
                    Some(data_block),
                )
            })
            .await?
        {
            PipelineResponse::MetaSet(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn md(&self, key: &[u8], flags: &[MdFlag]) -> Result<MdItem> {
        match self
            .call_with(PipelineExpect::MetaDelete, |w| {
                write_mc_cmd(w, b"md", key, |w| build_md_flags_into(w, flags), None)
            })
            .await?
        {
            PipelineResponse::MetaDelete(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }

    async fn ma(&self, key: &[u8], flags: &[MaFlag]) -> Result<MaItem> {
        match self
            .call_with(PipelineExpect::MetaArithmetic, |w| {
                write_mc_cmd(w, b"ma", key, |w| build_ma_flags_into(w, flags), None)
            })
            .await?
        {
            PipelineResponse::MetaArithmetic(value) => Ok(value),
            _ => Err(unexpected_response()),
        }
    }
}

/// A response the writer has put on the wire and the reader still has to
/// dispatch.
struct Pending {
    /// Responses expected for the request, in wire order.
    expects: Expects,
    /// Where the parsed response is delivered.
    reply: Reply,
    /// Set when the request is `watch`: after the OK response the reader
    /// switches to streaming watch events to `messages` until `cancel` fires.
    watch: Option<(channel::Sender<Option<String>>, channel::Receiver<()>)>,
}

/// Responses expected for a single request.
enum Expects {
    /// A single command.
    One(PipelineExpect),
    /// A pipeline: one response per command, in order.
    Many(Vec<PipelineExpect>),
}

/// The destination of a parsed response.
///
/// The senders are options so that the reader can still fail a request after
/// a timeout has dropped the future that was dispatching it.
enum Reply {
    /// A single command response.
    Single(Option<futures_channel::oneshot::Sender<Result<PipelineResponse>>>),
    /// A pipeline response with one entry per command.
    Batch(Option<futures_channel::oneshot::Sender<Result<Vec<Result<PipelineResponse>>>>>),
    /// A command that only reports success or failure.
    Unit(Option<futures_channel::oneshot::Sender<Result<()>>>),
}

impl Reply {
    fn send_single(&mut self, value: Result<PipelineResponse>) {
        if let Reply::Single(reply) = self
            && let Some(reply) = reply.take()
        {
            let _ = reply.send(value);
        }
    }

    fn send_batch(&mut self, value: Result<Vec<Result<PipelineResponse>>>) {
        if let Reply::Batch(reply) = self
            && let Some(reply) = reply.take()
        {
            let _ = reply.send(value);
        }
    }

    fn send_unit(&mut self, value: Result<()>) {
        if let Reply::Unit(reply) = self
            && let Some(reply) = reply.take()
        {
            let _ = reply.send(value);
        }
    }

    fn is_batch(&self) -> bool {
        matches!(self, Reply::Batch(_))
    }

    /// Wakes up the caller with an error instead of a response.
    fn fail(&mut self, error: MemcachedError) {
        match self {
            Reply::Single(reply) => {
                if let Some(reply) = reply.take() {
                    let _ = reply.send(Err(error));
                }
            }
            Reply::Batch(reply) => {
                if let Some(reply) = reply.take() {
                    let _ = reply.send(Err(error));
                }
            }
            Reply::Unit(reply) => {
                if let Some(reply) = reply.take() {
                    let _ = reply.send(Err(error));
                }
            }
        }
    }
}

/// A write failure that can be reported to every request it affected.
///
/// `std::io::Error` is not `Clone`, but one failed write may affect several
/// requests. Keeping the kind and message lets each caller receive an
/// equivalent error, including a timeout.
enum WriteFailure {
    Io(std::io::ErrorKind, String),
    Unexpected(String),
}

impl WriteFailure {
    fn from_io(error: std::io::Error) -> Self {
        Self::Io(error.kind(), error.to_string())
    }

    fn error(&self) -> MemcachedError {
        match self {
            Self::Io(kind, message) => {
                MemcachedError::Io(std::io::Error::new(*kind, message.clone()))
            }
            Self::Unexpected(message) => MemcachedError::Unexpected(message.clone()),
        }
    }
}

/// Writes commands to the socket and queues their pending responses.
///
/// This is one half of the connection actor; [`Reader`] is the other. They run
/// as independent tasks, so a slow or blocked write never stops responses from
/// being read off the socket.
struct Writer<S> {
    stream: S,
    rx: channel::Receiver<Request>,
    pending: channel::Sender<Pending>,
    pool: BufferPool,
    write_timeout: std::time::Duration,
    closed: Arc<AtomicBool>,
}

impl<S> Writer<S>
where
    S: AsyncWrite + Unpin,
{
    /// Writes one chunk, failing instead of blocking forever.
    async fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        match rt::timeout(self.write_timeout, self.stream.write(data)).await {
            Some(result) => result,
            None => Err(timed_out("write")),
        }
    }

    /// Writes a whole buffer, failing instead of blocking forever.
    async fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        match rt::timeout(self.write_timeout, self.stream.write_all(data)).await {
            Some(result) => result,
            None => Err(timed_out("write")),
        }
    }

    /// Flushes buffered bytes, failing instead of blocking forever.
    async fn flush(&mut self) -> std::io::Result<()> {
        match rt::timeout(self.write_timeout, self.stream.flush()).await {
            Some(result) => result,
            None => Err(timed_out("write")),
        }
    }

    async fn run(mut self) {
        let mut pending_request: Option<Request> = None;
        let mut write_buf = Vec::with_capacity(8 * 1024);
        // Reused across iterations so the common single-command path does not
        // allocate a batch vector.
        let mut batch: Vec<(
            Vec<u8>,
            PipelineExpect,
            futures_channel::oneshot::Sender<Result<PipelineResponse>>,
        )> = Vec::with_capacity(8);
        // End offset of every command in `write_buf`, so a command's response
        // can be queued as soon as its bytes have been written.
        let mut ends: Vec<usize> = Vec::with_capacity(8);

        loop {
            let first = match pending_request.take() {
                Some(request) => request,
                None => match self.rx.recv().await {
                    Ok(request) => request,
                    Err(_) => break,
                },
            };

            match first {
                Request::Command { cmd, expect, reply } => {
                    // A caller whose request timed out drops its receiver; the
                    // request must not go on the wire and occupy a slot in the
                    // pending queue.
                    if reply.is_canceled() {
                        self.pool.put(cmd);
                        continue;
                    }
                    batch.clear();
                    batch.push((cmd, expect, reply));
                    // Take every command that is already queued so that they
                    // share a single write.
                    loop {
                        match self.rx.try_recv() {
                            Ok(Request::Command { cmd, expect, reply }) => {
                                if reply.is_canceled() {
                                    self.pool.put(cmd);
                                } else {
                                    batch.push((cmd, expect, reply));
                                }
                            }
                            Ok(other) => {
                                pending_request = Some(other);
                                break;
                            }
                            Err(_) => break,
                        }
                    }

                    write_buf.clear();
                    ends.clear();
                    for (cmd, _, _) in &batch {
                        write_buf.extend_from_slice(cmd);
                        ends.push(write_buf.len());
                    }

                    // Queue a command's response as soon as its bytes are
                    // handed to the socket, while the rest of the batch is
                    // still being written. Waiting for the whole batch first
                    // could deadlock: the server may be blocked writing a
                    // large response while our write waits for it to read.
                    let mut commands = batch.drain(..);
                    let mut written = 0;
                    let mut queued = 0;
                    let mut failure: Option<WriteFailure> = None;
                    while written < write_buf.len() {
                        match self.write(&write_buf[written..]).await {
                            Ok(0) => {
                                failure = Some(WriteFailure::Unexpected(
                                    "failed to write command".to_owned(),
                                ));
                                break;
                            }
                            Ok(n) => {
                                written += n;
                                while queued < ends.len() && ends[queued] <= written {
                                    let Some((cmd, expect, reply)) = commands.next() else {
                                        break;
                                    };
                                    self.pool.put(cmd);
                                    queued += 1;
                                    if !self
                                        .queue(Pending {
                                            expects: Expects::One(expect),
                                            reply: Reply::Single(Some(reply)),
                                            watch: None,
                                        })
                                        .await
                                    {
                                        failure = Some(WriteFailure::Unexpected(
                                            "connection reader stopped".to_owned(),
                                        ));
                                        break;
                                    }
                                }
                                if failure.is_some() {
                                    break;
                                }
                            }
                            Err(error) => {
                                failure = Some(WriteFailure::from_io(error));
                                break;
                            }
                        }
                    }
                    if failure.is_none()
                        && let Err(error) = self.flush().await
                    {
                        failure = Some(WriteFailure::from_io(error));
                    }

                    if let Some(failure) = failure {
                        // Responses that were already queued are failed by the
                        // reader when the stream reports the error.
                        for (cmd, _, reply) in commands {
                            self.pool.put(cmd);
                            let _ = reply.send(Err(failure.error()));
                        }
                        break;
                    }
                }
                Request::Batch {
                    bytes,
                    expects,
                    reply,
                } => {
                    if reply.is_canceled() {
                        self.pool.put(bytes);
                        continue;
                    }
                    // A large batch can fill the send buffer while the server
                    // is blocked writing its replies; the reader must be able
                    // to start consuming them before the write completes, or
                    // both sides wait on each other. Queue the response reader
                    // as soon as the first chunk is on the wire.
                    let mut pending = Some(Pending {
                        expects: Expects::Many(expects),
                        reply: Reply::Batch(Some(reply)),
                        watch: None,
                    });
                    let mut written = 0;
                    let mut failure: Option<WriteFailure> = None;
                    while written < bytes.len() {
                        match self.write(&bytes[written..]).await {
                            Ok(0) => {
                                failure = Some(WriteFailure::Unexpected(
                                    "failed to write command".to_owned(),
                                ));
                                break;
                            }
                            Ok(n) => {
                                written += n;
                                if written < bytes.len()
                                    && let Some(pending) = pending.take()
                                    && !self.queue(pending).await
                                {
                                    self.pool.put(bytes);
                                    return;
                                }
                            }
                            Err(error) => {
                                failure = Some(WriteFailure::from_io(error));
                                break;
                            }
                        }
                    }
                    if failure.is_none()
                        && let Err(error) = self.flush().await
                    {
                        failure = Some(WriteFailure::from_io(error));
                    }
                    self.pool.put(bytes);
                    if let Some(failure) = failure {
                        // Nothing was queued, so fail the caller directly; if
                        // the reader already owns the reply it reports the
                        // write/stream failure itself.
                        if let Some(pending) = pending {
                            let mut reply = pending.reply;
                            reply.fail(failure.error());
                        }
                        break;
                    }
                    if let Some(pending) = pending
                        && !self.queue(pending).await
                    {
                        break;
                    }
                }
                Request::Watch {
                    cmd,
                    reply,
                    messages,
                    cancel,
                } => {
                    if reply.is_canceled() {
                        self.pool.put(cmd);
                        continue;
                    }
                    let write_result = match self.write_all(&cmd).await {
                        Ok(()) => self.flush().await,
                        Err(error) => Err(error),
                    };
                    self.pool.put(cmd);
                    if let Err(error) = write_result {
                        let _ = reply.send(Err(MemcachedError::Io(error)));
                        break;
                    }
                    // A watcher owns the connection: no further commands are
                    // accepted once watch mode starts.
                    self.queue(Pending {
                        expects: Expects::One(PipelineExpect::Ok { noreply: false }),
                        reply: Reply::Unit(Some(reply)),
                        watch: Some((messages, cancel)),
                    })
                    .await;
                    break;
                }
                Request::Quit { cmd, reply } => {
                    if reply.is_canceled() {
                        self.pool.put(cmd);
                        break;
                    }
                    let result = match self.write_all(&cmd).await {
                        Ok(()) => self.flush().await,
                        Err(error) => Err(error),
                    }
                    .map_err(MemcachedError::from);
                    self.pool.put(cmd);
                    let _ = reply.send(result);
                    break;
                }
            }
        }
    }

    /// Queues a pending response for the reader.
    ///
    /// Waits while [`PENDING_QUEUE`] is exhausted, which in turn stops the
    /// writer from taking new requests. Returns `false` when the reader has
    /// stopped; in that case the caller has already been woken with an error.
    async fn queue(&mut self, pending: Pending) -> bool {
        match self.pending.send(pending).await {
            Ok(()) => true,
            Err(error) => {
                let mut reply = error.0.reply;
                reply.fail(MemcachedError::Unexpected(
                    "connection reader stopped".to_owned(),
                ));
                false
            }
        }
    }
}

/// Fails every request that is still queued for the writer.
fn fail_requests(rx: &channel::Receiver<Request>) {
    while let Ok(request) = rx.try_recv() {
        match request {
            Request::Command { reply, .. } => {
                let _ = reply.send(Err(actor_stopped()));
            }
            Request::Batch { reply, .. } => {
                let _ = reply.send(Err(actor_stopped()));
            }
            Request::Watch { reply, .. } => {
                let _ = reply.send(Err(actor_stopped()));
            }
            Request::Quit { reply, .. } => {
                let _ = reply.send(Err(actor_stopped()));
            }
        }
    }
    rx.close();
}

impl<S> Drop for Writer<S> {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        fail_requests(&self.rx);
    }
}

/// Reads responses from the socket and dispatches them to waiting callers.
///
/// This is the other half of the connection actor; [`Writer`] is the first one.
struct Reader<S> {
    stream: BufReader<S>,
    rx: channel::Receiver<Pending>,
    read_timeout: std::time::Duration,
    closed: Arc<AtomicBool>,
}

impl<S> Drop for Reader<S> {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
    }
}

impl<S> Reader<S>
where
    S: AsyncRead + Unpin,
{
    async fn run(mut self) {
        // Reused by every response parser to avoid a fresh line allocation.
        let mut line = Vec::with_capacity(256);
        while let Ok(pending) = self.rx.recv().await {
            let Pending {
                expects,
                mut reply,
                watch,
            } = pending;
            // Each response is read under its own timeout, so a large pipeline
            // is not failed just because the whole batch is slow.
            if let Err(message) = self.dispatch(expects, &mut reply, &mut line).await {
                self.fail_pending(&message);
                return;
            }
            if let Some((messages, cancel)) = watch {
                self.watch(messages, cancel).await;
                return;
            }
        }
    }

    /// Reads and dispatches the responses for one request.
    ///
    /// The error message is returned so that every caller still queued behind
    /// the failed request can be woken with the same error.
    async fn dispatch(
        &mut self,
        expects: Expects,
        reply: &mut Reply,
        line: &mut Vec<u8>,
    ) -> std::result::Result<(), String> {
        match expects {
            Expects::One(expect) => {
                line.clear();
                match self.read_response(expect, line).await {
                    Ok(response) => {
                        match reply {
                            Reply::Single(_) => reply.send_single(Ok(response)),
                            Reply::Batch(_) => reply.send_batch(Ok(vec![Ok(response)])),
                            Reply::Unit(_) => reply.send_unit(Ok(())),
                        }
                        Ok(())
                    }
                    Err(error) => {
                        let message = error.to_string();
                        // A protocol error is a complete, well-formed response
                        // (`ERROR`, `CLIENT_ERROR`, `SERVER_ERROR`). The stream
                        // is still in sync, so the connection stays usable.
                        let fatal = is_reader_fatal(&error);
                        reply.fail(error);
                        if fatal { Err(message) } else { Ok(()) }
                    }
                }
            }
            Expects::Many(expects) => {
                let mut results = Vec::with_capacity(expects.len());
                let mut failed: Option<String> = None;
                for expect in expects {
                    if let Some(message) = &failed {
                        results.push(Err(MemcachedError::Unexpected(message.clone())));
                        continue;
                    }
                    line.clear();
                    match self.read_response(expect, line).await {
                        Ok(response) => results.push(Ok(response)),
                        Err(error) => {
                            if is_reader_fatal(&error) {
                                failed = Some(error.to_string());
                            }
                            results.push(Err(error));
                        }
                    }
                }
                if reply.is_batch() {
                    reply.send_batch(Ok(results));
                } else {
                    reply.fail(MemcachedError::Unexpected(
                        "unexpected response from connection reader".to_owned(),
                    ));
                }
                match failed {
                    Some(message) => Err(message),
                    None => Ok(()),
                }
            }
        }
    }

    /// Fails every response that is already queued for the reader.
    fn fail_pending(&mut self, message: &str) {
        while let Ok(pending) = self.rx.try_recv() {
            let mut reply = pending.reply;
            reply.fail(MemcachedError::Unexpected(message.to_owned()));
        }
    }

    /// Streams watch events until the stream ends or the watcher is dropped.
    async fn watch(
        &mut self,
        messages: channel::Sender<Option<String>>,
        cancel: channel::Receiver<()>,
    ) {
        enum WatchEvent {
            Line(std::io::Result<usize>),
            Cancelled,
        }
        let mut line = Vec::with_capacity(256);
        let stream = &mut self.stream;
        loop {
            line.clear();
            // Read the next message and watch for the `WatchStream` being
            // dropped at the same time, so the reader can close the socket
            // without waiting for another notification.
            let event = {
                let read = stream.read_until(b'\n', &mut line);
                let mut read = std::pin::pin!(read);
                let cancelled = cancel.recv();
                let mut cancelled = std::pin::pin!(cancelled);
                std::future::poll_fn(|cx| {
                    if let std::task::Poll::Ready(result) =
                        std::future::Future::poll(read.as_mut(), cx)
                    {
                        return std::task::Poll::Ready(WatchEvent::Line(result));
                    }
                    if std::future::Future::poll(cancelled.as_mut(), cx).is_ready() {
                        return std::task::Poll::Ready(WatchEvent::Cancelled);
                    }
                    std::task::Poll::Pending
                })
                .await
            };
            match event {
                WatchEvent::Line(Ok(0)) => {
                    let _ = messages.try_send(None);
                    break;
                }
                WatchEvent::Line(Ok(_)) => {
                    let message = owned_trim(&line);
                    if messages.try_send(Some(message)).is_err() {
                        break;
                    }
                }
                WatchEvent::Line(Err(_)) | WatchEvent::Cancelled => break,
            }
        }
    }

    /// Reads and parses one response, bounding each response by the configured
    /// timeout independently of the other responses in a batch.
    ///
    /// A timeout leaves the stream out of sync, so it is reported as a fatal
    /// error and [`Reader::run`] tears the connection down.
    async fn read_response(
        &mut self,
        expect: PipelineExpect,
        line: &mut Vec<u8>,
    ) -> Result<PipelineResponse> {
        match rt::timeout(
            self.read_timeout,
            parse_pipeline_response(&mut self.stream, expect, line),
        )
        .await
        {
            Some(response) => response,
            None => Err(timed_out("request").into()),
        }
    }
}

/// UDP connection state shared by every clone of a [`Connection`].
///
/// One reader task owns the receive side of the socket and matches reply
/// datagrams to callers by request id, so several round trips may be in flight
/// at the same time without a lock around send and receive.
struct UdpConn {
    socket: Arc<UdpSocket>,
    request_id: AtomicU16,
    waiters: Arc<std::sync::Mutex<UdpWaiters>>,
    /// Reusable buffers for outgoing datagrams.
    pool: BufferPool,
    /// One token per round trip allowed in flight.
    slots: channel::Receiver<()>,
    /// Receives the token back when a round trip finishes.
    slot_back: channel::Sender<()>,
    /// How long a round trip may wait for its reply.
    read_timeout: std::time::Duration,
    /// How long the send side (slot wait, build and datagram send) may take.
    write_timeout: std::time::Duration,
    /// Upper bound on the number of waiting requests.
    max_in_flight: usize,
    /// Set when the reader task stops.
    closed: Arc<AtomicBool>,
    /// Dropped with the connection, which ends the reader task.
    _stop: channel::Sender<()>,
}

impl UdpConn {
    fn next_request_id(&self) -> u16 {
        self.request_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Registers a waiting request under a free request id.
    ///
    /// Ids wrap around, so a fresh id may still belong to an in-flight request;
    /// those are skipped rather than stealing a reply.
    fn register(&self, reply: futures_channel::oneshot::Sender<Result<Vec<u8>>>) -> Result<u16> {
        let mut waiters = self
            .waiters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for _ in 0..=self.max_in_flight {
            let request_id = self.next_request_id();
            if let std::collections::hash_map::Entry::Vacant(entry) = waiters.entry(request_id) {
                entry.insert(UdpWaiter {
                    reply,
                    chunks: Vec::new(),
                    received: 0,
                });
                return Ok(request_id);
            }
        }
        Err(MemcachedError::Unexpected(
            "no free UDP request id".to_owned(),
        ))
    }
}

/// Builds the I/O error used for every timeout.
fn timed_out(operation: &str) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("{operation} timed out"),
    )
}

/// Runs a connect step under the configured timeout.
///
/// Dropping the future stops the client from waiting; a connection attempt that
/// was already accepted by the operating system may still complete in the
/// background.
async fn connect_with_timeout<T>(
    limit: std::time::Duration,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    match rt::timeout(limit, future).await {
        Some(result) => result,
        None => Err(timed_out("connect").into()),
    }
}

/// Tunables used when a [`Connection`] is created.
///
/// The request and queue defaults match the plain constructors such as
/// [`Connection::tcp_connect`]: a one second read timeout, a five second write
/// timeout, a request queue of 64 entries, 1024 responses that may be pending
/// on the wire and up to 128 UDP round trips in flight. A connect timeout of
/// five seconds is applied to the transport connect and the TLS handshake.
///
/// Timeouts are always applied; set a larger value instead of disabling them.
/// Queue sizes are clamped to at least one entry. A `read_timeout` that is too
/// small also bounds the time a request may spend waiting for a queue slot. A
/// stream response that misses its timeout leaves the protocol out of sync, and
/// a write that misses `write_timeout` may leave a partial command on the wire,
/// so in both cases the connection is torn down instead of being reused. For
/// UDP, `write_timeout` bounds the whole send side: waiting for an in-flight
/// slot, building the command and sending the datagram, while `read_timeout`
/// bounds the reply wait. A timeout is reported as [`MemcachedError::Io`] with
/// [`std::io::ErrorKind::TimedOut`].
#[derive(Clone, Debug)]
pub struct ConnectionConfig {
    connect_timeout: std::time::Duration,
    read_timeout: std::time::Duration,
    write_timeout: std::time::Duration,
    request_queue: usize,
    pending_queue: usize,
    udp_max_in_flight: usize,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            connect_timeout: CONNECT_TIMEOUT,
            read_timeout: READ_TIMEOUT,
            write_timeout: WRITE_TIMEOUT,
            request_queue: REQUEST_QUEUE,
            pending_queue: PENDING_QUEUE,
            udp_max_in_flight: UDP_MAX_IN_FLIGHT,
        }
    }
}

impl ConnectionConfig {
    /// Creates a configuration with the default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Bounds the transport connect and the TLS handshake.
    pub fn with_connect_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets how long a request may wait for its response. For stream
    /// connections this includes the wait for a slot in the request queue; for
    /// UDP it bounds only the wait for the reply.
    pub fn with_read_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.read_timeout = timeout;
        self
    }

    /// Sets how long one socket write or flush may block. For UDP it bounds
    /// the whole send side: waiting for an in-flight slot, building the command
    /// and sending the datagram. A timed out stream write closes the connection
    /// because the protocol state is unknown.
    pub fn with_write_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.write_timeout = timeout;
        self
    }

    /// Sets how many requests may wait for the writer. Zero is clamped to one.
    pub fn with_request_queue(mut self, capacity: usize) -> Self {
        self.request_queue = capacity.max(1);
        self
    }

    /// Sets how many written commands may wait for their responses. Zero is
    /// clamped to one.
    pub fn with_pending_queue(mut self, capacity: usize) -> Self {
        self.pending_queue = capacity.max(1);
        self
    }

    /// Sets how many UDP round trips may be in flight. The value is clamped to
    /// the range one through 65536, because request ids are 16-bit.
    pub fn with_udp_max_in_flight(mut self, capacity: usize) -> Self {
        self.udp_max_in_flight = capacity.clamp(1, UDP_MAX_REQUESTS);
        self
    }
}

/// A connection to a Memcached server.
///
/// TCP, Unix domain socket and TLS connections are multiplexed by a background
/// actor made of an independent writer and reader. Cloning a `Connection` is
/// cheap and lets several tasks share one socket; their commands are batched
/// into a single write while responses are read concurrently by the other half.
/// UDP connections keep their own datagram request-id handling.
pub struct Connection {
    inner: Inner,
}

enum Inner {
    Stream(Handle),
    Udp(Arc<UdpConn>),
}

impl Clone for Connection {
    fn clone(&self) -> Self {
        match &self.inner {
            Inner::Stream(handle) => Self {
                inner: Inner::Stream(handle.clone()),
            },
            Inner::Udp(udp) => Self {
                inner: Inner::Udp(Arc::clone(udp)),
            },
        }
    }
}
impl Connection {
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// assert_eq!(
    ///     conn.set(b"doc_conn_default", 0, 0, false, b"value").await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     conn.get(b"doc_conn_default").await?.unwrap().data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn default() -> Result<Self> {
        Self::tcp_connect("127.0.0.1:11211").await
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::tcp_connect("127.0.0.1:11211").await?;
    /// assert_eq!(
    ///     conn.set(b"doc_conn_tcp_connect", 0, 0, false, b"value")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     conn.get(b"doc_conn_tcp_connect").await?.unwrap().data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn tcp_connect(addr: &str) -> Result<Self> {
        Self::tcp_connect_with(addr, &ConnectionConfig::default()).await
    }

    /// Connects to a TCP Memcached server with custom timeouts and queue sizes.
    pub async fn tcp_connect_with(addr: &str, config: &ConnectionConfig) -> Result<Self> {
        let stream = connect_with_timeout(config.connect_timeout, async {
            let stream = TcpStream::connect(addr).await?;
            stream.set_nodelay(true)?;
            Ok::<_, MemcachedError>(stream)
        })
        .await?;
        Ok(Self::from_stream(stream, config))
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::unix_connect("/tmp/memcached0.sock").await?;
    /// assert_eq!(
    ///     conn.set(b"doc_conn_unix_connect", 0, 0, false, b"value")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     conn.get(b"doc_conn_unix_connect")
    ///         .await?
    ///         .unwrap()
    ///         .data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    #[cfg(unix)]
    pub async fn unix_connect(path: &str) -> Result<Self> {
        Self::unix_connect_with(path, &ConnectionConfig::default()).await
    }

    /// Connects to a Memcached server over a Unix domain socket with custom
    /// timeouts and queue sizes.
    #[cfg(unix)]
    pub async fn unix_connect_with(path: &str, config: &ConnectionConfig) -> Result<Self> {
        let stream = connect_with_timeout(config.connect_timeout, async {
            Ok::<_, MemcachedError>(UnixStream::connect(path).await?)
        })
        .await?;
        Ok(Self::from_stream(stream, config))
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?;
    /// assert_eq!(
    ///     conn.set(b"doc_conn_udp_connect", 0, 0, false, b"value")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     conn.get(b"doc_conn_udp_connect").await?.unwrap().data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn udp_connect(bind_addr: &str, connect_addr: &str) -> Result<Self> {
        Self::udp_connect_with(bind_addr, connect_addr, &ConnectionConfig::default()).await
    }

    /// Connects to a Memcached server over UDP with custom timeouts and queue
    /// sizes.
    pub async fn udp_connect_with(
        bind_addr: &str,
        connect_addr: &str,
        config: &ConnectionConfig,
    ) -> Result<Self> {
        let socket = connect_with_timeout(config.connect_timeout, async {
            let socket = UdpSocket::bind(bind_addr).await?;
            socket.connect(connect_addr).await?;
            Ok::<_, MemcachedError>(socket)
        })
        .await?;
        let socket = Arc::new(socket);
        let waiters = Arc::new(std::sync::Mutex::new(UdpWaiters::new()));
        let max_in_flight = config.udp_max_in_flight.clamp(1, UDP_MAX_REQUESTS);

        // The token channel is the in-flight counter: a request takes a token
        // before sending and returns it when it stops waiting.
        let (slot_back, slots) = channel::bounded(max_in_flight);
        for _ in 0..max_in_flight {
            let _ = slot_back.try_send(());
        }

        let (stop, stopped) = channel::bounded(1);
        let closed = Arc::new(AtomicBool::new(false));
        spawn_udp_reader(
            Arc::clone(&socket),
            Arc::clone(&waiters),
            stopped,
            slot_back.clone(),
            Arc::clone(&closed),
        );

        Ok(Self {
            inner: Inner::Udp(Arc::new(UdpConn {
                socket,
                request_id: AtomicU16::new(fastrand::u16(..)),
                waiters,
                pool: BufferPool::default(),
                slots,
                slot_back,
                read_timeout: config.read_timeout,
                write_timeout: config.write_timeout,
                max_in_flight,
                closed,
                _stop: stop,
            })),
        })
    }

    /// Connects to a TLS-enabled Memcached server.
    ///
    /// `tls_config` controls certificate verification and optional mutual TLS.
    /// [`TlsConfig::new`] verifies the server against the system trust store;
    /// use [`TlsConfig::with_custom_ca_only`] or
    /// [`TlsConfig::with_additional_ca`] to trust a private CA, and
    /// [`TlsConfig::with_client_identity`] to present a client certificate.
    ///
    /// # rustls CryptoProvider
    ///
    /// With a rustls backend, [`mcmc-rs`](crate) does not select or install a
    /// `rustls::crypto::CryptoProvider`. Enable a provider feature on the
    /// `rustls` dependency or call `CryptoProvider::install_default` before
    /// the first TLS connection. If no provider is available, rustls panics on
    /// the first TLS connection. This becomes mandatory in rustls 0.24. The
    /// native-tls backends do not use a rustls `CryptoProvider`.
    ///
    /// # Example
    ///
    /// The example exercises every supported verification mode, both with and
    /// without a client identity, against the test servers. Port 11218 requires
    /// SASL authentication but no client certificate, while port 11216 requires
    /// a client certificate. `TlsConfig::new()` only trusts the system roots, so
    /// it cannot verify the private test CA.
    ///
    /// ```
    /// # use mcmc_rs::{Connection, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let ca = "sets/ca.crt";
    /// let cert = "sets/client.crt";
    /// let key = "sets/client.key";
    ///
    /// let mut cases = vec![
    ///     // Trust only the test CA.
    ///     (11218, TlsConfig::with_custom_ca_only(ca), true),
    ///     (
    ///         11216,
    ///         TlsConfig::with_custom_ca_only(ca).with_client_identity(cert, key),
    ///         false,
    ///     ),
    ///     // Trust the system roots and the test CA.
    ///     (11218, TlsConfig::with_additional_ca(ca), true),
    ///     (
    ///         11216,
    ///         TlsConfig::with_additional_ca(ca).with_client_identity(cert, key),
    ///         false,
    ///     ),
    /// ];
    ///
    /// // `danger_accept_all` is available only with the `insecure-tls` feature.
    /// cases.extend([
    ///     (11218, TlsConfig::danger_accept_all(), true),
    ///     (
    ///         11216,
    ///         TlsConfig::danger_accept_all().with_client_identity(cert, key),
    ///         false,
    ///     ),
    /// ]);
    ///
    /// for (port, config, needs_auth) in cases {
    ///     let conn = Connection::tls_connect("localhost", port, config).await?;
    ///     if needs_auth {
    ///         conn.auth(b"a", b"a").await?;
    ///     }
    ///     assert!(!conn.version().await?.is_empty());
    /// }
    ///
    /// // The private test CA is not in the system trust store.
    /// assert!(
    ///     Connection::tls_connect("localhost", 11218, TlsConfig::new())
    ///         .await
    ///         .is_err()
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    #[cfg(any(
        feature = "smol-rustls-tls",
        feature = "tokio-rustls-tls",
        feature = "smol-native-tls-tls",
        feature = "tokio-native-tls-tls"
    ))]
    pub async fn tls_connect(hostname: &str, port: u16, tls_config: TlsConfig<'_>) -> Result<Self> {
        Self::tls_connect_with(hostname, port, tls_config, &ConnectionConfig::default()).await
    }

    /// Connects to a TLS-enabled Memcached server with custom timeouts and
    /// queue sizes. The connect timeout also covers the TLS handshake.
    #[cfg(any(
        feature = "smol-rustls-tls",
        feature = "tokio-rustls-tls",
        feature = "smol-native-tls-tls",
        feature = "tokio-native-tls-tls"
    ))]
    pub async fn tls_connect_with(
        hostname: &str,
        port: u16,
        tls_config: TlsConfig<'_>,
        config: &ConnectionConfig,
    ) -> Result<Self> {
        #[cfg(any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"))]
        let tls_stream = connect_with_timeout(config.connect_timeout, async {
            get_tls_stream_from_rustls(hostname, port, tls_config).await
        })
        .await?;
        #[cfg(all(
            any(feature = "smol-native-tls-tls", feature = "tokio-native-tls-tls"),
            not(any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"))
        ))]
        let tls_stream = connect_with_timeout(config.connect_timeout, async {
            get_tls_stream_from_native_tls(hostname, port, tls_config).await
        })
        .await?;
        Ok(Self::from_stream(tls_stream, config))
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let version = c.version().await?;
    ///     assert!(!version.is_empty());
    ///     assert!(version.split('.').all(|part| part.parse::<u64>().is_ok()));
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn version(&self) -> Result<String> {
        match &self.inner {
            Inner::Stream(handle) => handle.version().await,
            Inner::Udp(udp) => version_cmd_udp(udp).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert!(c.quit().await.is_ok());
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn quit(self) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => handle.quit(build_quit_cmd().to_vec()).await,
            Inner::Udp(udp) => quit_cmd_udp(udp).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::tcp_connect("127.0.0.1:11213").await?,
    ///     Connection::unix_connect("/tmp/memcached1.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11215").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11217,
    ///         TlsConfig::with_additional_ca("sets/ca.crt"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(c.shutdown(true).await?, ());
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn shutdown(self, graceful: bool) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => handle.quit(build_shutdown_cmd(graceful).to_vec()).await,
            Inner::Udp(udp) => shutdown_cmd_udp(udp, graceful).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(c.cache_memlimit(64, false).await?, ());
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn cache_memlimit(&self, limit: usize, noreply: bool) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .ok_with(noreply, |w| {
                        build_cache_memlimit_cmd_into(w, limit, noreply);
                        Ok(())
                    })
                    .await
            }
            Inner::Udp(udp) => cache_memlimit_cmd_udp(udp, limit, noreply).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_flush_all", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.get(b"doc_conn_flush_all").await?.unwrap().data_block,
    ///         b"value"
    ///     );
    ///     assert_eq!(c.flush_all(Some(999), false).await?, ());
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn flush_all(&self, exptime: Option<i64>, noreply: bool) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .ok_with(noreply, |w| {
                        build_flush_all_cmd_into(w, exptime, noreply);
                        Ok(())
                    })
                    .await
            }
            Inner::Udp(udp) => flush_all_cmd_udp(udp, exptime, noreply).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, Item, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_set", 7, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.get(b"doc_conn_set").await?,
    ///         Some(Item {
    ///             key: "doc_conn_set".to_string(),
    ///             flags: 7,
    ///             cas_unique: None,
    ///             data_block: b"value".to_vec()
    ///         })
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_conn_set_noreply", 7, 0, true, b"value").await?,
    ///         StorageResult::NoReply
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn set(
        &self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Result<StorageResult> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .storage(
                        b"set",
                        key.as_ref(),
                        flags,
                        exptime,
                        None,
                        noreply,
                        data_block.as_ref(),
                    )
                    .await
            }
            Inner::Udp(udp) => {
                storage_cmd_udp(
                    udp,
                    b"set",
                    key.as_ref(),
                    flags,
                    exptime,
                    None,
                    noreply,
                    data_block.as_ref(),
                )
                .await
            }
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.delete(b"doc_conn_add", false).await?;
    ///     assert_eq!(
    ///         c.add(b"doc_conn_add", 0, 0, false, b"first").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.add(b"doc_conn_add", 0, 0, false, b"second").await?,
    ///         StorageResult::NotStored
    ///     );
    ///     assert_eq!(c.get(b"doc_conn_add").await?.unwrap().data_block, b"first");
    ///     assert_eq!(
    ///         c.add(b"doc_conn_add_noreply", 0, 0, true, b"value").await?,
    ///         StorageResult::NoReply
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn add(
        &self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Result<StorageResult> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .storage(
                        b"add",
                        key.as_ref(),
                        flags,
                        exptime,
                        None,
                        noreply,
                        data_block.as_ref(),
                    )
                    .await
            }
            Inner::Udp(udp) => {
                storage_cmd_udp(
                    udp,
                    b"add",
                    key.as_ref(),
                    flags,
                    exptime,
                    None,
                    noreply,
                    data_block.as_ref(),
                )
                .await
            }
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.delete(b"doc_conn_replace", false).await?;
    ///     assert_eq!(
    ///         c.replace(b"doc_conn_replace", 0, 0, false, b"value")
    ///             .await?,
    ///         StorageResult::NotStored
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_conn_replace", 0, 0, false, b"first").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.replace(b"doc_conn_replace", 0, 0, false, b"second")
    ///             .await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.get(b"doc_conn_replace").await?.unwrap().data_block,
    ///         b"second"
    ///     );
    ///     assert_eq!(
    ///         c.replace(b"doc_conn_replace", 0, 0, true, b"noreply")
    ///             .await?,
    ///         StorageResult::NoReply
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn replace(
        &self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Result<StorageResult> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .storage(
                        b"replace",
                        key.as_ref(),
                        flags,
                        exptime,
                        None,
                        noreply,
                        data_block.as_ref(),
                    )
                    .await
            }
            Inner::Udp(udp) => {
                storage_cmd_udp(
                    udp,
                    b"replace",
                    key.as_ref(),
                    flags,
                    exptime,
                    None,
                    noreply,
                    data_block.as_ref(),
                )
                .await
            }
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.delete(b"doc_conn_append", false).await?;
    ///     assert_eq!(
    ///         c.append(b"doc_conn_append", 0, 0, false, b"-tail").await?,
    ///         StorageResult::NotStored
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_conn_append", 0, 0, false, b"base").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.append(b"doc_conn_append", 0, 0, false, b"-tail").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.get(b"doc_conn_append").await?.unwrap().data_block,
    ///         b"base-tail"
    ///     );
    ///     assert_eq!(
    ///         c.append(b"doc_conn_append", 0, 0, true, b"-noreply")
    ///             .await?,
    ///         StorageResult::NoReply
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn append(
        &self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Result<StorageResult> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .storage(
                        b"append",
                        key.as_ref(),
                        flags,
                        exptime,
                        None,
                        noreply,
                        data_block.as_ref(),
                    )
                    .await
            }
            Inner::Udp(udp) => {
                storage_cmd_udp(
                    udp,
                    b"append",
                    key.as_ref(),
                    flags,
                    exptime,
                    None,
                    noreply,
                    data_block.as_ref(),
                )
                .await
            }
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.delete(b"doc_conn_prepend", false).await?;
    ///     assert_eq!(
    ///         c.prepend(b"doc_conn_prepend", 0, 0, false, b"head-")
    ///             .await?,
    ///         StorageResult::NotStored
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_conn_prepend", 0, 0, false, b"base").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.prepend(b"doc_conn_prepend", 0, 0, false, b"head-")
    ///             .await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.get(b"doc_conn_prepend").await?.unwrap().data_block,
    ///         b"head-base"
    ///     );
    ///     assert_eq!(
    ///         c.prepend(b"doc_conn_prepend", 0, 0, true, b"noreply-")
    ///             .await?,
    ///         StorageResult::NoReply
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn prepend(
        &self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Result<StorageResult> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .storage(
                        b"prepend",
                        key.as_ref(),
                        flags,
                        exptime,
                        None,
                        noreply,
                        data_block.as_ref(),
                    )
                    .await
            }
            Inner::Udp(udp) => {
                storage_cmd_udp(
                    udp,
                    b"prepend",
                    key.as_ref(),
                    flags,
                    exptime,
                    None,
                    noreply,
                    data_block.as_ref(),
                )
                .await
            }
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.delete(b"doc_conn_cas", false).await?;
    ///     assert_eq!(
    ///         c.cas(b"doc_conn_cas", 0, 0, 0, false, b"value").await?,
    ///         StorageResult::NotFound
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_conn_cas", 0, 0, false, b"base").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let cas = c.gets(b"doc_conn_cas").await?.unwrap().cas_unique.unwrap();
    ///     assert_eq!(
    ///         c.cas(b"doc_conn_cas", 0, 0, cas, false, b"new").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.cas(b"doc_conn_cas", 0, 0, cas, false, b"stale").await?,
    ///         StorageResult::Exists
    ///     );
    ///     assert_eq!(c.get(b"doc_conn_cas").await?.unwrap().data_block, b"new");
    ///     let cas = c.gets(b"doc_conn_cas").await?.unwrap().cas_unique.unwrap();
    ///     assert_eq!(
    ///         c.cas(b"doc_conn_cas", 0, 0, cas, true, b"noreply").await?,
    ///         StorageResult::NoReply
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn cas(
        &self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        cas_unique: u64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Result<StorageResult> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .storage(
                        b"cas",
                        key.as_ref(),
                        flags,
                        exptime,
                        Some(cas_unique),
                        noreply,
                        data_block.as_ref(),
                    )
                    .await
            }
            Inner::Udp(udp) => {
                storage_cmd_udp(
                    udp,
                    b"cas",
                    key.as_ref(),
                    flags,
                    exptime,
                    Some(cas_unique),
                    noreply,
                    data_block.as_ref(),
                )
                .await
            }
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::tcp_connect("127.0.0.1:11212").await?,
    ///     Connection::unix_connect("/tmp/memcached2.sock").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11218,
    ///         TlsConfig::with_additional_ca("sets/ca.crt"),
    ///     )
    ///     .await?,
    /// ] {
    ///     c.auth(b"a", b"a").await?;
    ///     assert!(!c.version().await?.is_empty());
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn auth(&self, username: impl AsRef<[u8]>, password: impl AsRef<[u8]>) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => handle.auth(username.as_ref(), password.as_ref()).await,
            Inner::Udp(_) => Err(MemcachedError::ClientConfig(
                "Cannot enable UDP while using SASL authentication.".to_owned(),
            )),
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, DeleteResult, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_delete", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.delete(b"doc_conn_delete", false).await?,
    ///         DeleteResult::Deleted
    ///     );
    ///     assert_eq!(
    ///         c.delete(b"doc_conn_delete", false).await?,
    ///         DeleteResult::NotFound
    ///     );
    ///     assert_eq!(
    ///         c.delete(b"doc_conn_delete", true).await?,
    ///         DeleteResult::NoReply
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn delete(&self, key: impl AsRef<[u8]>, noreply: bool) -> Result<DeleteResult> {
        match &self.inner {
            Inner::Stream(handle) => handle.delete(key.as_ref(), noreply).await,
            Inner::Udp(udp) => delete_cmd_udp(udp, key.as_ref(), noreply).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, IncrDecrResult, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.delete(b"doc_conn_incr", false).await?;
    ///     assert_eq!(
    ///         c.incr(b"doc_conn_incr", 1, false).await?,
    ///         IncrDecrResult::NotFound
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_conn_incr", 0, 0, false, b"10").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.incr(b"doc_conn_incr", 5, false).await?,
    ///         IncrDecrResult::Value(15)
    ///     );
    ///     assert_eq!(
    ///         c.incr(b"doc_conn_incr", 1, true).await?,
    ///         IncrDecrResult::NoReply
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn incr(
        &self,
        key: impl AsRef<[u8]>,
        value: u64,
        noreply: bool,
    ) -> Result<IncrDecrResult> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .incr_decr(b"incr", key.as_ref(), value, noreply)
                    .await
            }
            Inner::Udp(udp) => incr_decr_cmd_udp(udp, b"incr", key.as_ref(), value, noreply).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, IncrDecrResult, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.delete(b"doc_conn_decr", false).await?;
    ///     assert_eq!(
    ///         c.decr(b"doc_conn_decr", 1, false).await?,
    ///         IncrDecrResult::NotFound
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_conn_decr", 0, 0, false, b"10").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.decr(b"doc_conn_decr", 5, false).await?,
    ///         IncrDecrResult::Value(5)
    ///     );
    ///     assert_eq!(
    ///         c.decr(b"doc_conn_decr", 1, true).await?,
    ///         IncrDecrResult::NoReply
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn decr(
        &self,
        key: impl AsRef<[u8]>,
        value: u64,
        noreply: bool,
    ) -> Result<IncrDecrResult> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .incr_decr(b"decr", key.as_ref(), value, noreply)
                    .await
            }
            Inner::Udp(udp) => incr_decr_cmd_udp(udp, b"decr", key.as_ref(), value, noreply).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig, TouchResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.touch(b"doc_conn_touch_missing", 60, false).await?,
    ///         TouchResult::NotFound
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_conn_touch", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.touch(b"doc_conn_touch", 60, false).await?,
    ///         TouchResult::Touched
    ///     );
    ///     assert_eq!(
    ///         c.touch(b"doc_conn_touch", 60, true).await?,
    ///         TouchResult::NoReply
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn touch(
        &self,
        key: impl AsRef<[u8]>,
        exptime: i64,
        noreply: bool,
    ) -> Result<TouchResult> {
        match &self.inner {
            Inner::Stream(handle) => handle.touch(key.as_ref(), exptime, noreply).await,
            Inner::Udp(udp) => touch_cmd_udp(udp, key.as_ref(), exptime, noreply).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, Item, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_get", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.get(b"doc_conn_get").await?,
    ///         Some(Item {
    ///             key: "doc_conn_get".to_string(),
    ///             flags: 0,
    ///             cas_unique: None,
    ///             data_block: b"value".to_vec()
    ///         })
    ///     );
    ///     assert_eq!(c.get(b"doc_conn_get_missing").await?, None);
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Item>> {
        match &self.inner {
            Inner::Stream(handle) => handle.retrieval_one(b"get", None, key.as_ref()).await,
            Inner::Udp(udp) => retrieval_one_cmd_udp(udp, b"get", None, key.as_ref()).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_gets", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let item = c.gets(b"doc_conn_gets").await?.unwrap();
    ///     assert_eq!(item.key, "doc_conn_gets");
    ///     assert_eq!(item.data_block, b"value");
    ///     assert!(item.cas_unique.is_some());
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn gets(&self, key: impl AsRef<[u8]>) -> Result<Option<Item>> {
        match &self.inner {
            Inner::Stream(handle) => handle.retrieval_one(b"gets", None, key.as_ref()).await,
            Inner::Udp(udp) => retrieval_one_cmd_udp(udp, b"gets", None, key.as_ref()).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_gat", 7, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let item = c.gat(60, b"doc_conn_gat").await?.unwrap();
    ///     assert_eq!(item.key, "doc_conn_gat");
    ///     assert_eq!(item.flags, 7);
    ///     assert_eq!(item.data_block, b"value");
    ///     assert_eq!(item.cas_unique, None);
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn gat(&self, exptime: i64, key: impl AsRef<[u8]>) -> Result<Option<Item>> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .retrieval_one(b"gat", Some(exptime), key.as_ref())
                    .await
            }
            Inner::Udp(udp) => {
                retrieval_one_cmd_udp(udp, b"gat", Some(exptime), key.as_ref()).await
            }
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_gats", 7, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let item = c.gats(60, b"doc_conn_gats").await?.unwrap();
    ///     assert_eq!(item.key, "doc_conn_gats");
    ///     assert_eq!(item.flags, 7);
    ///     assert_eq!(item.data_block, b"value");
    ///     assert!(item.cas_unique.is_some());
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn gats(&self, exptime: i64, key: impl AsRef<[u8]>) -> Result<Option<Item>> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .retrieval_one(b"gats", Some(exptime), key.as_ref())
                    .await
            }
            Inner::Udp(udp) => {
                retrieval_one_cmd_udp(udp, b"gats", Some(exptime), key.as_ref()).await
            }
        }
    }

    /// Retrieves several keys in a single `get` command.
    ///
    /// This is the multi-key form of [`Connection::get`]. It is not supported
    /// over UDP and returns [`MemcachedError::ClientConfig`] if called on a UDP
    /// connection.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, Item, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_get_multi_a", 0, 0, false, b"a").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_get_multi_b", 0, 0, false, b"b").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.get_multi(&[b"doc_get_multi_a", b"doc_get_multi_b"])
    ///             .await?,
    ///         vec![
    ///             Item {
    ///                 key: "doc_get_multi_a".to_string(),
    ///                 flags: 0,
    ///                 cas_unique: None,
    ///                 data_block: b"a".to_vec()
    ///             },
    ///             Item {
    ///                 key: "doc_get_multi_b".to_string(),
    ///                 flags: 0,
    ///                 cas_unique: None,
    ///                 data_block: b"b".to_vec()
    ///             }
    ///         ]
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn get_multi(&self, keys: &[impl AsRef<[u8]>]) -> Result<Vec<Item>> {
        let keys = keys.iter().map(|x| x.as_ref()).collect::<Vec<&[u8]>>();
        match &self.inner {
            Inner::Stream(handle) => handle.retrieval(b"get", None, &keys).await,
            Inner::Udp(_) => Err(MemcachedError::ClientConfig(
                "multi-key commands are not supported over UDP".to_owned(),
            )),
        }
    }

    /// Retrieves several keys with their CAS tokens in a single `gets` command.
    ///
    /// This is the multi-key form of [`Connection::gets`]. It is not supported
    /// over UDP and returns [`MemcachedError::ClientConfig`] if called on a UDP
    /// connection.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_gets_multi_a", 0, 0, false, b"a").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_gets_multi_b", 0, 0, false, b"b").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let items = c
    ///         .gets_multi(&[b"doc_gets_multi_a", b"doc_gets_multi_b"])
    ///         .await?;
    ///     assert_eq!(items.len(), 2);
    ///     assert_eq!(items[0].key, "doc_gets_multi_a");
    ///     assert_eq!(items[1].key, "doc_gets_multi_b");
    ///     assert_eq!(items[0].data_block, b"a");
    ///     assert_eq!(items[1].data_block, b"b");
    ///     assert!(items.iter().all(|item| item.cas_unique.is_some()));
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn gets_multi(&self, keys: &[impl AsRef<[u8]>]) -> Result<Vec<Item>> {
        let keys = keys.iter().map(|x| x.as_ref()).collect::<Vec<&[u8]>>();
        match &self.inner {
            Inner::Stream(handle) => handle.retrieval(b"gets", None, &keys).await,
            Inner::Udp(_) => Err(MemcachedError::ClientConfig(
                "multi-key commands are not supported over UDP".to_owned(),
            )),
        }
    }

    /// Retrieves several keys and updates their expiration time in a single
    /// `gat` command.
    ///
    /// This is the multi-key form of [`Connection::gat`]. It is not supported
    /// over UDP and returns [`MemcachedError::ClientConfig`] if called on a UDP
    /// connection.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, Item, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_gat_multi_a", 0, 0, false, b"a").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_gat_multi_b", 0, 0, false, b"b").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.gat_multi(60, &[b"doc_gat_multi_a", b"doc_gat_multi_b"])
    ///             .await?,
    ///         vec![
    ///             Item {
    ///                 key: "doc_gat_multi_a".to_string(),
    ///                 flags: 0,
    ///                 cas_unique: None,
    ///                 data_block: b"a".to_vec()
    ///             },
    ///             Item {
    ///                 key: "doc_gat_multi_b".to_string(),
    ///                 flags: 0,
    ///                 cas_unique: None,
    ///                 data_block: b"b".to_vec()
    ///             }
    ///         ]
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn gat_multi(&self, exptime: i64, keys: &[impl AsRef<[u8]>]) -> Result<Vec<Item>> {
        let keys = keys.iter().map(|x| x.as_ref()).collect::<Vec<&[u8]>>();
        match &self.inner {
            Inner::Stream(handle) => handle.retrieval(b"gat", Some(exptime), &keys).await,
            Inner::Udp(_) => Err(MemcachedError::ClientConfig(
                "multi-key commands are not supported over UDP".to_owned(),
            )),
        }
    }

    /// Retrieves several keys with their CAS tokens and updates their
    /// expiration time in a single `gats` command.
    ///
    /// This is the multi-key form of [`Connection::gats`]. It is not supported
    /// over UDP and returns [`MemcachedError::ClientConfig`] if called on a UDP
    /// connection.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_gats_multi_a", 0, 0, false, b"a").await?,
    ///         StorageResult::Stored
    ///     );
    ///     assert_eq!(
    ///         c.set(b"doc_gats_multi_b", 0, 0, false, b"b").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let items = c
    ///         .gats_multi(60, &[b"doc_gats_multi_a", b"doc_gats_multi_b"])
    ///         .await?;
    ///     assert_eq!(items.len(), 2);
    ///     assert_eq!(items[0].key, "doc_gats_multi_a");
    ///     assert_eq!(items[1].key, "doc_gats_multi_b");
    ///     assert_eq!(items[0].data_block, b"a");
    ///     assert_eq!(items[1].data_block, b"b");
    ///     assert!(items.iter().all(|item| item.cas_unique.is_some()));
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn gats_multi(&self, exptime: i64, keys: &[impl AsRef<[u8]>]) -> Result<Vec<Item>> {
        let keys = keys.iter().map(|x| x.as_ref()).collect::<Vec<&[u8]>>();
        match &self.inner {
            Inner::Stream(handle) => handle.retrieval(b"gats", Some(exptime), &keys).await,
            Inner::Udp(_) => Err(MemcachedError::ClientConfig(
                "multi-key commands are not supported over UDP".to_owned(),
            )),
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StatsArg, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let result = c.stats(None).await?;
    ///     assert!(result.contains_key("pid"));
    ///     assert!(result.contains_key("uptime"));
    ///     assert!(result["pid"].parse::<u32>().is_ok());
    ///     assert!(result["uptime"].parse::<u64>().is_ok());
    ///     let version = c.version().await?;
    ///     assert_eq!(result.get("version"), Some(&version));
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn stats(&self, arg: Option<StatsArg>) -> Result<HashMap<String, String>> {
        match &self.inner {
            Inner::Stream(handle) => handle.stats(arg).await,
            Inner::Udp(udp) => stats_cmd_udp(udp, arg).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, SlabsAutomoveArg, StatsArg, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert!(c.slabs_automove(SlabsAutomoveArg::Zero).await.is_ok());
    ///     let settings = c.stats(Some(StatsArg::Settings)).await?;
    ///     assert_eq!(settings.get("slab_automove").map(String::as_str), Some("0"));
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn slabs_automove(&self, arg: SlabsAutomoveArg) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .ok_with(false, |w| {
                        w.extend_from_slice(build_slabs_automove_cmd(arg));
                        Ok(())
                    })
                    .await
            }
            Inner::Udp(udp) => slabs_automove_cmd_udp(udp, arg).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, StatsArg, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.lru_crawler(LruCrawlerArg::Enable).await;
    ///     let settings = c.stats(Some(StatsArg::Settings)).await?;
    ///     assert_eq!(settings.get("lru_crawler").map(String::as_str), Some("yes"));
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn lru_crawler(&self, arg: LruCrawlerArg) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .ok_with(false, |w| {
                        w.extend_from_slice(build_lru_crawler_cmd(arg));
                        Ok(())
                    })
                    .await
            }
            Inner::Udp(udp) => lru_crawler_cmd_udp(udp, arg).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, StatsArg, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.lru_crawler(LruCrawlerArg::Enable).await;
    ///     assert!(c.lru_crawler_sleep(1_000_000).await.is_ok());
    ///     let settings = c.stats(Some(StatsArg::Settings)).await?;
    ///     assert_eq!(
    ///         settings.get("lru_crawler_sleep").map(String::as_str),
    ///         Some("1000000")
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn lru_crawler_sleep(&self, microseconds: usize) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .ok_with(false, |w| {
                        build_lru_crawler_sleep_cmd_into(w, microseconds);
                        Ok(())
                    })
                    .await
            }
            Inner::Udp(udp) => lru_crawler_sleep_cmd_udp(udp, microseconds).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, StatsArg, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.lru_crawler(LruCrawlerArg::Enable).await;
    ///     assert!(c.lru_crawler_tocrawl(1).await.is_ok());
    ///     let settings = c.stats(Some(StatsArg::Settings)).await?;
    ///     assert_eq!(
    ///         settings.get("lru_crawler_tocrawl").map(String::as_str),
    ///         Some("1")
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn lru_crawler_tocrawl(&self, arg: u32) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .ok_with(false, |w| {
                        build_lru_crawler_tocrawl_cmd_into(w, arg);
                        Ok(())
                    })
                    .await
            }
            Inner::Udp(udp) => lru_crawler_tocrawl_cmd_udp(udp, arg).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, LruCrawlerCrawlArg, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     c.lru_crawler_crawl(LruCrawlerCrawlArg::All).await?;
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn lru_crawler_crawl(&self, arg: LruCrawlerCrawlArg<'_>) -> Result<LruCrawlerResult> {
        match &self.inner {
            Inner::Stream(handle) => handle.lru_crawler(arg).await,
            Inner::Udp(udp) => lru_crawler_crawl_cmd_udp(udp, arg).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     c.slabs_reassign(1, 2).await?;
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn slabs_reassign(
        &self,
        source_class: isize,
        dest_class: isize,
    ) -> Result<SlabsReassignResult> {
        match &self.inner {
            Inner::Stream(handle) => handle.slabs_reassign(source_class, dest_class).await,
            Inner::Udp(udp) => slabs_reassign_cmd_udp(udp, source_class, dest_class).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, LruCrawlerMetadumpArg, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_metadump", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     c.lru_crawler_metadump(LruCrawlerMetadumpArg::All).await?;
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn lru_crawler_metadump(
        &self,
        arg: LruCrawlerMetadumpArg<'_>,
    ) -> Result<LruCrawlerDumpResult> {
        match &self.inner {
            Inner::Stream(handle) => handle.lru_crawler_metadump(arg).await,
            Inner::Udp(_) => Err(MemcachedError::ClientConfig(
                "this command is not supported over UDP".to_owned(),
            )),
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, LruCrawlerMgdumpArg, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_mgdump", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     c.lru_crawler_mgdump(LruCrawlerMgdumpArg::All).await?;
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn lru_crawler_mgdump(
        &self,
        arg: LruCrawlerMgdumpArg<'_>,
    ) -> Result<LruCrawlerDumpResult> {
        match &self.inner {
            Inner::Stream(handle) => handle.lru_crawler_mgdump(arg).await,
            Inner::Udp(_) => Err(MemcachedError::ClientConfig(
                "this command is not supported over UDP".to_owned(),
            )),
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert!(c.mn().await.is_ok());
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn mn(&self) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => handle.mn().await,
            Inner::Udp(udp) => mn_cmd_udp(udp).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_me", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let info = c.me(b"doc_conn_me").await?.unwrap();
    ///     assert!(info.starts_with("doc_conn_me "));
    ///     assert!(info.contains("size="));
    ///     assert_eq!(c.me(b"doc_conn_me_missing").await?, None);
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn me(&self, key: impl AsRef<[u8]>) -> Result<Option<String>> {
        match &self.inner {
            Inner::Stream(handle) => handle.me(key.as_ref()).await,
            Inner::Udp(udp) => me_cmd_udp(udp, key.as_ref()).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, WatchArg, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for (mut c1, mut c2) in [
    ///     (Connection::default().await?, Connection::default().await?),
    ///     (
    ///         Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///         Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     ),
    ///     (
    ///         Connection::tls_connect(
    ///             "localhost",
    ///             11216,
    ///             TlsConfig::with_additional_ca("sets/ca.crt")
    ///                 .with_client_identity("sets/client.crt", "sets/client.key"),
    ///         )
    ///         .await?,
    ///         Connection::tls_connect(
    ///             "localhost",
    ///             11216,
    ///             TlsConfig::with_additional_ca("sets/ca.crt")
    ///                 .with_client_identity("sets/client.crt", "sets/client.key"),
    ///         )
    ///         .await?,
    ///     ),
    /// ] {
    ///     let mut watcher = c1.watch(&[WatchArg::Mutations]).await?;
    ///     assert_eq!(
    ///         c2.set(b"doc_conn_watch", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let mut found = false;
    ///     for _ in 0..100 {
    ///         match watcher.message().await? {
    ///             Some(message) if message.contains("key=doc_conn_watch") => {
    ///                 found = true;
    ///                 break;
    ///             }
    ///             Some(_) => continue,
    ///             None => break,
    ///         }
    ///     }
    ///     assert!(found);
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn watch(self, arg: &[WatchArg]) -> Result<WatchStream> {
        match &self.inner {
            Inner::Stream(handle) => {
                let (messages, cancel) = handle.watch(build_watch_cmd(arg)).await?;
                Ok(WatchStream {
                    messages,
                    _cancel: cancel,
                })
            }
            Inner::Udp(_) => Err(MemcachedError::ClientConfig(
                "watch is not supported over UDP".to_owned(),
            )),
        }
    }

    /// Starts a new command pipeline.
    ///
    /// Commands are buffered and sent together by [`Pipeline::execute`].
    /// Builder methods validate keys and flags immediately but return `Self`,
    /// so validation errors are reported by `execute`.
    ///
    /// # Example
    ///
    /// ```
    /// # use std::assert_matches;
    /// # use mcmc_rs::{Connection, PipelineResponse};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let result = conn
    ///     .pipeline()
    ///     .get("key1")
    ///     .get("key2")
    ///     .get("key3")
    ///     .version()
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result.len(), 4);
    /// assert_eq!(result[0], PipelineResponse::OptionItem(None));
    /// assert_eq!(result[1], PipelineResponse::OptionItem(None));
    /// assert_eq!(result[2], PipelineResponse::OptionItem(None));
    /// assert_matches!(result[3], PipelineResponse::String(_));
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn pipeline(&self) -> Pipeline<'_> {
        Pipeline::new(PipelineTarget::Connection(self))
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, MgFlag, MgStatus, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_mg", 7, 0, false, b"hello").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let item = c
    ///         .mg(
    ///             b"doc_conn_mg",
    ///             &[
    ///                 MgFlag::ReturnKey,
    ///                 MgFlag::ReturnFlags,
    ///                 MgFlag::ReturnSize,
    ///                 MgFlag::ReturnTtl,
    ///                 MgFlag::ReturnValue,
    ///                 MgFlag::ReturnCas,
    ///             ],
    ///         )
    ///         .await?;
    ///     assert_eq!(item.status, MgStatus::WithBody);
    ///     assert_eq!(item.key.as_deref(), Some("doc_conn_mg"));
    ///     assert_eq!(item.flags, Some(7));
    ///     assert_eq!(item.size, Some(5));
    ///     assert_eq!(item.ttl, Some(-1));
    ///     assert_eq!(item.data_block.as_deref(), Some(&b"hello"[..]));
    ///     assert!(item.cas.is_some());
    ///     let item = c.mg(b"doc_conn_mg_missing", &[MgFlag::ReturnKey]).await?;
    ///     assert_eq!(item.status, MgStatus::NotFound);
    ///     assert_eq!(item.key.as_deref(), Some("doc_conn_mg_missing"));
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn mg(&self, key: impl AsRef<[u8]>, flags: &[MgFlag]) -> Result<MgItem> {
        match &self.inner {
            Inner::Stream(handle) => handle.mg(key.as_ref(), flags).await,
            Inner::Udp(udp) => mg_cmd_udp(udp, key.as_ref(), flags).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, MsFlag, MsMode, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.delete(b"doc_conn_ms", false).await?;
    ///     let item = c
    ///         .ms(
    ///             b"doc_conn_ms",
    ///             &[MsFlag::ReturnKey, MsFlag::ReturnSize, MsFlag::ReturnCas],
    ///             b"hello",
    ///         )
    ///         .await?;
    ///     assert_eq!(item.status, StorageResult::Stored);
    ///     assert_eq!(item.key.as_deref(), Some("doc_conn_ms"));
    ///     assert_eq!(item.size, Some(5));
    ///     assert!(item.cas.is_some());
    ///     let item = c
    ///         .ms(
    ///             b"doc_conn_ms",
    ///             &[MsFlag::Mode(MsMode::Add), MsFlag::ReturnKey],
    ///             b"again",
    ///         )
    ///         .await?;
    ///     assert_eq!(item.status, StorageResult::NotStored);
    ///     assert_eq!(c.get(b"doc_conn_ms").await?.unwrap().data_block, b"hello");
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn ms(
        &self,
        key: impl AsRef<[u8]>,
        flags: &[MsFlag],
        data_block: impl AsRef<[u8]>,
    ) -> Result<MsItem> {
        match &self.inner {
            Inner::Stream(handle) => handle.ms(key.as_ref(), flags, data_block.as_ref()).await,
            Inner::Udp(udp) => ms_cmd_udp(udp, key.as_ref(), flags, data_block.as_ref()).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, MdFlag, MdStatus, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert_eq!(
    ///         c.set(b"doc_conn_md", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let item = c.md(b"doc_conn_md", &[MdFlag::ReturnKey]).await?;
    ///     assert_eq!(item.status, MdStatus::Deleted);
    ///     assert_eq!(item.key.as_deref(), Some("doc_conn_md"));
    ///     assert_eq!(c.get(b"doc_conn_md").await?, None);
    ///     let item = c.md(b"doc_conn_md", &[MdFlag::ReturnKey]).await?;
    ///     assert_eq!(item.status, MdStatus::NotFound);
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn md(&self, key: impl AsRef<[u8]>, flags: &[MdFlag]) -> Result<MdItem> {
        match &self.inner {
            Inner::Stream(handle) => handle.md(key.as_ref(), flags).await,
            Inner::Udp(udp) => md_cmd_udp(udp, key.as_ref(), flags).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, MaFlag, MaMode, MaStatus, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let _ = c.delete(b"doc_conn_ma", false).await?;
    ///     let item = c
    ///         .ma(
    ///             b"doc_conn_ma",
    ///             &[
    ///                 MaFlag::AutoCreate(0),
    ///                 MaFlag::InitValue(5),
    ///                 MaFlag::Mode(MaMode::Incr),
    ///                 MaFlag::ReturnValue,
    ///                 MaFlag::ReturnKey,
    ///             ],
    ///         )
    ///         .await?;
    ///     assert_eq!(item.status, MaStatus::WithBody);
    ///     assert_eq!(item.number, Some(5));
    ///     assert_eq!(item.key.as_deref(), Some("doc_conn_ma"));
    ///     let item = c
    ///         .ma(
    ///             b"doc_conn_ma",
    ///             &[
    ///                 MaFlag::DeltaApply(7),
    ///                 MaFlag::Mode(MaMode::Incr),
    ///                 MaFlag::ReturnValue,
    ///                 MaFlag::ReturnKey,
    ///             ],
    ///         )
    ///         .await?;
    ///     assert_eq!(item.status, MaStatus::WithBody);
    ///     assert_eq!(item.number, Some(12));
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn ma(&self, key: impl AsRef<[u8]>, flags: &[MaFlag]) -> Result<MaItem> {
        match &self.inner {
            Inner::Stream(handle) => handle.ma(key.as_ref(), flags).await,
            Inner::Udp(udp) => ma_cmd_udp(udp, key.as_ref(), flags).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruArg, LruMode, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     c.lru(LruArg::Mode(LruMode::Flat)).await?;
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn lru(&self, arg: LruArg) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .ok_with(false, |w| {
                        build_lru_cmd_into(w, arg);
                        Ok(())
                    })
                    .await
            }
            Inner::Udp(udp) => lru_cmd_udp(udp, arg).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, VerbosityArg, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11214").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert!(c.verbosity(VerbosityArg::Off, false).await.is_ok());
    ///     assert!(c.verbosity(VerbosityArg::Off, true).await.is_ok());
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn verbosity(&self, arg: VerbosityArg, noreply: bool) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .ok_with(noreply, |w| {
                        build_verbosity_cmd_into(w, arg, noreply);
                        Ok(())
                    })
                    .await
            }
            Inner::Udp(udp) => verbosity_cmd_udp(udp, arg, noreply).await,
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::tcp_connect("127.0.0.1:11219").await?,
    ///     Connection::unix_connect("/tmp/memcached3.sock").await?,
    ///     Connection::udp_connect("127.0.0.1:0", "127.0.0.1:11220").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     assert!(c.refresh_certs().await.is_ok());
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn refresh_certs(&self) -> Result<()> {
        match &self.inner {
            Inner::Stream(handle) => {
                handle
                    .ok_with(false, |w| {
                        w.extend_from_slice(build_refresh_certs_cmd());
                        Ok(())
                    })
                    .await
            }
            Inner::Udp(udp) => refresh_certs_cmd_udp(udp).await,
        }
    }

    fn from_stream<S>(stream: S, config: &ConnectionConfig) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self {
            inner: Inner::Stream(Handle::spawn(stream, config)),
        }
    }

    /// Returns `true` once the background actor or UDP reader has stopped.
    pub(crate) fn is_closed(&self) -> bool {
        match &self.inner {
            Inner::Stream(handle) => handle.is_closed(),
            Inner::Udp(udp) => udp.closed.load(Ordering::Acquire),
        }
    }

    pub(crate) async fn execute_pipeline_batch(
        &self,
        bytes: Vec<u8>,
        expects: Vec<PipelineExpect>,
    ) -> Result<Vec<Result<PipelineResponse>>> {
        match &self.inner {
            Inner::Stream(handle) => handle.call_batch(bytes, expects).await,
            Inner::Udp(_) => Err(MemcachedError::ClientConfig(
                "pipelines are not supported over UDP".to_owned(),
            )),
        }
    }
}

pub struct WatchStream {
    messages: channel::Receiver<Option<String>>,
    /// Dropping this closes the cancel channel and stops the actor's watch loop.
    _cancel: channel::Sender<()>,
}
impl WatchStream {
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, StorageResult, WatchArg, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for (mut c1, mut c2) in [
    ///     (Connection::default().await?, Connection::default().await?),
    ///     (
    ///         Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///         Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     ),
    ///     (
    ///         Connection::tls_connect(
    ///             "localhost",
    ///             11216,
    ///             TlsConfig::with_additional_ca("sets/ca.crt")
    ///                 .with_client_identity("sets/client.crt", "sets/client.key"),
    ///         )
    ///         .await?,
    ///         Connection::tls_connect(
    ///             "localhost",
    ///             11216,
    ///             TlsConfig::with_additional_ca("sets/ca.crt")
    ///                 .with_client_identity("sets/client.crt", "sets/client.key"),
    ///         )
    ///         .await?,
    ///     ),
    /// ] {
    ///     let mut watcher = c1.watch(&[WatchArg::Mutations]).await?;
    ///     assert_eq!(
    ///         c2.set(b"doc_watch_message", 0, 0, false, b"value").await?,
    ///         StorageResult::Stored
    ///     );
    ///     let mut found = false;
    ///     for _ in 0..100 {
    ///         match watcher.message().await? {
    ///             Some(message) if message.contains("key=doc_watch_message") => {
    ///                 found = true;
    ///                 break;
    ///             }
    ///             Some(_) => continue,
    ///             None => break,
    ///         }
    ///     }
    ///     assert!(found);
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn message(&mut self) -> Result<Option<String>> {
        Ok(self.messages.recv().await.ok().flatten())
    }
}

pub(crate) fn no_servers_err() -> MemcachedError {
    MemcachedError::ClientConfig("no connections".to_owned())
}

macro_rules! impl_broadcast_selector_methods {
    (
        $(
            $name:ident($($arg:ident: $arg_ty:ty),* $(,)?) -> $ret:ty;
        )*
    ) => {
        $(
            #[doc = concat!(
                "Broadcasts [`Connection::",
                stringify!($name),
                "`] to one round-robin connection of every pool and returns one result per node."
            )]
            fn $name(
                &self,
                $($arg: $arg_ty),*
            ) -> impl Future<Output = Result<HashMap<String, Result<$ret>>>> + Send {
                async move {
                    let pools = self.pools();
                    if pools.is_empty() {
                        return Err(no_servers_err());
                    }
                    let futs: Vec<_> = pools
                        .into_iter()
                        .map(|(node, pool)| {
                            let connection = pool.get_connection();
                            async move {
                                let result = connection.$name($($arg),*).await;
                                (node, result)
                            }
                        })
                        .collect();
                    let results = futs.join().await;
                    Ok(results.into_iter().collect())
                }
            }
        )*
    };
}

/// Routes keys to node connection pools.
///
/// The crate provides [`ClientModN`], [`ClientHashRing`] and
/// [`ClientRendezvous`], each of which is a cluster client over per-node
/// [`PoolManagedConnection`] handles. Implement this trait to build a custom
/// routing strategy; [`ServerSelector::select_pool`],
/// [`ServerSelector::select_pools`] and [`ServerSelector::pools`] are
/// required so that keyed, multi-key and broadcast operations use the same
/// mapping.
pub trait ServerSelector: Send + Sync {
    /// Returns the pool responsible for `key`.
    fn select_pool(&self, key: &[u8]) -> Result<&PoolManagedConnection>;

    /// Groups `keys` by their target pool.
    ///
    /// Each returned pair contains a pool and the keys routed to it. Pools
    /// without matching keys may be omitted. Multi-key methods use this to
    /// issue one command per node.
    fn select_pools<'a>(
        &self,
        keys: &'a [&'a [u8]],
    ) -> Result<Vec<(&PoolManagedConnection, Vec<&'a [u8]>)>>;

    /// Returns every named pool for broadcast commands.
    fn pools(&self) -> Vec<(String, &PoolManagedConnection)>;

    fn pipeline(&self) -> ClusterPipeline<'_, Self> {
        ClusterPipeline::new(self)
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?]);
    /// assert_eq!(
    ///     client.set(b"doc_selector_get", 0, 0, false, b"value").await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.get(b"doc_selector_get").await?.unwrap().data_block,
    ///     b"value"
    /// );
    /// assert_eq!(client.get(b"doc_selector_get_missing").await?, None);
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn get(
        &self,
        key: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<Option<Item>>> + Send {
        async move { self.select_pool(key.as_ref())?.get(key).await }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// assert_eq!(
    ///     client.set(b"doc_modn_gets", 0, 0, false, b"value").await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// let item = client.gets(b"doc_modn_gets").await?.unwrap();
    /// assert_eq!(item.key, "doc_modn_gets");
    /// assert_eq!(item.data_block, b"value");
    /// assert!(item.cas_unique.is_some());
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn gets(
        &self,
        key: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<Option<Item>>> + Send {
        async move { self.select_pool(key.as_ref())?.gets(key).await }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// assert_eq!(
    ///     client.set(b"doc_modn_gat", 7, 0, false, b"value").await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// let item = client.gat(60, b"doc_modn_gat").await?.unwrap();
    /// assert_eq!(item.key, "doc_modn_gat");
    /// assert_eq!(item.flags, 7);
    /// assert_eq!(item.data_block, b"value");
    /// assert_eq!(item.cas_unique, None);
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn gat(
        &self,
        exptime: i64,
        key: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<Option<Item>>> + Send {
        async move { self.select_pool(key.as_ref())?.gat(exptime, key).await }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// assert_eq!(
    ///     client.set(b"doc_modn_gats", 7, 0, false, b"value").await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// let item = client.gats(60, b"doc_modn_gats").await?.unwrap();
    /// assert_eq!(item.key, "doc_modn_gats");
    /// assert_eq!(item.flags, 7);
    /// assert_eq!(item.data_block, b"value");
    /// assert!(item.cas_unique.is_some());
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn gats(
        &self,
        exptime: i64,
        key: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<Option<Item>>> + Send {
        async move { self.select_pool(key.as_ref())?.gats(exptime, key).await }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?]);
    /// assert_eq!(
    ///     client.set(b"doc_selector_set", 7, 0, false, b"value").await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.set(b"doc_selector_set_noreply", 7, 0, true, b"value").await?,
    ///     StorageResult::NoReply
    /// );
    /// let item = client.get(b"doc_selector_set").await?.unwrap();
    /// assert_eq!(item.flags, 7);
    /// assert_eq!(item.data_block, b"value");
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn set(
        &self,
        key: impl AsRef<[u8]> + Send,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<StorageResult>> + Send {
        async move {
            self.select_pool(key.as_ref())?
                .set(key, flags, exptime, noreply, data_block)
                .await
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// let _ = client.delete(b"doc_modn_add", false).await?;
    /// assert_eq!(
    ///     client.add(b"doc_modn_add", 0, 0, false, b"first").await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.add(b"doc_modn_add", 0, 0, false, b"second").await?,
    ///     mcmc_rs::StorageResult::NotStored
    /// );
    /// assert_eq!(
    ///     client.get(b"doc_modn_add").await?.unwrap().data_block,
    ///     b"first"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn add(
        &self,
        key: impl AsRef<[u8]> + Send,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<StorageResult>> + Send {
        async move {
            self.select_pool(key.as_ref())?
                .add(key, flags, exptime, noreply, data_block)
                .await
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// let _ = client.delete(b"doc_modn_replace", false).await?;
    /// assert_eq!(
    ///     client
    ///         .replace(b"doc_modn_replace", 0, 0, false, b"value")
    ///         .await?,
    ///     mcmc_rs::StorageResult::NotStored
    /// );
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_modn_replace", 0, 0, false, b"first")
    ///         .await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client
    ///         .replace(b"doc_modn_replace", 0, 0, false, b"second")
    ///         .await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.get(b"doc_modn_replace").await?.unwrap().data_block,
    ///     b"second"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn replace(
        &self,
        key: impl AsRef<[u8]> + Send,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<StorageResult>> + Send {
        async move {
            self.select_pool(key.as_ref())?
                .replace(key, flags, exptime, noreply, data_block)
                .await
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// let _ = client.delete(b"doc_modn_append", false).await?;
    /// assert_eq!(
    ///     client
    ///         .append(b"doc_modn_append", 0, 0, false, b"-tail")
    ///         .await?,
    ///     mcmc_rs::StorageResult::NotStored
    /// );
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_modn_append", 0, 0, false, b"base")
    ///         .await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client
    ///         .append(b"doc_modn_append", 0, 0, false, b"-tail")
    ///         .await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.get(b"doc_modn_append").await?.unwrap().data_block,
    ///     b"base-tail"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn append(
        &self,
        key: impl AsRef<[u8]> + Send,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<StorageResult>> + Send {
        async move {
            self.select_pool(key.as_ref())?
                .append(key, flags, exptime, noreply, data_block)
                .await
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// let _ = client.delete(b"doc_modn_prepend", false).await?;
    /// assert_eq!(
    ///     client
    ///         .prepend(b"doc_modn_prepend", 0, 0, false, b"head-")
    ///         .await?,
    ///     mcmc_rs::StorageResult::NotStored
    /// );
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_modn_prepend", 0, 0, false, b"base")
    ///         .await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client
    ///         .prepend(b"doc_modn_prepend", 0, 0, false, b"head-")
    ///         .await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.get(b"doc_modn_prepend").await?.unwrap().data_block,
    ///     b"head-base"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn prepend(
        &self,
        key: impl AsRef<[u8]> + Send,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<StorageResult>> + Send {
        async move {
            self.select_pool(key.as_ref())?
                .prepend(key, flags, exptime, noreply, data_block)
                .await
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?]);
    /// client.set(b"doc_selector_cas", 0, 0, false, b"base").await?;
    /// let cas = client
    ///     .gets(b"doc_selector_cas")
    ///     .await?
    ///     .unwrap()
    ///     .cas_unique
    ///     .unwrap();
    /// assert_eq!(
    ///     client
    ///         .cas(b"doc_selector_cas", 0, 0, cas, false, b"new")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client
    ///         .cas(b"doc_selector_cas", 0, 0, cas, false, b"stale")
    ///         .await?,
    ///     StorageResult::Exists
    /// );
    /// assert_eq!(
    ///     client.get(b"doc_selector_cas").await?.unwrap().data_block,
    ///     b"new"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn cas(
        &self,
        key: impl AsRef<[u8]> + Send,
        flags: u32,
        exptime: i64,
        cas_unique: u64,
        noreply: bool,
        data_block: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<StorageResult>> + Send {
        async move {
            self.select_pool(key.as_ref())?
                .cas(key, flags, exptime, cas_unique, noreply, data_block)
                .await
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, DeleteResult, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_modn_delete", 0, 0, false, b"value")
    ///         .await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.delete(b"doc_modn_delete", false).await?,
    ///     mcmc_rs::DeleteResult::Deleted
    /// );
    /// assert_eq!(
    ///     client.delete(b"doc_modn_delete", false).await?,
    ///     mcmc_rs::DeleteResult::NotFound
    /// );
    /// assert_eq!(
    ///     client.delete(b"doc_modn_delete", true).await?,
    ///     mcmc_rs::DeleteResult::NoReply
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn delete(
        &self,
        key: impl AsRef<[u8]> + Send,
        noreply: bool,
    ) -> impl Future<Output = Result<DeleteResult>> + Send {
        async move { self.select_pool(key.as_ref())?.delete(key, noreply).await }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// let _ = client.delete(b"doc_modn_incr", false).await?;
    /// assert_eq!(
    ///     client.incr(b"doc_modn_incr", 1, false).await?,
    ///     mcmc_rs::IncrDecrResult::NotFound
    /// );
    /// assert_eq!(
    ///     client.set(b"doc_modn_incr", 0, 0, false, b"10").await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.incr(b"doc_modn_incr", 5, false).await?,
    ///     mcmc_rs::IncrDecrResult::Value(15)
    /// );
    /// assert_eq!(
    ///     client.incr(b"doc_modn_incr", 1, true).await?,
    ///     mcmc_rs::IncrDecrResult::NoReply
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn incr(
        &self,
        key: impl AsRef<[u8]> + Send,
        value: u64,
        noreply: bool,
    ) -> impl Future<Output = Result<IncrDecrResult>> + Send {
        async move {
            self.select_pool(key.as_ref())?
                .incr(key, value, noreply)
                .await
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// let _ = client.delete(b"doc_modn_decr", false).await?;
    /// assert_eq!(
    ///     client.decr(b"doc_modn_decr", 1, false).await?,
    ///     mcmc_rs::IncrDecrResult::NotFound
    /// );
    /// assert_eq!(
    ///     client.set(b"doc_modn_decr", 0, 0, false, b"10").await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.decr(b"doc_modn_decr", 5, false).await?,
    ///     mcmc_rs::IncrDecrResult::Value(5)
    /// );
    /// assert_eq!(
    ///     client.decr(b"doc_modn_decr", 1, true).await?,
    ///     mcmc_rs::IncrDecrResult::NoReply
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn decr(
        &self,
        key: impl AsRef<[u8]> + Send,
        value: u64,
        noreply: bool,
    ) -> impl Future<Output = Result<IncrDecrResult>> + Send {
        async move {
            self.select_pool(key.as_ref())?
                .decr(key, value, noreply)
                .await
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, TouchResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// assert_eq!(
    ///     client.touch(b"doc_modn_touch_missing", 60, false).await?,
    ///     mcmc_rs::TouchResult::NotFound
    /// );
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_modn_touch", 0, 0, false, b"value")
    ///         .await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.touch(b"doc_modn_touch", 60, false).await?,
    ///     mcmc_rs::TouchResult::Touched
    /// );
    /// assert_eq!(
    ///     client.touch(b"doc_modn_touch", 60, true).await?,
    ///     mcmc_rs::TouchResult::NoReply
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn touch(
        &self,
        key: impl AsRef<[u8]> + Send,
        exptime: i64,
        noreply: bool,
    ) -> impl Future<Output = Result<TouchResult>> + Send {
        async move {
            self.select_pool(key.as_ref())?
                .touch(key, exptime, noreply)
                .await
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// assert_eq!(
    ///     client.set(b"doc_modn_me", 0, 0, false, b"value").await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// let info = client.me(b"doc_modn_me").await?.unwrap();
    /// assert!(info.starts_with("doc_modn_me "));
    /// assert!(info.contains("size="));
    /// assert_eq!(client.me(b"doc_modn_me_missing").await?, None);
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn me(
        &self,
        key: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<Option<String>>> + Send {
        async move { self.select_pool(key.as_ref())?.me(key).await }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, MgFlag, MgStatus, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?]);
    /// client.set(b"doc_selector_mg", 7, 0, false, b"hello").await?;
    /// let item = client
    ///     .mg(
    ///         b"doc_selector_mg",
    ///         &[MgFlag::ReturnKey, MgFlag::ReturnFlags, MgFlag::ReturnValue],
    ///     )
    ///     .await?;
    /// assert_eq!(item.status, MgStatus::WithBody);
    /// assert_eq!(item.key.as_deref(), Some("doc_selector_mg"));
    /// assert_eq!(item.flags, Some(7));
    /// assert_eq!(item.data_block.as_deref(), Some(&b"hello"[..]));
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn mg(
        &self,
        key: impl AsRef<[u8]> + Send,
        flags: &[MgFlag],
    ) -> impl Future<Output = Result<MgItem>> + Send {
        async move { self.select_pool(key.as_ref())?.mg(key, flags).await }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, MsFlag, MsMode, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// let _ = client.delete(b"doc_modn_ms", false).await?;
    /// let item = client
    ///     .ms(
    ///         b"doc_modn_ms",
    ///         &[MsFlag::ReturnKey, MsFlag::ReturnSize, MsFlag::ReturnCas],
    ///         b"hello",
    ///     )
    ///     .await?;
    /// assert_eq!(item.status, mcmc_rs::StorageResult::Stored);
    /// assert_eq!(item.key.as_deref(), Some("doc_modn_ms"));
    /// assert_eq!(item.size, Some(5));
    /// assert!(item.cas.is_some());
    /// let item = client
    ///     .ms(
    ///         b"doc_modn_ms",
    ///         &[MsFlag::Mode(MsMode::Add), MsFlag::ReturnKey],
    ///         b"again",
    ///     )
    ///     .await?;
    /// assert_eq!(item.status, mcmc_rs::StorageResult::NotStored);
    /// assert_eq!(
    ///     client.get(b"doc_modn_ms").await?.unwrap().data_block,
    ///     b"hello"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn ms(
        &self,
        key: impl AsRef<[u8]> + Send,
        flags: &[MsFlag],
        data_block: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<MsItem>> + Send {
        async move {
            self.select_pool(key.as_ref())?
                .ms(key, flags, data_block)
                .await
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, MdFlag, MdStatus, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// assert_eq!(
    ///     client.set(b"doc_modn_md", 0, 0, false, b"value").await?,
    ///     mcmc_rs::StorageResult::Stored
    /// );
    /// let item = client.md(b"doc_modn_md", &[MdFlag::ReturnKey]).await?;
    /// assert_eq!(item.status, mcmc_rs::MdStatus::Deleted);
    /// assert_eq!(item.key.as_deref(), Some("doc_modn_md"));
    /// assert_eq!(client.get(b"doc_modn_md").await?, None);
    /// let item = client.md(b"doc_modn_md", &[MdFlag::ReturnKey]).await?;
    /// assert_eq!(item.status, mcmc_rs::MdStatus::NotFound);
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn md(
        &self,
        key: impl AsRef<[u8]> + Send,
        flags: &[MdFlag],
    ) -> impl Future<Output = Result<MdItem>> + Send {
        async move { self.select_pool(key.as_ref())?.md(key, flags).await }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, MaFlag, MaMode, MaStatus, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// let _ = client.delete(b"doc_modn_ma", false).await?;
    /// let item = client
    ///     .ma(
    ///         b"doc_modn_ma",
    ///         &[
    ///             MaFlag::AutoCreate(0),
    ///             MaFlag::InitValue(5),
    ///             MaFlag::Mode(MaMode::Incr),
    ///             MaFlag::ReturnValue,
    ///             MaFlag::ReturnKey,
    ///         ],
    ///     )
    ///     .await?;
    /// assert_eq!(item.status, mcmc_rs::MaStatus::WithBody);
    /// assert_eq!(item.number, Some(5));
    /// assert_eq!(item.key.as_deref(), Some("doc_modn_ma"));
    /// let item = client
    ///     .ma(
    ///         b"doc_modn_ma",
    ///         &[
    ///             MaFlag::DeltaApply(7),
    ///             MaFlag::Mode(MaMode::Incr),
    ///             MaFlag::ReturnValue,
    ///             MaFlag::ReturnKey,
    ///         ],
    ///     )
    ///     .await?;
    /// assert_eq!(item.status, mcmc_rs::MaStatus::WithBody);
    /// assert_eq!(item.number, Some(12));
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn ma(
        &self,
        key: impl AsRef<[u8]> + Send,
        flags: &[MaFlag],
    ) -> impl Future<Output = Result<MaItem>> + Send {
        async move { self.select_pool(key.as_ref())?.ma(key, flags).await }
    }

    /// Retrieves several keys, grouping them by server.
    ///
    /// One `get` command is sent to each server that owns at least one of the
    /// keys, and the results are merged. The returned order is not guaranteed
    /// to match the input order. An empty key slice returns an empty vector.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_selector_get_multi_a", 0, 0, false, b"a").await?;
    /// client.set(b"doc_selector_get_multi_b", 0, 0, false, b"b").await?;
    /// let mut items = client
    ///     .get_multi(&[b"doc_selector_get_multi_a", b"doc_selector_get_multi_b"])
    ///     .await?;
    /// items.sort_by(|a, b| a.key.cmp(&b.key));
    /// assert_eq!(items.len(), 2);
    /// assert_eq!(items[0].data_block, b"a");
    /// assert_eq!(items[1].data_block, b"b");
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn get_multi(
        &self,
        keys: &[impl AsRef<[u8]> + Sync],
    ) -> impl Future<Output = Result<Vec<Item>>> + Send {
        async move {
            if keys.is_empty() {
                return Ok(Vec::new());
            }
            let key_refs: Vec<&[u8]> = keys.iter().map(AsRef::as_ref).collect();
            let groups = self.select_pools(&key_refs)?;
            let futs: Vec<_> = groups
                .into_iter()
                .map(|(conn, shard_keys)| async move { conn.get_multi(&shard_keys).await })
                .collect();
            let chunks = futs.try_join().await?;
            Ok(chunks.into_iter().flatten().collect())
        }
    }

    /// Retrieves several keys together with their CAS tokens, grouping them by
    /// server.
    ///
    /// This is the multi-key form of [`PoolManagedConnection::gets`]. The returned order
    /// is not guaranteed to match the input order, and an empty key slice
    /// returns an empty vector.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_selector_gets_multi_a", 0, 0, false, b"a").await?;
    /// client.set(b"doc_selector_gets_multi_b", 0, 0, false, b"b").await?;
    /// let mut items = client
    ///     .gets_multi(&[b"doc_selector_gets_multi_a", b"doc_selector_gets_multi_b"])
    ///     .await?;
    /// items.sort_by(|a, b| a.key.cmp(&b.key));
    /// assert_eq!(items.len(), 2);
    /// assert_eq!(items[0].data_block, b"a");
    /// assert_eq!(items[1].data_block, b"b");
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn gets_multi(
        &self,
        keys: &[impl AsRef<[u8]> + Sync],
    ) -> impl Future<Output = Result<Vec<Item>>> + Send {
        async move {
            if keys.is_empty() {
                return Ok(Vec::new());
            }
            let key_refs: Vec<&[u8]> = keys.iter().map(AsRef::as_ref).collect();
            let groups = self.select_pools(&key_refs)?;
            let futs: Vec<_> = groups
                .into_iter()
                .map(|(conn, shard_keys)| async move { conn.gets_multi(&shard_keys).await })
                .collect();
            let chunks = futs.try_join().await?;
            Ok(chunks.into_iter().flatten().collect())
        }
    }

    /// Retrieves several keys and updates their expiration time, grouping them
    /// by server.
    ///
    /// This is the multi-key form of [`PoolManagedConnection::gat`]. The returned order is
    /// not guaranteed to match the input order, and an empty key slice returns
    /// an empty vector.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_selector_gat_multi_a", 0, 0, false, b"a").await?;
    /// client.set(b"doc_selector_gat_multi_b", 0, 0, false, b"b").await?;
    /// let mut items = client
    ///     .gat_multi(0, &[b"doc_selector_gat_multi_a", b"doc_selector_gat_multi_b"])
    ///     .await?;
    /// items.sort_by(|a, b| a.key.cmp(&b.key));
    /// assert_eq!(items.len(), 2);
    /// assert_eq!(items[0].data_block, b"a");
    /// assert_eq!(items[1].data_block, b"b");
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn gat_multi(
        &self,
        exptime: i64,
        keys: &[impl AsRef<[u8]> + Sync],
    ) -> impl Future<Output = Result<Vec<Item>>> + Send {
        async move {
            if keys.is_empty() {
                return Ok(Vec::new());
            }
            let key_refs: Vec<&[u8]> = keys.iter().map(AsRef::as_ref).collect();
            let groups = self.select_pools(&key_refs)?;
            let futs: Vec<_> = groups
                .into_iter()
                .map(|(conn, shard_keys)| async move { conn.gat_multi(exptime, &shard_keys).await })
                .collect();
            let chunks = futs.try_join().await?;
            Ok(chunks.into_iter().flatten().collect())
        }
    }

    /// Retrieves several keys with their CAS tokens and updates their
    /// expiration time, grouping them by server.
    ///
    /// This is the multi-key form of [`PoolManagedConnection::gats`]. The returned order
    /// is not guaranteed to match the input order, and an empty key slice
    /// returns an empty vector.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_selector_gats_multi_a", 0, 0, false, b"a").await?;
    /// client.set(b"doc_selector_gats_multi_b", 0, 0, false, b"b").await?;
    /// let mut items = client
    ///     .gats_multi(0, &[b"doc_selector_gats_multi_a", b"doc_selector_gats_multi_b"])
    ///     .await?;
    /// items.sort_by(|a, b| a.key.cmp(&b.key));
    /// assert_eq!(items.len(), 2);
    /// assert_eq!(items[0].data_block, b"a");
    /// assert_eq!(items[1].data_block, b"b");
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    fn gats_multi(
        &self,
        exptime: i64,
        keys: &[impl AsRef<[u8]> + Sync],
    ) -> impl Future<Output = Result<Vec<Item>>> + Send {
        async move {
            if keys.is_empty() {
                return Ok(Vec::new());
            }
            let key_refs: Vec<&[u8]> = keys.iter().map(AsRef::as_ref).collect();
            let groups = self.select_pools(&key_refs)?;
            let futs: Vec<_> = groups
                .into_iter()
                .map(
                    |(conn, shard_keys)| async move { conn.gats_multi(exptime, &shard_keys).await },
                )
                .collect();
            let chunks = futs.try_join().await?;
            Ok(chunks.into_iter().flatten().collect())
        }
    }

    impl_broadcast_selector_methods! {
        version() -> String;
        cache_memlimit(limit: usize, noreply: bool) -> ();
        flush_all(exptime: Option<i64>, noreply: bool) -> ();
        stats(arg: Option<StatsArg>) -> HashMap<String, String>;
        slabs_automove(arg: SlabsAutomoveArg) -> ();
        lru_crawler(arg: LruCrawlerArg) -> ();
        lru_crawler_sleep(microseconds: usize) -> ();
        lru_crawler_tocrawl(arg: u32) -> ();
        lru_crawler_crawl(arg: LruCrawlerCrawlArg<'_>) -> LruCrawlerResult;
        slabs_reassign(source_class: isize, dest_class: isize) -> SlabsReassignResult;
        lru_crawler_metadump(arg: LruCrawlerMetadumpArg<'_>) -> LruCrawlerDumpResult;
        lru_crawler_mgdump(arg: LruCrawlerMgdumpArg<'_>) -> LruCrawlerDumpResult;
        mn() -> ();
        lru(arg: LruArg) -> ();
        verbosity(arg: VerbosityArg, noreply: bool) -> ();
        refresh_certs() -> ();
    }

    /// Broadcasts [`PoolManagedConnection::auth`] to one round-robin connection of every
    /// pool.
    fn auth(
        &self,
        username: impl AsRef<[u8]> + Send,
        password: impl AsRef<[u8]> + Send,
    ) -> impl Future<Output = Result<HashMap<String, Result<()>>>> + Send {
        async move {
            let pools = self.pools();
            if pools.is_empty() {
                return Err(no_servers_err());
            }
            let username = username.as_ref();
            let password = password.as_ref();
            let futs: Vec<_> = pools
                .into_iter()
                .map(|(node, pool)| {
                    let connection = pool.get_connection();
                    async move {
                        let result = connection.auth(username, password).await;
                        (node, result)
                    }
                })
                .collect();
            let results = futs.join().await;
            Ok(results.into_iter().collect())
        }
    }
}

/// Distributes keys across connection pools with modulo hashing.
///
/// The target pool is `hasher.hash_one(key) % N`, where the hasher is
/// `rapidhash` with a fixed seed by default or any [`std::hash::BuildHasher`]
/// supplied by the caller. Because the bucket is the remainder of the hash,
/// adding or removing a pool remaps most keys unless `N` stays the same.
///
/// Broadcast commands return results keyed by the pool's stringified index
/// (`"0"`, `"1"`, ...).
///
/// Use [`ClientModN::new`], [`ClientModN::with_seed`] or
/// [`ClientModN::with_hasher`] to build one.
pub struct ClientModN<S = SeedableState<'static>> {
    pools: Vec<PoolManagedConnection>,
    hasher: S,
}

impl ClientModN {
    /// Creates a modulo client using `rapidhash` with a fixed default seed.
    ///
    /// An empty pool list is allowed. Routing a key through an empty client
    /// returns [`MemcachedError::ClientConfig`].
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::new(vec![
    ///     PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///     PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    /// ]);
    /// assert_eq!(client.len(), 2);
    /// assert_eq!(
    ///     client.set(b"doc_modn_new", 0, 0, false, b"value").await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.get(b"doc_modn_new").await?.unwrap().data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn new(pools: Vec<PoolManagedConnection>) -> Self {
        Self::with_hasher(pools, SeedableState::fixed())
    }

    /// Creates a modulo client using `rapidhash` with a custom `seed`.
    ///
    /// Sharing the seed across application replicas keeps key routing identical
    /// between them. This is useful when cache keys are derived from untrusted
    /// input.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientModN::with_seed(
    ///     vec![
    ///         PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///         PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    ///     ],
    ///     42,
    /// );
    /// assert_eq!(
    ///     client.set(b"doc_modn_with_seed", 0, 0, false, b"value").await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.get(b"doc_modn_with_seed").await?.unwrap().data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn with_seed(pools: Vec<PoolManagedConnection>, seed: u64) -> Self {
        Self::with_hasher(pools, SeedableState::new(seed))
    }
}

impl<S: BuildHasher> ClientModN<S> {
    /// Creates a modulo client with a custom [`BuildHasher`].
    ///
    /// # Example
    ///
    /// ```
    /// # use std::collections::hash_map::DefaultHasher;
    /// # use std::hash::BuildHasherDefault;
    /// # use mcmc_rs::{ClientModN, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let hasher = BuildHasherDefault::<DefaultHasher>::default();
    /// let client = ClientModN::with_hasher(
    ///     vec![
    ///         PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?,
    ///         PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?,
    ///     ],
    ///     hasher,
    /// );
    /// assert_eq!(
    ///     client.set(b"doc_modn_with_hasher", 0, 0, false, b"value").await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client
    ///         .get(b"doc_modn_with_hasher")
    ///         .await?
    ///         .unwrap()
    ///         .data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn with_hasher(pools: Vec<PoolManagedConnection>, hasher: S) -> Self {
        Self { pools, hasher }
    }

    pub fn len(&self) -> usize {
        self.pools.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pools.is_empty()
    }
}

impl<S: BuildHasher + Send + Sync> ServerSelector for ClientModN<S> {
    fn select_pool(&self, key: &[u8]) -> Result<&PoolManagedConnection> {
        if self.pools.is_empty() {
            return Err(no_servers_err());
        }
        let index = (self.hasher.hash_one(key) as usize) % self.pools.len();
        Ok(&self.pools[index])
    }

    fn select_pools<'a>(
        &self,
        keys: &'a [&'a [u8]],
    ) -> Result<Vec<(&PoolManagedConnection, Vec<&'a [u8]>)>> {
        if self.pools.is_empty() {
            return Err(no_servers_err());
        }
        let mut grouped: HashMap<usize, Vec<&'a [u8]>> = HashMap::new();
        for &key in keys {
            let index = (self.hasher.hash_one(key) as usize) % self.pools.len();
            grouped.entry(index).or_default().push(key);
        }
        Ok(self
            .pools
            .iter()
            .enumerate()
            .filter_map(|(i, conn)| grouped.remove(&i).map(|shard_keys| (conn, shard_keys)))
            .collect())
    }
    fn pools(&self) -> Vec<(String, &PoolManagedConnection)> {
        self.pools
            .iter()
            .enumerate()
            .map(|(index, pool)| (index.to_string(), pool))
            .collect()
    }
}

pub(crate) const DEFAULT_WEIGHT: usize = 160;

#[derive(Hash, PartialEq, Eq, Clone)]
pub(crate) struct VNode(pub(crate) String, pub(crate) usize);

/// Distributes keys across connection pools with a consistent hash ring.
///
/// Every server is represented by `weight` virtual nodes on the ring. The
/// default weight is 160, so adding or removing a server remaps
/// only the keys that belong to that server. Keys are hashed with `rapidhash`
/// and a fixed seed by default; a custom seed or any [`std::hash::BuildHasher`]
/// can be supplied instead.
///
/// Use [`ClientHashRing::new`], [`ClientHashRing::with_seed`],
/// [`ClientHashRing::with_weights`], [`ClientHashRing::with_hasher`] or
/// [`ClientHashRing::with_weights_and_hasher`] to build one.
pub struct ClientHashRing<S = SeedableState<'static>> {
    pools: HashMap<String, PoolManagedConnection>,
    weights: HashMap<String, usize>,
    ring: HashRing<VNode, S>,
}

impl Default for ClientHashRing {
    /// Creates an empty hash ring.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::ClientHashRing;
    /// let client = ClientHashRing::default();
    /// assert!(client.is_empty());
    /// assert_eq!(client.len(), 0);
    /// ```
    fn default() -> Self {
        Self::new(std::iter::empty::<(String, PoolManagedConnection)>())
    }
}

impl ClientHashRing {
    /// Creates a consistent hash ring using `rapidhash` with a fixed default
    /// seed and the default weight for every server.
    ///
    /// An empty node list is allowed. Routing a key through an empty ring
    /// returns [`MemcachedError::ClientConfig`].
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// assert_eq!(client.len(), 2);
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_hash_ring_new", 0, 0, false, b"value")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.get(b"doc_hash_ring_new").await?.unwrap().data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn new<I, K>(nodes: I) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection)>,
        K: Into<String>,
    {
        Self::with_hasher(nodes, SeedableState::fixed())
    }

    /// Creates a consistent hash ring using `rapidhash` with a custom `seed`
    /// and the default weight for every server.
    ///
    /// Sharing the seed across application replicas keeps key routing identical
    /// between them.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::with_seed(
    ///     [
    ///         ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///         ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    ///     ],
    ///     42,
    /// );
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_hash_ring_with_seed", 0, 0, false, b"value")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client
    ///         .get(b"doc_hash_ring_with_seed")
    ///         .await?
    ///         .unwrap()
    ///         .data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn with_seed<I, K>(nodes: I, seed: u64) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection)>,
        K: Into<String>,
    {
        Self::with_hasher(nodes, SeedableState::new(seed))
    }

    /// Creates a consistent hash ring with explicit per-node weights using
    /// `rapidhash` and a fixed default seed.
    ///
    /// A larger weight places more virtual nodes on the ring and therefore
    /// receives a larger share of the keys. Weights must be greater than zero.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::with_weights([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?, 100),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?, 200),
    /// ]);
    /// assert_eq!(client.len(), 2);
    /// let node = client.server_for_key(b"doc_hash_ring_with_weights").unwrap();
    /// assert!(node == "node1" || node == "node2");
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn with_weights<I, K>(nodes: I) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection, usize)>,
        K: Into<String>,
    {
        Self::with_weights_and_hasher(nodes, SeedableState::fixed())
    }
}

impl<S: BuildHasher> ClientHashRing<S> {
    /// Creates a consistent hash ring with a custom [`BuildHasher`] and the
    /// default weight for every server.
    ///
    /// # Example
    ///
    /// ```
    /// # use std::collections::hash_map::DefaultHasher;
    /// # use std::hash::BuildHasherDefault;
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let hasher = BuildHasherDefault::<DefaultHasher>::default();
    /// let client = ClientHashRing::with_hasher(
    ///     [
    ///         ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///         ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    ///     ],
    ///     hasher,
    /// );
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_hash_ring_with_hasher", 0, 0, false, b"value")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client
    ///         .get(b"doc_hash_ring_with_hasher")
    ///         .await?
    ///         .unwrap()
    ///         .data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn with_hasher<I, K>(nodes: I, hasher: S) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection)>,
        K: Into<String>,
    {
        Self::with_weights_and_hasher(
            nodes.into_iter().map(|(k, c)| (k, c, DEFAULT_WEIGHT)),
            hasher,
        )
    }

    /// Creates a consistent hash ring with explicit per-node weights and a
    /// custom [`BuildHasher`].
    ///
    /// Weights must be greater than zero.
    ///
    /// # Example
    ///
    /// ```
    /// # use std::collections::hash_map::DefaultHasher;
    /// # use std::hash::BuildHasherDefault;
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let hasher = BuildHasherDefault::<DefaultHasher>::default();
    /// let client = ClientHashRing::with_weights_and_hasher(
    ///     [
    ///         ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?, 100),
    ///         ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?, 200),
    ///     ],
    ///     hasher,
    /// );
    /// assert_eq!(client.len(), 2);
    /// assert!(client.server_for_key(b"doc_hash_ring_weights_hasher").is_some());
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn with_weights_and_hasher<I, K>(nodes: I, hasher: S) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection, usize)>,
        K: Into<String>,
    {
        let mut this = Self {
            pools: HashMap::new(),
            weights: HashMap::new(),
            ring: HashRing::with_hasher(hasher),
        };
        for (name, conn, weight) in nodes {
            this.add_server_with_weight(name, conn, weight);
        }
        this
    }

    pub fn add_server(
        &mut self,
        name: impl Into<String>,
        conn: PoolManagedConnection,
    ) -> Option<PoolManagedConnection> {
        let name = name.into();
        let weight = self.weights.get(&name).copied().unwrap_or(DEFAULT_WEIGHT);
        self.add_server_with_weight(name, conn, weight)
    }

    pub fn add_server_with_weight(
        &mut self,
        name: impl Into<String>,
        conn: PoolManagedConnection,
        weight: usize,
    ) -> Option<PoolManagedConnection> {
        assert!(weight > 0, "weight must be greater than 0");
        let name = name.into();
        let prev = self.pools.insert(name.clone(), conn);
        match self.weights.insert(name.clone(), weight) {
            Some(old_weight) if old_weight != weight => {
                for i in 0..old_weight {
                    self.ring.remove(&VNode(name.clone(), i));
                }
                for i in 0..weight {
                    self.ring.add(VNode(name.clone(), i));
                }
            }
            None => {
                for i in 0..weight {
                    self.ring.add(VNode(name.clone(), i));
                }
            }
            Some(_) => {}
        }
        prev
    }

    pub fn remove_server(&mut self, name: &str) -> Option<PoolManagedConnection> {
        let conn = self.pools.remove(name)?;
        if let Some(weight) = self.weights.remove(name) {
            for i in 0..weight {
                self.ring.remove(&VNode(name.to_owned(), i));
            }
        }
        Some(conn)
    }

    pub fn len(&self) -> usize {
        self.pools.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pools.is_empty()
    }

    pub fn contains_server(&self, name: &str) -> bool {
        self.pools.contains_key(name)
    }

    pub fn servers(&self) -> impl Iterator<Item = &str> {
        self.pools.keys().map(String::as_str)
    }

    pub fn server_for_key(&self, key: &[u8]) -> Option<&str> {
        self.ring.get(&key).map(|vnode| vnode.0.as_str())
    }

    /// Returns the pool registered under `node`.
    pub fn pool(&self, node: &str) -> Option<&PoolManagedConnection> {
        self.pools.get(node)
    }
}

impl<S: BuildHasher + Send + Sync> ServerSelector for ClientHashRing<S> {
    fn select_pool(&self, key: &[u8]) -> Result<&PoolManagedConnection> {
        let node = self.ring.get(&key).ok_or_else(no_servers_err)?;
        self.pools.get(&node.0).ok_or_else(no_servers_err)
    }

    fn select_pools<'a>(
        &self,
        keys: &'a [&'a [u8]],
    ) -> Result<Vec<(&PoolManagedConnection, Vec<&'a [u8]>)>> {
        if self.pools.is_empty() {
            return Err(no_servers_err());
        }
        let mut grouped: HashMap<&str, Vec<&'a [u8]>> = HashMap::new();
        for &key in keys {
            let node = self.ring.get(&key).ok_or_else(no_servers_err)?;
            grouped.entry(node.0.as_str()).or_default().push(key);
        }
        Ok(self
            .pools
            .iter()
            .filter_map(|(name, conn)| {
                grouped
                    .remove(name.as_str())
                    .map(|shard_keys| (conn, shard_keys))
            })
            .collect())
    }
    fn pools(&self) -> Vec<(String, &PoolManagedConnection)> {
        self.pools
            .iter()
            .map(|(name, pool)| (name.clone(), pool))
            .collect()
    }
}

/// Distributes keys across connection pools with rendezvous (highest random
/// weight) hashing.
///
/// For each key every server is scored independently and the highest score
/// wins, so adding or removing a server remaps only the keys owned by that
/// server. Keys are hashed with `rapidhash` and a fixed seed by default; a
/// custom seed or any [`std::hash::BuildHasher`] can be supplied instead.
///
/// Use [`ClientRendezvous::new`], [`ClientRendezvous::with_seed`] or
/// [`ClientRendezvous::with_hasher`] to build one.
pub struct ClientRendezvous<S = SeedableState<'static>> {
    pools: HashMap<String, PoolManagedConnection>,
    hrw: Rendezvous<String, S>,
}

impl Default for ClientRendezvous {
    /// Creates an empty rendezvous client.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::ClientRendezvous;
    /// let client = ClientRendezvous::default();
    /// assert!(client.is_empty());
    /// assert_eq!(client.len(), 0);
    /// ```
    fn default() -> Self {
        Self::new(std::iter::empty::<(String, PoolManagedConnection)>())
    }
}

impl ClientRendezvous {
    /// Creates a rendezvous (HRW) client using `rapidhash` with a fixed default
    /// seed.
    ///
    /// An empty node list is allowed. Routing a key through an empty client
    /// returns [`MemcachedError::ClientConfig`].
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientRendezvous, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientRendezvous::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// assert_eq!(client.len(), 2);
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_rendezvous_new", 0, 0, false, b"value")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client.get(b"doc_rendezvous_new").await?.unwrap().data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn new<I, K>(nodes: I) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection)>,
        K: Into<String>,
    {
        Self::with_hasher(nodes, SeedableState::fixed())
    }

    /// Creates a rendezvous (HRW) client using `rapidhash` with a custom
    /// `seed`.
    ///
    /// Sharing the seed across application replicas keeps key routing identical
    /// between them.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientRendezvous, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientRendezvous::with_seed(
    ///     [
    ///         ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///         ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    ///     ],
    ///     42,
    /// );
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_rendezvous_with_seed", 0, 0, false, b"value")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client
    ///         .get(b"doc_rendezvous_with_seed")
    ///         .await?
    ///         .unwrap()
    ///         .data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn with_seed<I, K>(nodes: I, seed: u64) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection)>,
        K: Into<String>,
    {
        Self::with_hasher(nodes, SeedableState::new(seed))
    }
}

impl<S: BuildHasher + Clone> ClientRendezvous<S> {
    /// Creates a rendezvous (HRW) client with a custom [`BuildHasher`].
    ///
    /// # Example
    ///
    /// ```
    /// # use std::collections::hash_map::DefaultHasher;
    /// # use std::hash::BuildHasherDefault;
    /// # use mcmc_rs::{ClientRendezvous, PoolManagedConnection, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let hasher = BuildHasherDefault::<DefaultHasher>::default();
    /// let client = ClientRendezvous::with_hasher(
    ///     [
    ///         ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///         ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    ///     ],
    ///     hasher,
    /// );
    /// assert_eq!(
    ///     client
    ///         .set(b"doc_rendezvous_with_hasher", 0, 0, false, b"value")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// assert_eq!(
    ///     client
    ///         .get(b"doc_rendezvous_with_hasher")
    ///         .await?
    ///         .unwrap()
    ///         .data_block,
    ///     b"value"
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn with_hasher<I, K>(nodes: I, hasher: S) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection)>,
        K: Into<String>,
    {
        let mut pools = HashMap::new();
        let mut names = Vec::new();
        for (name, conn) in nodes {
            let name = name.into();
            if pools.insert(name.clone(), conn).is_none() {
                names.push(name);
            }
        }
        let hrw = Rendezvous::from_nodes_and_hasher(names, hasher);
        Self { pools, hrw }
    }

    pub fn add_server(
        &mut self,
        name: impl Into<String>,
        conn: PoolManagedConnection,
    ) -> Option<PoolManagedConnection> {
        let name = name.into();
        let prev = self.pools.insert(name.clone(), conn);
        if prev.is_none() {
            self.hrw.add_node(name);
        }
        prev
    }

    pub fn remove_server(&mut self, name: &str) -> Option<PoolManagedConnection> {
        let conn = self.pools.remove(name)?;
        self.hrw.remove_node(&name.to_owned());
        Some(conn)
    }

    pub fn len(&self) -> usize {
        self.pools.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pools.is_empty()
    }

    pub fn contains_server(&self, name: &str) -> bool {
        self.pools.contains_key(name)
    }

    pub fn servers(&self) -> impl Iterator<Item = &str> {
        self.pools.keys().map(String::as_str)
    }

    pub fn server_for_key(&self, key: &[u8]) -> Option<&str> {
        self.hrw.pick_top(&key).map(String::as_str)
    }

    /// Returns the pool registered under `node`.
    pub fn pool(&self, node: &str) -> Option<&PoolManagedConnection> {
        self.pools.get(node)
    }
}

impl<S: BuildHasher + Clone + Send + Sync> ServerSelector for ClientRendezvous<S> {
    fn select_pool(&self, key: &[u8]) -> Result<&PoolManagedConnection> {
        let node = self.hrw.pick_top(&key).ok_or_else(no_servers_err)?;
        self.pools.get(node).ok_or_else(no_servers_err)
    }

    fn select_pools<'a>(
        &self,
        keys: &'a [&'a [u8]],
    ) -> Result<Vec<(&PoolManagedConnection, Vec<&'a [u8]>)>> {
        if self.pools.is_empty() {
            return Err(no_servers_err());
        }
        let mut grouped: HashMap<&str, Vec<&'a [u8]>> = HashMap::new();
        for &key in keys {
            let node = self.hrw.pick_top(&key).ok_or_else(no_servers_err)?;
            grouped.entry(node.as_str()).or_default().push(key);
        }
        Ok(self
            .pools
            .iter()
            .filter_map(|(name, conn)| {
                grouped
                    .remove(name.as_str())
                    .map(|shard_keys| (conn, shard_keys))
            })
            .collect())
    }
    fn pools(&self) -> Vec<(String, &PoolManagedConnection)> {
        self.pools
            .iter()
            .map(|(name, pool)| (name.clone(), pool))
            .collect()
    }
}

enum PendingOp {
    Single {
        key: Vec<u8>,
        cmd: Vec<u8>,
        expect: PipelineExpect,
    },
    Multi {
        command_name: &'static [u8],
        exptime: Option<i64>,
        keys: Vec<Vec<u8>>,
    },
}

#[doc(hidden)]
pub enum PipelineConnection {
    Connection(Connection),
    Managed(ManagedConnection),
}

impl PipelineConnection {
    async fn execute_batch(
        &self,
        bytes: Vec<u8>,
        expects: Vec<PipelineExpect>,
    ) -> Result<Vec<Result<PipelineResponse>>> {
        match self {
            Self::Connection(connection) => connection.execute_pipeline_batch(bytes, expects).await,
            Self::Managed(connection) => connection.execute_pipeline_batch(bytes, expects).await,
        }
    }
}

#[doc(hidden)]
pub trait ClusterPipelineSelector: Send + Sync {
    fn select_pipeline_connections<'a>(
        &self,
        keys: &'a [&'a [u8]],
    ) -> Result<Vec<(PipelineConnection, Vec<&'a [u8]>)>>;
}

impl<T: ServerSelector + ?Sized> ClusterPipelineSelector for T {
    fn select_pipeline_connections<'a>(
        &self,
        keys: &'a [&'a [u8]],
    ) -> Result<Vec<(PipelineConnection, Vec<&'a [u8]>)>> {
        let groups = ServerSelector::select_pools(self, keys)?;
        Ok(groups
            .into_iter()
            .map(|(pool, keys)| (PipelineConnection::Managed(pool.get_connection()), keys))
            .collect())
    }
}

pub struct ClusterPipeline<'a, T: ClusterPipelineSelector + ?Sized> {
    selector: &'a T,
    ops: Vec<PendingOp>,
    err: Option<MemcachedError>,
}

impl<'a, T: ClusterPipelineSelector + ?Sized> ClusterPipeline<'a, T> {
    pub fn new(selector: &'a T) -> Self {
        Self {
            selector,
            ops: Vec::new(),
            err: None,
        }
    }

    fn push_single(&mut self, key: &[u8], cmd: Result<Vec<u8>>, expect: PipelineExpect) {
        if self.err.is_some() {
            return;
        }
        match cmd {
            Ok(bytes) => self.ops.push(PendingOp::Single {
                key: key.to_vec(),
                cmd: bytes,
                expect,
            }),
            Err(e) => self.err = Some(e),
        }
    }

    fn push_multi(
        &mut self,
        command_name: &'static [u8],
        exptime: Option<i64>,
        keys: &[impl AsRef<[u8]>],
    ) {
        if self.err.is_some() {
            return;
        }
        let mut owned_keys = Vec::with_capacity(keys.len());
        for k in keys {
            let kb = k.as_ref();
            if let Err(e) = validate_key(kb) {
                self.err = Some(e);
                return;
            }
            owned_keys.push(kb.to_vec());
        }
        self.ops.push(PendingOp::Multi {
            command_name,
            exptime,
            keys: owned_keys,
        });
    }

    /// Sends all queued commands to their target servers concurrently and
    /// returns one result per command in insertion order.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, Item, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let result = client
    ///     .pipeline()
    ///     .set(b"doc_cpipeline_execute", 0, 0, false, b"value")
    ///     .get(b"doc_cpipeline_execute")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::StorageResult(StorageResult::Stored),
    ///         PipelineResponse::OptionItem(Some(Item {
    ///             key: "doc_cpipeline_execute".to_string(),
    ///             flags: 0,
    ///             cas_unique: None,
    ///             data_block: b"value".to_vec()
    ///         }))
    ///     ]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn execute(self) -> Result<Vec<Result<PipelineResponse>>> {
        if let Some(err) = self.err {
            return Err(err);
        }
        if self.ops.is_empty() {
            return Ok(Vec::new());
        }

        let mut all_keys: Vec<&[u8]> = Vec::new();
        for op in &self.ops {
            match op {
                PendingOp::Single { key, .. } => all_keys.push(key.as_slice()),
                PendingOp::Multi { keys, .. } => {
                    for k in keys {
                        all_keys.push(k.as_slice());
                    }
                }
            }
        }

        if all_keys.is_empty() {
            return Ok(self
                .ops
                .into_iter()
                .map(|_| Ok(PipelineResponse::VecItem(Vec::new())))
                .collect());
        }

        let routed = self.selector.select_pipeline_connections(&all_keys)?;

        let mut key_to_shard: HashMap<&[u8], usize> = HashMap::with_capacity(all_keys.len());
        let mut conns: Vec<PipelineConnection> = Vec::with_capacity(routed.len());

        for (shard_idx, (conn, shard_keys)) in routed.into_iter().enumerate() {
            conns.push(conn);
            for k in shard_keys {
                key_to_shard.insert(k, shard_idx);
            }
        }

        enum ResultSlot {
            Single(usize, usize),
            Multi(Vec<(usize, usize)>),
        }

        let mut shard_cmds: Vec<Vec<(Vec<u8>, PipelineExpect)>> =
            (0..conns.len()).map(|_| Vec::new()).collect();
        let mut slots = Vec::with_capacity(self.ops.len());

        for op in &self.ops {
            match op {
                PendingOp::Single { key, cmd, expect } => {
                    let shard_idx = key_to_shard[key.as_slice()];
                    let cmd_idx = shard_cmds[shard_idx].len();
                    shard_cmds[shard_idx].push((cmd.clone(), *expect));
                    slots.push(ResultSlot::Single(shard_idx, cmd_idx));
                }
                PendingOp::Multi {
                    command_name,
                    exptime,
                    keys,
                } => {
                    if keys.is_empty() {
                        slots.push(ResultSlot::Multi(Vec::new()));
                        continue;
                    }
                    let mut by_shard: HashMap<usize, Vec<&[u8]>> = HashMap::new();
                    let mut order = Vec::new();
                    for k in keys {
                        let shard_idx = key_to_shard[k.as_slice()];
                        by_shard
                            .entry(shard_idx)
                            .or_insert_with(|| {
                                order.push(shard_idx);
                                Vec::new()
                            })
                            .push(k.as_slice());
                    }
                    let mut locs = Vec::with_capacity(order.len());
                    for shard_idx in order {
                        let bytes =
                            build_retrieval_cmd(command_name, *exptime, &by_shard[&shard_idx])?;
                        let cmd_idx = shard_cmds[shard_idx].len();
                        shard_cmds[shard_idx].push((bytes, PipelineExpect::RetrievalMulti));
                        locs.push((shard_idx, cmd_idx));
                    }
                    slots.push(ResultSlot::Multi(locs));
                }
            }
        }

        let futs: Vec<_> = conns
            .into_iter()
            .zip(shard_cmds)
            .map(|(conn, cmds)| async move {
                let mut bytes = Vec::new();
                let mut expects = Vec::with_capacity(cmds.len());
                for (cmd, expect) in cmds {
                    bytes.extend_from_slice(&cmd);
                    expects.push(expect);
                }
                conn.execute_batch(bytes, expects).await
            })
            .collect();

        let shard_results = futs.try_join().await?;

        let mut shard_slots: Vec<Vec<Option<Result<PipelineResponse>>>> = shard_results
            .into_iter()
            .map(|v| v.into_iter().map(Some).collect())
            .collect();

        let mut final_results = Vec::with_capacity(slots.len());
        for slot in slots {
            match slot {
                ResultSlot::Single(shard_idx, cmd_idx) => {
                    final_results.push(shard_slots[shard_idx][cmd_idx].take().unwrap());
                }
                ResultSlot::Multi(locs) => {
                    let mut merged = Vec::new();
                    let mut first_err = None;
                    for (shard_idx, cmd_idx) in locs {
                        match shard_slots[shard_idx][cmd_idx].take().unwrap() {
                            Ok(PipelineResponse::VecItem(items)) if first_err.is_none() => {
                                merged.extend(items);
                            }
                            Err(e) if first_err.is_none() => first_err = Some(e),
                            _ => {}
                        }
                    }
                    if let Some(e) = first_err {
                        final_results.push(Err(e));
                    } else {
                        final_results.push(Ok(PipelineResponse::VecItem(merged)));
                    }
                }
            }
        }

        Ok(final_results)
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let result = client
    ///     .pipeline()
    ///     .set(b"doc_cpipeline_set", 0, 0, false, b"value")
    ///     .set(b"doc_cpipeline_set_noreply", 0, 0, true, b"value")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::StorageResult(StorageResult::Stored),
    ///         PipelineResponse::StorageResult(StorageResult::NoReply),
    ///     ]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn set(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_storage_cmd(
                b"set",
                k,
                flags,
                exptime,
                None,
                noreply,
                data_block.as_ref(),
            ),
            PipelineExpect::Storage { noreply },
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let _ = client.delete(b"doc_cpipeline_add", false).await?;
    /// let result = client
    ///     .pipeline()
    ///     .add(b"doc_cpipeline_add", 0, 0, false, b"first")
    ///     .add(b"doc_cpipeline_add", 0, 0, false, b"second")
    ///     .add(b"doc_cpipeline_add_noreply", 0, 0, true, b"value")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::StorageResult(StorageResult::Stored),
    ///         PipelineResponse::StorageResult(StorageResult::NotStored),
    ///         PipelineResponse::StorageResult(StorageResult::NoReply),
    ///     ]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn add(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_storage_cmd(
                b"add",
                k,
                flags,
                exptime,
                None,
                noreply,
                data_block.as_ref(),
            ),
            PipelineExpect::Storage { noreply },
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let _ = client.delete(b"doc_cpipeline_replace", false).await?;
    /// let result = client
    ///     .pipeline()
    ///     .replace(b"doc_cpipeline_replace", 0, 0, false, b"value")
    ///     .set(b"doc_cpipeline_replace", 0, 0, false, b"first")
    ///     .replace(b"doc_cpipeline_replace", 0, 0, false, b"second")
    ///     .replace(b"doc_cpipeline_replace", 0, 0, true, b"noreply")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::StorageResult(StorageResult::NotStored),
    ///         PipelineResponse::StorageResult(StorageResult::Stored),
    ///         PipelineResponse::StorageResult(StorageResult::Stored),
    ///         PipelineResponse::StorageResult(StorageResult::NoReply),
    ///     ]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn replace(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_storage_cmd(
                b"replace",
                k,
                flags,
                exptime,
                None,
                noreply,
                data_block.as_ref(),
            ),
            PipelineExpect::Storage { noreply },
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, Item, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let _ = client.delete(b"doc_cpipeline_append", false).await?;
    /// let result = client
    ///     .pipeline()
    ///     .append(b"doc_cpipeline_append", 0, 0, false, b"-tail")
    ///     .set(b"doc_cpipeline_append", 0, 0, false, b"base")
    ///     .append(b"doc_cpipeline_append", 0, 0, false, b"-tail")
    ///     .get(b"doc_cpipeline_append")
    ///     .append(b"doc_cpipeline_append", 0, 0, true, b"-noreply")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result[0], PipelineResponse::StorageResult(StorageResult::NotStored));
    /// assert_eq!(result[1], PipelineResponse::StorageResult(StorageResult::Stored));
    /// assert_eq!(result[2], PipelineResponse::StorageResult(StorageResult::Stored));
    /// assert_eq!(
    ///     result[3],
    ///     PipelineResponse::OptionItem(Some(Item {
    ///         key: "doc_cpipeline_append".to_string(),
    ///         flags: 0,
    ///         cas_unique: None,
    ///         data_block: b"base-tail".to_vec()
    ///     }))
    /// );
    /// assert_eq!(result[4], PipelineResponse::StorageResult(StorageResult::NoReply));
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn append(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_storage_cmd(
                b"append",
                k,
                flags,
                exptime,
                None,
                noreply,
                data_block.as_ref(),
            ),
            PipelineExpect::Storage { noreply },
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, Item, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let _ = client.delete(b"doc_cpipeline_prepend", false).await?;
    /// let result = client
    ///     .pipeline()
    ///     .prepend(b"doc_cpipeline_prepend", 0, 0, false, b"head-")
    ///     .set(b"doc_cpipeline_prepend", 0, 0, false, b"base")
    ///     .prepend(b"doc_cpipeline_prepend", 0, 0, false, b"head-")
    ///     .get(b"doc_cpipeline_prepend")
    ///     .prepend(b"doc_cpipeline_prepend", 0, 0, true, b"noreply-")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result[0], PipelineResponse::StorageResult(StorageResult::NotStored));
    /// assert_eq!(result[1], PipelineResponse::StorageResult(StorageResult::Stored));
    /// assert_eq!(result[2], PipelineResponse::StorageResult(StorageResult::Stored));
    /// assert_eq!(
    ///     result[3],
    ///     PipelineResponse::OptionItem(Some(Item {
    ///         key: "doc_cpipeline_prepend".to_string(),
    ///         flags: 0,
    ///         cas_unique: None,
    ///         data_block: b"head-base".to_vec()
    ///     }))
    /// );
    /// assert_eq!(result[4], PipelineResponse::StorageResult(StorageResult::NoReply));
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn prepend(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_storage_cmd(
                b"prepend",
                k,
                flags,
                exptime,
                None,
                noreply,
                data_block.as_ref(),
            ),
            PipelineExpect::Storage { noreply },
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let _ = client.delete(b"doc_cpipeline_cas", false).await?;
    /// let result = client
    ///     .pipeline()
    ///     .cas(b"doc_cpipeline_cas", 0, 0, 0, false, b"value")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NotFound)]
    /// );
    /// client.set(b"doc_cpipeline_cas", 0, 0, false, b"base").await?;
    /// let cas = client
    ///     .gets(b"doc_cpipeline_cas")
    ///     .await?
    ///     .unwrap()
    ///     .cas_unique
    ///     .unwrap();
    /// let result = client
    ///     .pipeline()
    ///     .cas(b"doc_cpipeline_cas", 0, 0, cas, false, b"new")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::Stored)]
    /// );
    /// let cas = client
    ///     .gets(b"doc_cpipeline_cas")
    ///     .await?
    ///     .unwrap()
    ///     .cas_unique
    ///     .unwrap();
    /// let result = client
    ///     .pipeline()
    ///     .cas(b"doc_cpipeline_cas", 0, 0, cas, true, b"noreply")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn cas(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        cas_unique: u64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_storage_cmd(
                b"cas",
                k,
                flags,
                exptime,
                Some(cas_unique),
                noreply,
                data_block.as_ref(),
            ),
            PipelineExpect::Storage { noreply },
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, DeleteResult, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client
    ///     .set(b"doc_cpipeline_delete", 0, 0, false, b"value")
    ///     .await?;
    /// let result = client
    ///     .pipeline()
    ///     .delete(b"doc_cpipeline_delete", false)
    ///     .delete(b"doc_cpipeline_delete", false)
    ///     .delete(b"doc_cpipeline_delete", true)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::DeleteResult(DeleteResult::Deleted),
    ///         PipelineResponse::DeleteResult(DeleteResult::NotFound),
    ///         PipelineResponse::DeleteResult(DeleteResult::NoReply),
    ///     ]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn delete(mut self, key: impl AsRef<[u8]>, noreply: bool) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_delete_cmd(k, noreply),
            PipelineExpect::Delete { noreply },
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, IncrDecrResult, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let _ = client.delete(b"doc_cpipeline_incr", false).await?;
    /// let result = client
    ///     .pipeline()
    ///     .incr(b"doc_cpipeline_incr", 1, false)
    ///     .set(b"doc_cpipeline_incr", 0, 0, false, b"10")
    ///     .incr(b"doc_cpipeline_incr", 5, false)
    ///     .incr(b"doc_cpipeline_incr", 1, true)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::IncrDecrResult(IncrDecrResult::NotFound),
    ///         PipelineResponse::StorageResult(StorageResult::Stored),
    ///         PipelineResponse::IncrDecrResult(IncrDecrResult::Value(15)),
    ///         PipelineResponse::IncrDecrResult(IncrDecrResult::NoReply),
    ///     ]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn incr(mut self, key: impl AsRef<[u8]>, value: u64, noreply: bool) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_incr_decr_cmd(b"incr", k, value, noreply),
            PipelineExpect::IncrDecr { noreply },
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, IncrDecrResult, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let _ = client.delete(b"doc_cpipeline_decr", false).await?;
    /// let result = client
    ///     .pipeline()
    ///     .decr(b"doc_cpipeline_decr", 1, false)
    ///     .set(b"doc_cpipeline_decr", 0, 0, false, b"10")
    ///     .decr(b"doc_cpipeline_decr", 5, false)
    ///     .decr(b"doc_cpipeline_decr", 1, true)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::IncrDecrResult(IncrDecrResult::NotFound),
    ///         PipelineResponse::StorageResult(StorageResult::Stored),
    ///         PipelineResponse::IncrDecrResult(IncrDecrResult::Value(5)),
    ///         PipelineResponse::IncrDecrResult(IncrDecrResult::NoReply),
    ///     ]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn decr(mut self, key: impl AsRef<[u8]>, value: u64, noreply: bool) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_incr_decr_cmd(b"decr", k, value, noreply),
            PipelineExpect::IncrDecr { noreply },
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult, TouchResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let _ = client.delete(b"doc_cpipeline_touch", false).await?;
    /// let result = client
    ///     .pipeline()
    ///     .touch(b"doc_cpipeline_touch", 60, false)
    ///     .set(b"doc_cpipeline_touch", 0, 0, false, b"value")
    ///     .touch(b"doc_cpipeline_touch", 60, false)
    ///     .touch(b"doc_cpipeline_touch", 60, true)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::TouchResult(TouchResult::NotFound),
    ///         PipelineResponse::StorageResult(StorageResult::Stored),
    ///         PipelineResponse::TouchResult(TouchResult::Touched),
    ///         PipelineResponse::TouchResult(TouchResult::NoReply),
    ///     ]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn touch(mut self, key: impl AsRef<[u8]>, exptime: i64, noreply: bool) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_touch_cmd(k, exptime, noreply),
            PipelineExpect::Touch { noreply },
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, Item, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let _ = client.delete(b"doc_cpipeline_get", false).await?;
    /// let result = client
    ///     .pipeline()
    ///     .get(b"doc_cpipeline_get")
    ///     .set(b"doc_cpipeline_get", 0, 0, false, b"value")
    ///     .get(b"doc_cpipeline_get")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::OptionItem(None),
    ///         PipelineResponse::StorageResult(StorageResult::Stored),
    ///         PipelineResponse::OptionItem(Some(Item {
    ///             key: "doc_cpipeline_get".to_string(),
    ///             flags: 0,
    ///             cas_unique: None,
    ///             data_block: b"value".to_vec()
    ///         }))
    ///     ]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn get(mut self, key: impl AsRef<[u8]>) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_retrieval_cmd(b"get", None, &[k]),
            PipelineExpect::RetrievalOne,
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client
    ///     .set(b"doc_cpipeline_gets", 0, 0, false, b"value")
    ///     .await?;
    /// let result = client
    ///     .pipeline()
    ///     .gets(b"doc_cpipeline_gets")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::OptionItem(Some(item)) => {
    ///         assert_eq!(item.key, "doc_cpipeline_gets");
    ///         assert_eq!(item.data_block, b"value");
    ///         assert!(item.cas_unique.is_some());
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gets(mut self, key: impl AsRef<[u8]>) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_retrieval_cmd(b"gets", None, &[k]),
            PipelineExpect::RetrievalOne,
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client
    ///     .set(b"doc_cpipeline_gat", 7, 0, false, b"value")
    ///     .await?;
    /// let result = client
    ///     .pipeline()
    ///     .gat(60, b"doc_cpipeline_gat")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::OptionItem(Some(item)) => {
    ///         assert_eq!(item.key, "doc_cpipeline_gat");
    ///         assert_eq!(item.flags, 7);
    ///         assert_eq!(item.data_block, b"value");
    ///         assert_eq!(item.cas_unique, None);
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gat(mut self, exptime: i64, key: impl AsRef<[u8]>) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_retrieval_cmd(b"gat", Some(exptime), &[k]),
            PipelineExpect::RetrievalOne,
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client
    ///     .set(b"doc_cpipeline_gats", 7, 0, false, b"value")
    ///     .await?;
    /// let result = client
    ///     .pipeline()
    ///     .gats(60, b"doc_cpipeline_gats")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::OptionItem(Some(item)) => {
    ///         assert_eq!(item.key, "doc_cpipeline_gats");
    ///         assert_eq!(item.flags, 7);
    ///         assert_eq!(item.data_block, b"value");
    ///         assert!(item.cas_unique.is_some());
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gats(mut self, exptime: i64, key: impl AsRef<[u8]>) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_retrieval_cmd(b"gats", Some(exptime), &[k]),
            PipelineExpect::RetrievalOne,
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, Item, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_cpipeline_get_multi_a", 0, 0, false, b"a").await?;
    /// client.set(b"doc_cpipeline_get_multi_b", 0, 0, false, b"b").await?;
    /// let result = client
    ///     .pipeline()
    ///     .get_multi(&[b"doc_cpipeline_get_multi_a", b"doc_cpipeline_get_multi_b"])
    ///     .execute()
    ///     .await?;
    /// let mut result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &mut result[0] {
    ///     PipelineResponse::VecItem(items) => {
    ///         items.sort_by(|a, b| a.key.cmp(&b.key));
    ///         assert_eq!(
    ///             *items,
    ///             vec![
    ///                 Item {
    ///                     key: "doc_cpipeline_get_multi_a".to_string(),
    ///                     flags: 0,
    ///                     cas_unique: None,
    ///                     data_block: b"a".to_vec()
    ///                 },
    ///                 Item {
    ///                     key: "doc_cpipeline_get_multi_b".to_string(),
    ///                     flags: 0,
    ///                     cas_unique: None,
    ///                     data_block: b"b".to_vec()
    ///                 }
    ///             ]
    ///         );
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn get_multi(mut self, keys: &[impl AsRef<[u8]>]) -> Self {
        self.push_multi(b"get", None, keys);
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_cpipeline_gets_multi_a", 0, 0, false, b"a").await?;
    /// client.set(b"doc_cpipeline_gets_multi_b", 0, 0, false, b"b").await?;
    /// let result = client
    ///     .pipeline()
    ///     .gets_multi(&[b"doc_cpipeline_gets_multi_a", b"doc_cpipeline_gets_multi_b"])
    ///     .execute()
    ///     .await?;
    /// let mut result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &mut result[0] {
    ///     PipelineResponse::VecItem(items) => {
    ///         items.sort_by(|a, b| a.key.cmp(&b.key));
    ///         assert_eq!(items.len(), 2);
    ///         assert_eq!(items[0].key, "doc_cpipeline_gets_multi_a");
    ///         assert_eq!(items[1].key, "doc_cpipeline_gets_multi_b");
    ///         assert!(items.iter().all(|item| item.cas_unique.is_some()));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gets_multi(mut self, keys: &[impl AsRef<[u8]>]) -> Self {
        self.push_multi(b"gets", None, keys);
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, Item, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_cpipeline_gat_multi_a", 0, 0, false, b"a").await?;
    /// client.set(b"doc_cpipeline_gat_multi_b", 0, 0, false, b"b").await?;
    /// let result = client
    ///     .pipeline()
    ///     .gat_multi(
    ///         60,
    ///         &[b"doc_cpipeline_gat_multi_a", b"doc_cpipeline_gat_multi_b"],
    ///     )
    ///     .execute()
    ///     .await?;
    /// let mut result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &mut result[0] {
    ///     PipelineResponse::VecItem(items) => {
    ///         items.sort_by(|a, b| a.key.cmp(&b.key));
    ///         assert_eq!(
    ///             *items,
    ///             vec![
    ///                 Item {
    ///                     key: "doc_cpipeline_gat_multi_a".to_string(),
    ///                     flags: 0,
    ///                     cas_unique: None,
    ///                     data_block: b"a".to_vec()
    ///                 },
    ///                 Item {
    ///                     key: "doc_cpipeline_gat_multi_b".to_string(),
    ///                     flags: 0,
    ///                     cas_unique: None,
    ///                     data_block: b"b".to_vec()
    ///                 }
    ///             ]
    ///         );
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gat_multi(mut self, exptime: i64, keys: &[impl AsRef<[u8]>]) -> Self {
        self.push_multi(b"gat", Some(exptime), keys);
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_cpipeline_gats_multi_a", 0, 0, false, b"a").await?;
    /// client.set(b"doc_cpipeline_gats_multi_b", 0, 0, false, b"b").await?;
    /// let result = client
    ///     .pipeline()
    ///     .gats_multi(
    ///         60,
    ///         &[b"doc_cpipeline_gats_multi_a", b"doc_cpipeline_gats_multi_b"],
    ///     )
    ///     .execute()
    ///     .await?;
    /// let mut result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &mut result[0] {
    ///     PipelineResponse::VecItem(items) => {
    ///         items.sort_by(|a, b| a.key.cmp(&b.key));
    ///         assert_eq!(items.len(), 2);
    ///         assert_eq!(items[0].key, "doc_cpipeline_gats_multi_a");
    ///         assert_eq!(items[1].key, "doc_cpipeline_gats_multi_b");
    ///         assert!(items.iter().all(|item| item.cas_unique.is_some()));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gats_multi(mut self, exptime: i64, keys: &[impl AsRef<[u8]>]) -> Self {
        self.push_multi(b"gats", Some(exptime), keys);
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_cpipeline_me", 0, 0, false, b"value").await?;
    /// let result = client
    ///     .pipeline()
    ///     .me(b"doc_cpipeline_me")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::OptionString(Some(info)) => assert!(info.starts_with("doc_cpipeline_me ")),
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn me(mut self, key: impl AsRef<[u8]>) -> Self {
        let k = key.as_ref();
        self.push_single(k, build_me_cmd(k), PipelineExpect::Me);
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, MgFlag, MgStatus, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_cpipeline_mg", 7, 0, false, b"hello").await?;
    /// let result = client
    ///     .pipeline()
    ///     .mg(
    ///         b"doc_cpipeline_mg",
    ///         &[
    ///             MgFlag::ReturnKey,
    ///             MgFlag::ReturnFlags,
    ///             MgFlag::ReturnSize,
    ///             MgFlag::ReturnValue,
    ///         ],
    ///     )
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::MetaGet(item) => {
    ///         assert_eq!(item.status, MgStatus::WithBody);
    ///         assert_eq!(item.key, Some("doc_cpipeline_mg".to_string()));
    ///         assert_eq!(item.flags, Some(7));
    ///         assert_eq!(item.size, Some(5));
    ///         assert_eq!(item.data_block, Some(b"hello".to_vec()));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn mg(mut self, key: impl AsRef<[u8]>, flags: &[MgFlag]) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_mg_flags(flags).and_then(|f| build_mc_cmd(b"mg", k, &f, None)),
            PipelineExpect::MetaGet,
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, MsFlag, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let result = client
    ///     .pipeline()
    ///     .ms(
    ///         b"doc_cpipeline_ms",
    ///         &[MsFlag::ReturnKey, MsFlag::ReturnSize],
    ///         b"hello",
    ///     )
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::MetaSet(item) => {
    ///         assert_eq!(item.status, StorageResult::Stored);
    ///         assert_eq!(item.key, Some("doc_cpipeline_ms".to_string()));
    ///         assert_eq!(item.size, Some(5));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn ms(
        mut self,
        key: impl AsRef<[u8]>,
        flags: &[MsFlag],
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_ms_flags(flags)
                .and_then(|f| build_mc_cmd(b"ms", k, &f, Some(data_block.as_ref()))),
            PipelineExpect::MetaSet,
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, MdFlag, MdStatus, PipelineResponse, ServerSelector, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// client.set(b"doc_cpipeline_md", 0, 0, false, b"value").await?;
    /// let result = client
    ///     .pipeline()
    ///     .md(b"doc_cpipeline_md", &[MdFlag::ReturnKey])
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::MetaDelete(item) => {
    ///         assert_eq!(item.status, MdStatus::Deleted);
    ///         assert_eq!(item.key, Some("doc_cpipeline_md".to_string()));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn md(mut self, key: impl AsRef<[u8]>, flags: &[MdFlag]) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_md_flags(flags).and_then(|f| build_mc_cmd(b"md", k, &f, None)),
            PipelineExpect::MetaDelete,
        );
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{ClientHashRing, PoolManagedConnection, MaFlag, MaMode, MaStatus, PipelineResponse, ServerSelector};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let client = ClientHashRing::new([
    ///     ("node1", PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?),
    ///     ("node2", PoolManagedConnection::unix_connect("/tmp/memcached0.sock", 2).await?),
    /// ]);
    /// let _ = client.delete(b"doc_cpipeline_ma", false).await?;
    /// let result = client
    ///     .pipeline()
    ///     .ma(
    ///         b"doc_cpipeline_ma",
    ///         &[
    ///             MaFlag::AutoCreate(0),
    ///             MaFlag::InitValue(5),
    ///             MaFlag::Mode(MaMode::Incr),
    ///             MaFlag::ReturnValue,
    ///             MaFlag::ReturnKey,
    ///         ],
    ///     )
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::MetaArithmetic(item) => {
    ///         assert_eq!(item.status, MaStatus::WithBody);
    ///         assert_eq!(item.number, Some(5));
    ///         assert_eq!(item.key, Some("doc_cpipeline_ma".to_string()));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn ma(mut self, key: impl AsRef<[u8]>, flags: &[MaFlag]) -> Self {
        let k = key.as_ref();
        self.push_single(
            k,
            build_ma_flags(flags).and_then(|f| build_mc_cmd(b"ma", k, &f, None)),
            PipelineExpect::MetaArithmetic,
        );
        self
    }
}

/// A batch of commands executed in one round trip.
///
/// Builder methods return `Self` and validate their input immediately. The
/// first validation error is stored in the pipeline and returned by
/// [`Pipeline::execute`].
struct PipelineBuf {
    bytes: Vec<u8>,
    expects: Vec<PipelineExpect>,
}

pub(crate) enum PipelineTarget<'a> {
    Connection(&'a Connection),
    Managed(&'a ManagedConnection),
    Pool(&'a PoolManagedConnection),
}

pub struct Pipeline<'a>(PipelineTarget<'a>, Result<PipelineBuf>);
impl<'a> Pipeline<'a> {
    pub(crate) fn new(target: PipelineTarget<'a>) -> Self {
        Self(
            target,
            Ok(PipelineBuf {
                bytes: Vec::new(),
                expects: Vec::new(),
            }),
        )
    }

    fn push_with(
        &mut self,
        expect: PipelineExpect,
        build: impl FnOnce(&mut Vec<u8>) -> Result<()>,
    ) {
        if let Ok(pipeline) = &mut self.1 {
            if let Err(err) = build(&mut pipeline.bytes) {
                self.1 = Err(err);
                return;
            }
            pipeline.expects.push(expect);
        }
    }

    /// Sends all queued commands and returns one result per command.
    ///
    /// If any builder method rejected its input (for example, an empty key),
    /// the stored [`MemcachedError::InvalidInput`] is returned and no commands
    /// are sent. An empty pipeline returns an empty vector.
    ///
    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, Item, PipelineResponse, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// for mut c in [
    ///     Connection::default().await?,
    ///     Connection::unix_connect("/tmp/memcached0.sock").await?,
    ///     Connection::tls_connect(
    ///         "localhost",
    ///         11216,
    ///         TlsConfig::with_additional_ca("sets/ca.crt")
    ///             .with_client_identity("sets/client.crt", "sets/client.key"),
    ///     )
    ///     .await?,
    /// ] {
    ///     let result = c
    ///         .pipeline()
    ///         .set(b"doc_pipeline_execute", 0, 0, false, b"value")
    ///         .get(b"doc_pipeline_execute")
    ///         .execute()
    ///         .await?;
    ///     let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    ///     assert_eq!(result.len(), 2);
    ///     assert_eq!(
    ///         result[0],
    ///         PipelineResponse::StorageResult(StorageResult::Stored)
    ///     );
    ///     assert_eq!(
    ///         result[1],
    ///         PipelineResponse::OptionItem(Some(Item {
    ///             key: "doc_pipeline_execute".to_string(),
    ///             flags: 0,
    ///             cas_unique: None,
    ///             data_block: b"value".to_vec()
    ///         }))
    ///     );
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub async fn execute(self) -> Result<Vec<Result<PipelineResponse>>> {
        let pipeline = self.1?;
        if pipeline.expects.is_empty() {
            return Ok(Vec::new());
        };
        match self.0 {
            PipelineTarget::Connection(connection) => {
                connection
                    .execute_pipeline_batch(pipeline.bytes, pipeline.expects)
                    .await
            }
            PipelineTarget::Managed(connection) => {
                connection
                    .execute_pipeline_batch(pipeline.bytes, pipeline.expects)
                    .await
            }
            PipelineTarget::Pool(pool) => {
                pool.execute_pipeline_batch(pipeline.bytes, pipeline.expects)
                    .await
            }
        }
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let result = conn.pipeline().version().execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::String(version) => assert!(!version.is_empty()),
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn version(mut self) -> Self {
        self.push_with(PipelineExpect::Version, |w| {
            w.extend_from_slice(build_version_cmd());
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let result = conn.pipeline().cache_memlimit(64, false).execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result, [PipelineResponse::Unit(())]);
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn cache_memlimit(mut self, limit: usize, noreply: bool) -> Self {
        self.push_with(PipelineExpect::Ok { noreply }, |w| {
            build_cache_memlimit_cmd_into(w, limit, noreply);
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult, TlsConfig};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::tls_connect(
    ///     "localhost",
    ///     11216,
    ///     TlsConfig::with_additional_ca("sets/ca.crt")
    ///         .with_client_identity("sets/client.crt", "sets/client.key"),
    /// )
    /// .await?;
    /// assert_eq!(
    ///     conn.set(b"doc_pipeline_flush_all", 0, 0, false, b"value")
    ///         .await?,
    ///     StorageResult::Stored
    /// );
    /// let result = conn.pipeline().flush_all(Some(999), false).execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result, [PipelineResponse::Unit(())]);
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn flush_all(mut self, exptime: Option<i64>, noreply: bool) -> Self {
        self.push_with(PipelineExpect::Ok { noreply }, |w| {
            build_flush_all_cmd_into(w, exptime, noreply);
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let result = conn
    ///     .pipeline()
    ///     .set(b"doc_pipeline_set", 0, 0, false, b"value")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::Stored)]
    /// );
    /// let result = conn
    ///     .pipeline()
    ///     .set(b"doc_pipeline_set_noreply", 0, 0, true, b"value")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn set(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        self.push_with(PipelineExpect::Storage { noreply }, |w| {
            build_storage_cmd_into(
                w,
                b"set",
                key.as_ref(),
                flags,
                exptime,
                None,
                noreply,
                data_block.as_ref(),
            )
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_add", false).await?;
    /// let result = conn
    ///     .pipeline()
    ///     .add(b"doc_pipeline_add", 0, 0, false, b"first")
    ///     .add(b"doc_pipeline_add", 0, 0, false, b"second")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::StorageResult(StorageResult::Stored),
    ///         PipelineResponse::StorageResult(StorageResult::NotStored),
    ///     ]
    /// );
    /// let result = conn
    ///     .pipeline()
    ///     .add(b"doc_pipeline_add_noreply", 0, 0, true, b"value")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn add(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        self.push_with(PipelineExpect::Storage { noreply }, |w| {
            build_storage_cmd_into(
                w,
                b"add",
                key.as_ref(),
                flags,
                exptime,
                None,
                noreply,
                data_block.as_ref(),
            )
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_replace", false).await?;
    /// let result = conn
    ///     .pipeline()
    ///     .replace(b"doc_pipeline_replace", 0, 0, false, b"value")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NotStored)]
    /// );
    /// conn.set(b"doc_pipeline_replace", 0, 0, false, b"first")
    ///     .await?;
    /// let result = conn
    ///     .pipeline()
    ///     .replace(b"doc_pipeline_replace", 0, 0, false, b"second")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::Stored)]
    /// );
    /// let result = conn
    ///     .pipeline()
    ///     .replace(b"doc_pipeline_replace", 0, 0, true, b"noreply")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn replace(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        self.push_with(PipelineExpect::Storage { noreply }, |w| {
            build_storage_cmd_into(
                w,
                b"replace",
                key.as_ref(),
                flags,
                exptime,
                None,
                noreply,
                data_block.as_ref(),
            )
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, Item, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_append", false).await?;
    /// let result = conn
    ///     .pipeline()
    ///     .append(b"doc_pipeline_append", 0, 0, false, b"-tail")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NotStored)]
    /// );
    /// conn.set(b"doc_pipeline_append", 0, 0, false, b"base")
    ///     .await?;
    /// let result = conn
    ///     .pipeline()
    ///     .append(b"doc_pipeline_append", 0, 0, false, b"-tail")
    ///     .get(b"doc_pipeline_append")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result[0],
    ///     PipelineResponse::StorageResult(StorageResult::Stored)
    /// );
    /// assert_eq!(
    ///     result[1],
    ///     PipelineResponse::OptionItem(Some(Item {
    ///         key: "doc_pipeline_append".to_string(),
    ///         flags: 0,
    ///         cas_unique: None,
    ///         data_block: b"base-tail".to_vec()
    ///     }))
    /// );
    /// let result = conn
    ///     .pipeline()
    ///     .append(b"doc_pipeline_append", 0, 0, true, b"-noreply")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn append(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        self.push_with(PipelineExpect::Storage { noreply }, |w| {
            build_storage_cmd_into(
                w,
                b"append",
                key.as_ref(),
                flags,
                exptime,
                None,
                noreply,
                data_block.as_ref(),
            )
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, Item, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_prepend", false).await?;
    /// let result = conn
    ///     .pipeline()
    ///     .prepend(b"doc_pipeline_prepend", 0, 0, false, b"head-")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NotStored)]
    /// );
    /// conn.set(b"doc_pipeline_prepend", 0, 0, false, b"base")
    ///     .await?;
    /// let result = conn
    ///     .pipeline()
    ///     .prepend(b"doc_pipeline_prepend", 0, 0, false, b"head-")
    ///     .get(b"doc_pipeline_prepend")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result[0],
    ///     PipelineResponse::StorageResult(StorageResult::Stored)
    /// );
    /// assert_eq!(
    ///     result[1],
    ///     PipelineResponse::OptionItem(Some(Item {
    ///         key: "doc_pipeline_prepend".to_string(),
    ///         flags: 0,
    ///         cas_unique: None,
    ///         data_block: b"head-base".to_vec()
    ///     }))
    /// );
    /// let result = conn
    ///     .pipeline()
    ///     .prepend(b"doc_pipeline_prepend", 0, 0, true, b"noreply-")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn prepend(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        self.push_with(PipelineExpect::Storage { noreply }, |w| {
            build_storage_cmd_into(
                w,
                b"prepend",
                key.as_ref(),
                flags,
                exptime,
                None,
                noreply,
                data_block.as_ref(),
            )
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_cas", false).await?;
    /// let result = conn
    ///     .pipeline()
    ///     .cas(b"doc_pipeline_cas", 0, 0, 0, false, b"value")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NotFound)]
    /// );
    /// conn.set(b"doc_pipeline_cas", 0, 0, false, b"base").await?;
    /// let cas = conn
    ///     .gets(b"doc_pipeline_cas")
    ///     .await?
    ///     .unwrap()
    ///     .cas_unique
    ///     .unwrap();
    /// let result = conn
    ///     .pipeline()
    ///     .cas(b"doc_pipeline_cas", 0, 0, cas, false, b"new")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::Stored)]
    /// );
    /// let cas = conn
    ///     .gets(b"doc_pipeline_cas")
    ///     .await?
    ///     .unwrap()
    ///     .cas_unique
    ///     .unwrap();
    /// let result = conn
    ///     .pipeline()
    ///     .cas(b"doc_pipeline_cas", 0, 0, cas, true, b"noreply")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::StorageResult(StorageResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn cas(
        mut self,
        key: impl AsRef<[u8]>,
        flags: u32,
        exptime: i64,
        cas_unique: u64,
        noreply: bool,
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        self.push_with(PipelineExpect::Storage { noreply }, |w| {
            build_storage_cmd_into(
                w,
                b"cas",
                key.as_ref(),
                flags,
                exptime,
                Some(cas_unique),
                noreply,
                data_block.as_ref(),
            )
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use std::assert_matches;
    /// # use mcmc_rs::{Connection, PipelineResponse};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::tcp_connect("127.0.0.1:11212").await?;
    /// let result = conn.pipeline().auth(b"a", b"a").version().execute().await?;
    /// let result = result
    ///     .into_iter()
    ///     .collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result[0], PipelineResponse::Unit(()));
    /// assert_matches!(&result[1], PipelineResponse::String(version) if !version.is_empty());
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn auth(mut self, username: impl AsRef<[u8]>, password: impl AsRef<[u8]>) -> Self {
        self.push_with(PipelineExpect::Auth, |w| {
            build_auth_cmd_into(w, username.as_ref(), password.as_ref())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, DeleteResult, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_delete", 0, 0, false, b"value")
    ///     .await?;
    /// let result = conn
    ///     .pipeline()
    ///     .delete(b"doc_pipeline_delete", false)
    ///     .delete(b"doc_pipeline_delete", false)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [
    ///         PipelineResponse::DeleteResult(DeleteResult::Deleted),
    ///         PipelineResponse::DeleteResult(DeleteResult::NotFound),
    ///     ]
    /// );
    /// let result = conn
    ///     .pipeline()
    ///     .delete(b"doc_pipeline_delete", true)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::DeleteResult(DeleteResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn delete(mut self, key: impl AsRef<[u8]>, noreply: bool) -> Self {
        self.push_with(PipelineExpect::Delete { noreply }, |w| {
            build_delete_cmd_into(w, key.as_ref(), noreply)
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, IncrDecrResult, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_incr", false).await?;
    /// let result = conn
    ///     .pipeline()
    ///     .incr(b"doc_pipeline_incr", 1, false)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::IncrDecrResult(IncrDecrResult::NotFound)]
    /// );
    /// conn.set(b"doc_pipeline_incr", 0, 0, false, b"10").await?;
    /// let result = conn
    ///     .pipeline()
    ///     .incr(b"doc_pipeline_incr", 5, false)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::IncrDecrResult(IncrDecrResult::Value(15))]
    /// );
    /// let result = conn
    ///     .pipeline()
    ///     .incr(b"doc_pipeline_incr", 1, true)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::IncrDecrResult(IncrDecrResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn incr(mut self, key: impl AsRef<[u8]>, value: u64, noreply: bool) -> Self {
        self.push_with(PipelineExpect::IncrDecr { noreply }, |w| {
            build_incr_decr_cmd_into(w, b"incr", key.as_ref(), value, noreply)
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, IncrDecrResult, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_decr", false).await?;
    /// let result = conn
    ///     .pipeline()
    ///     .decr(b"doc_pipeline_decr", 1, false)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::IncrDecrResult(IncrDecrResult::NotFound)]
    /// );
    /// conn.set(b"doc_pipeline_decr", 0, 0, false, b"10").await?;
    /// let result = conn
    ///     .pipeline()
    ///     .decr(b"doc_pipeline_decr", 5, false)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::IncrDecrResult(IncrDecrResult::Value(5))]
    /// );
    /// let result = conn
    ///     .pipeline()
    ///     .decr(b"doc_pipeline_decr", 1, true)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::IncrDecrResult(IncrDecrResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn decr(mut self, key: impl AsRef<[u8]>, value: u64, noreply: bool) -> Self {
        self.push_with(PipelineExpect::IncrDecr { noreply }, |w| {
            build_incr_decr_cmd_into(w, b"decr", key.as_ref(), value, noreply)
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult, TouchResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_touch", false).await?;
    /// let result = conn
    ///     .pipeline()
    ///     .touch(b"doc_pipeline_touch", 60, false)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::TouchResult(TouchResult::NotFound)]
    /// );
    /// conn.set(b"doc_pipeline_touch", 0, 0, false, b"value")
    ///     .await?;
    /// let result = conn
    ///     .pipeline()
    ///     .touch(b"doc_pipeline_touch", 60, false)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::TouchResult(TouchResult::Touched)]
    /// );
    /// let result = conn
    ///     .pipeline()
    ///     .touch(b"doc_pipeline_touch", 60, true)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::TouchResult(TouchResult::NoReply)]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn touch(mut self, key: impl AsRef<[u8]>, exptime: i64, noreply: bool) -> Self {
        self.push_with(PipelineExpect::Touch { noreply }, |w| {
            build_touch_cmd_into(w, key.as_ref(), exptime, noreply)
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, Item, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_get", false).await?;
    /// let result = conn.pipeline().get(b"doc_pipeline_get").execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result, [PipelineResponse::OptionItem(None)]);
    /// conn.set(b"doc_pipeline_get", 0, 0, false, b"value").await?;
    /// let result = conn.pipeline().get(b"doc_pipeline_get").execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::OptionItem(Some(Item {
    ///         key: "doc_pipeline_get".to_string(),
    ///         flags: 0,
    ///         cas_unique: None,
    ///         data_block: b"value".to_vec()
    ///     }))]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn get(mut self, key: impl AsRef<[u8]>) -> Self {
        self.push_with(PipelineExpect::RetrievalOne, |w| {
            build_retrieval_cmd_into(w, b"get", None, &[key.as_ref()])
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_gets", 0, 0, false, b"value")
    ///     .await?;
    /// let result = conn.pipeline().gets(b"doc_pipeline_gets").execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::OptionItem(Some(item)) => {
    ///         assert_eq!(item.key, "doc_pipeline_gets");
    ///         assert_eq!(item.data_block, b"value");
    ///         assert!(item.cas_unique.is_some());
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gets(mut self, key: impl AsRef<[u8]>) -> Self {
        self.push_with(PipelineExpect::RetrievalOne, |w| {
            build_retrieval_cmd_into(w, b"gets", None, &[key.as_ref()])
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_gat", 7, 0, false, b"value").await?;
    /// let result = conn
    ///     .pipeline()
    ///     .gat(60, b"doc_pipeline_gat")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::OptionItem(Some(item)) => {
    ///         assert_eq!(item.key, "doc_pipeline_gat");
    ///         assert_eq!(item.flags, 7);
    ///         assert_eq!(item.data_block, b"value");
    ///         assert_eq!(item.cas_unique, None);
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gat(mut self, exptime: i64, key: impl AsRef<[u8]>) -> Self {
        self.push_with(PipelineExpect::RetrievalOne, |w| {
            build_retrieval_cmd_into(w, b"gat", Some(exptime), &[key.as_ref()])
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_gats", 7, 0, false, b"value")
    ///     .await?;
    /// let result = conn
    ///     .pipeline()
    ///     .gats(60, b"doc_pipeline_gats")
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::OptionItem(Some(item)) => {
    ///         assert_eq!(item.key, "doc_pipeline_gats");
    ///         assert_eq!(item.flags, 7);
    ///         assert_eq!(item.data_block, b"value");
    ///         assert!(item.cas_unique.is_some());
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gats(mut self, exptime: i64, key: impl AsRef<[u8]>) -> Self {
        self.push_with(PipelineExpect::RetrievalOne, |w| {
            build_retrieval_cmd_into(w, b"gats", Some(exptime), &[key.as_ref()])
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, Item, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_get_multi_a", false).await?;
    /// let _ = conn.delete(b"doc_pipeline_get_multi_b", false).await?;
    /// let result = conn
    ///     .pipeline()
    ///     .get_multi(&[b"doc_pipeline_get_multi_a", b"doc_pipeline_get_multi_b"])
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result, [PipelineResponse::VecItem(Vec::new())]);
    /// conn.set(b"doc_pipeline_get_multi_a", 0, 0, false, b"a")
    ///     .await?;
    /// conn.set(b"doc_pipeline_get_multi_b", 0, 0, false, b"b")
    ///     .await?;
    /// let result = conn
    ///     .pipeline()
    ///     .get_multi(&[b"doc_pipeline_get_multi_a", b"doc_pipeline_get_multi_b"])
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::VecItem(vec![
    ///         Item {
    ///             key: "doc_pipeline_get_multi_a".to_string(),
    ///             flags: 0,
    ///             cas_unique: None,
    ///             data_block: b"a".to_vec()
    ///         },
    ///         Item {
    ///             key: "doc_pipeline_get_multi_b".to_string(),
    ///             flags: 0,
    ///             cas_unique: None,
    ///             data_block: b"b".to_vec()
    ///         }
    ///     ])]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn get_multi(mut self, keys: &[impl AsRef<[u8]>]) -> Self {
        self.push_with(PipelineExpect::RetrievalMulti, |w| {
            build_retrieval_cmd_into(w, b"get", None, keys)
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_gets_multi_a", 0, 0, false, b"a")
    ///     .await?;
    /// conn.set(b"doc_pipeline_gets_multi_b", 0, 0, false, b"b")
    ///     .await?;
    /// let result = conn
    ///     .pipeline()
    ///     .gets_multi(&[b"doc_pipeline_gets_multi_a", b"doc_pipeline_gets_multi_b"])
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::VecItem(items) => {
    ///         assert_eq!(items.len(), 2);
    ///         assert_eq!(items[0].key, "doc_pipeline_gets_multi_a");
    ///         assert_eq!(items[1].key, "doc_pipeline_gets_multi_b");
    ///         assert!(items.iter().all(|item| item.cas_unique.is_some()));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gets_multi(mut self, keys: &[impl AsRef<[u8]>]) -> Self {
        self.push_with(PipelineExpect::RetrievalMulti, |w| {
            build_retrieval_cmd_into(w, b"gets", None, keys)
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, Item, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_gat_multi_a", 0, 0, false, b"a")
    ///     .await?;
    /// conn.set(b"doc_pipeline_gat_multi_b", 0, 0, false, b"b")
    ///     .await?;
    /// let result = conn
    ///     .pipeline()
    ///     .gat_multi(
    ///         60,
    ///         &[b"doc_pipeline_gat_multi_a", b"doc_pipeline_gat_multi_b"],
    ///     )
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(
    ///     result,
    ///     [PipelineResponse::VecItem(vec![
    ///         Item {
    ///             key: "doc_pipeline_gat_multi_a".to_string(),
    ///             flags: 0,
    ///             cas_unique: None,
    ///             data_block: b"a".to_vec()
    ///         },
    ///         Item {
    ///             key: "doc_pipeline_gat_multi_b".to_string(),
    ///             flags: 0,
    ///             cas_unique: None,
    ///             data_block: b"b".to_vec()
    ///         }
    ///     ])]
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gat_multi(mut self, exptime: i64, keys: &[impl AsRef<[u8]>]) -> Self {
        self.push_with(PipelineExpect::RetrievalMulti, |w| {
            build_retrieval_cmd_into(w, b"gat", Some(exptime), keys)
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_gats_multi_a", 0, 0, false, b"a")
    ///     .await?;
    /// conn.set(b"doc_pipeline_gats_multi_b", 0, 0, false, b"b")
    ///     .await?;
    /// let result = conn
    ///     .pipeline()
    ///     .gats_multi(
    ///         60,
    ///         &[b"doc_pipeline_gats_multi_a", b"doc_pipeline_gats_multi_b"],
    ///     )
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::VecItem(items) => {
    ///         assert_eq!(items.len(), 2);
    ///         assert_eq!(items[0].key, "doc_pipeline_gats_multi_a");
    ///         assert_eq!(items[1].key, "doc_pipeline_gats_multi_b");
    ///         assert!(items.iter().all(|item| item.cas_unique.is_some()));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn gats_multi(mut self, exptime: i64, keys: &[impl AsRef<[u8]>]) -> Self {
        self.push_with(PipelineExpect::RetrievalMulti, |w| {
            build_retrieval_cmd_into(w, b"gats", Some(exptime), keys)
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StatsArg};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let result = conn.pipeline().stats(None).execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::HashMap(stats) => {
    ///         assert!(stats.contains_key("pid"));
    ///         assert!(stats.contains_key("uptime"));
    ///         assert!(stats["uptime"].parse::<u64>().is_ok());
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn stats(mut self, arg: Option<StatsArg>) -> Self {
        self.push_with(PipelineExpect::Stats, |w| {
            w.extend_from_slice(build_stats_cmd(arg));
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, SlabsAutomoveArg, StatsArg};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let result = conn
    ///     .pipeline()
    ///     .slabs_automove(SlabsAutomoveArg::Zero)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result, [PipelineResponse::Unit(())]);
    /// let settings = conn.stats(Some(StatsArg::Settings)).await?;
    /// assert_eq!(settings.get("slab_automove").map(String::as_str), Some("0"));
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn slabs_automove(mut self, arg: SlabsAutomoveArg) -> Self {
        self.push_with(PipelineExpect::Ok { noreply: false }, |w| {
            w.extend_from_slice(build_slabs_automove_cmd(arg));
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, PipelineResponse, StatsArg};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn
    ///     .pipeline()
    ///     .lru_crawler(LruCrawlerArg::Enable)
    ///     .execute()
    ///     .await;
    /// let settings = conn.stats(Some(StatsArg::Settings)).await?;
    /// assert_eq!(settings.get("lru_crawler").map(String::as_str), Some("yes"));
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn lru_crawler(mut self, arg: LruCrawlerArg) -> Self {
        self.push_with(PipelineExpect::Ok { noreply: false }, |w| {
            w.extend_from_slice(build_lru_crawler_cmd(arg));
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, PipelineResponse, StatsArg};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn
    ///     .pipeline()
    ///     .lru_crawler(LruCrawlerArg::Enable)
    ///     .execute()
    ///     .await;
    /// let result = conn
    ///     .pipeline()
    ///     .lru_crawler_sleep(1_000_000)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result, [PipelineResponse::Unit(())]);
    /// let settings = conn.stats(Some(StatsArg::Settings)).await?;
    /// assert_eq!(
    ///     settings.get("lru_crawler_sleep").map(String::as_str),
    ///     Some("1000000")
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn lru_crawler_sleep(mut self, microseconds: usize) -> Self {
        self.push_with(PipelineExpect::Ok { noreply: false }, |w| {
            build_lru_crawler_sleep_cmd_into(w, microseconds);
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, PipelineResponse, StatsArg};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn
    ///     .pipeline()
    ///     .lru_crawler(LruCrawlerArg::Enable)
    ///     .execute()
    ///     .await;
    /// let result = conn.pipeline().lru_crawler_tocrawl(1).execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result, [PipelineResponse::Unit(())]);
    /// let settings = conn.stats(Some(StatsArg::Settings)).await?;
    /// assert_eq!(
    ///     settings.get("lru_crawler_tocrawl").map(String::as_str),
    ///     Some("1")
    /// );
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn lru_crawler_tocrawl(mut self, arg: u32) -> Self {
        self.push_with(PipelineExpect::Ok { noreply: false }, |w| {
            build_lru_crawler_tocrawl_cmd_into(w, arg);
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, LruCrawlerCrawlArg, PipelineResponse};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.pipeline()
    ///     .lru_crawler_crawl(LruCrawlerCrawlArg::All)
    ///     .execute()
    ///     .await?;
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn lru_crawler_crawl(mut self, arg: LruCrawlerCrawlArg<'_>) -> Self {
        self.push_with(PipelineExpect::LruCrawler, |w| {
            build_lru_crawler_crawl_cmd_into(w, arg);
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.pipeline().slabs_reassign(1, 2).execute().await?;
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn slabs_reassign(mut self, source_class: isize, dest_class: isize) -> Self {
        self.push_with(PipelineExpect::SlabsReassign, |w| {
            build_slabs_reassign_cmd_into(w, source_class, dest_class);
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, LruCrawlerMetadumpArg, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.pipeline().lru_crawler_metadump(LruCrawlerMetadumpArg::All).execute().await?;
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn lru_crawler_metadump(mut self, arg: LruCrawlerMetadumpArg<'_>) -> Self {
        self.push_with(PipelineExpect::LruCrawlerMetaDump, |w| {
            build_lru_crawler_metadump_cmd_into(w, arg);
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruCrawlerArg, LruCrawlerMgdumpArg, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_mgdump", 0, 0, false, b"value").await?;
    /// conn.pipeline().lru_crawler_mgdump(LruCrawlerMgdumpArg::All).execute().await?;
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn lru_crawler_mgdump(mut self, arg: LruCrawlerMgdumpArg<'_>) -> Self {
        self.push_with(PipelineExpect::LruCrawlerMgDump, |w| {
            build_lru_crawler_mgdump_cmd_into(w, arg);
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let result = conn.pipeline().mn().execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result, [PipelineResponse::Unit(())]);
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn mn(mut self) -> Self {
        self.push_with(PipelineExpect::Mn, |w| {
            w.extend_from_slice(build_mn_cmd());
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_me", 0, 0, false, b"value").await?;
    /// let result = conn.pipeline().me(b"doc_pipeline_me").execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::OptionString(Some(info)) => assert!(info.starts_with("doc_pipeline_me ")),
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn me(mut self, key: impl AsRef<[u8]>) -> Self {
        self.push_with(PipelineExpect::Me, |w| build_me_cmd_into(w, key.as_ref()));
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, MgFlag, MgStatus, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_mg", 7, 0, false, b"hello").await?;
    /// let result = conn
    ///     .pipeline()
    ///     .mg(
    ///         b"doc_pipeline_mg",
    ///         &[
    ///             MgFlag::ReturnKey,
    ///             MgFlag::ReturnFlags,
    ///             MgFlag::ReturnSize,
    ///             MgFlag::ReturnValue,
    ///         ],
    ///     )
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::MetaGet(item) => {
    ///         assert_eq!(item.status, MgStatus::WithBody);
    ///         assert_eq!(item.key, Some("doc_pipeline_mg".to_string()));
    ///         assert_eq!(item.flags, Some(7));
    ///         assert_eq!(item.size, Some(5));
    ///         assert_eq!(item.data_block, Some(b"hello".to_vec()));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn mg(mut self, key: impl AsRef<[u8]>, flags: &[MgFlag]) -> Self {
        self.push_with(PipelineExpect::MetaGet, |w| {
            write_mc_cmd(
                w,
                b"mg",
                key.as_ref(),
                |w| build_mg_flags_into(w, flags),
                None,
            )
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, MsFlag, MsMode, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let result = conn
    ///     .pipeline()
    ///     .ms(
    ///         b"doc_pipeline_ms",
    ///         &[MsFlag::ReturnKey, MsFlag::ReturnSize],
    ///         b"hello",
    ///     )
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::MetaSet(item) => {
    ///         assert_eq!(item.status, StorageResult::Stored);
    ///         assert_eq!(item.key, Some("doc_pipeline_ms".to_string()));
    ///         assert_eq!(item.size, Some(5));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn ms(
        mut self,
        key: impl AsRef<[u8]>,
        flags: &[MsFlag],
        data_block: impl AsRef<[u8]>,
    ) -> Self {
        self.push_with(PipelineExpect::MetaSet, |w| {
            write_mc_cmd(
                w,
                b"ms",
                key.as_ref(),
                |w| build_ms_flags_into(w, flags),
                Some(data_block.as_ref()),
            )
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, MdFlag, MdStatus, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// conn.set(b"doc_pipeline_md", 0, 0, false, b"value").await?;
    /// let result = conn
    ///     .pipeline()
    ///     .md(b"doc_pipeline_md", &[MdFlag::ReturnKey])
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::MetaDelete(item) => {
    ///         assert_eq!(item.status, MdStatus::Deleted);
    ///         assert_eq!(item.key, Some("doc_pipeline_md".to_string()));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn md(mut self, key: impl AsRef<[u8]>, flags: &[MdFlag]) -> Self {
        self.push_with(PipelineExpect::MetaDelete, |w| {
            write_mc_cmd(
                w,
                b"md",
                key.as_ref(),
                |w| build_md_flags_into(w, flags),
                None,
            )
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, MaFlag, MaMode, MaStatus, PipelineResponse, StorageResult};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let _ = conn.delete(b"doc_pipeline_ma", false).await?;
    /// let result = conn
    ///     .pipeline()
    ///     .ma(
    ///         b"doc_pipeline_ma",
    ///         &[
    ///             MaFlag::AutoCreate(0),
    ///             MaFlag::InitValue(5),
    ///             MaFlag::Mode(MaMode::Incr),
    ///             MaFlag::ReturnValue,
    ///             MaFlag::ReturnKey,
    ///         ],
    ///     )
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// match &result[0] {
    ///     PipelineResponse::MetaArithmetic(item) => {
    ///         assert_eq!(item.status, MaStatus::WithBody);
    ///         assert_eq!(item.number, Some(5));
    ///         assert_eq!(item.key, Some("doc_pipeline_ma".to_string()));
    ///     }
    ///     other => panic!("unexpected response: {other:?}"),
    /// }
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn ma(mut self, key: impl AsRef<[u8]>, flags: &[MaFlag]) -> Self {
        self.push_with(PipelineExpect::MetaArithmetic, |w| {
            write_mc_cmd(
                w,
                b"ma",
                key.as_ref(),
                |w| build_ma_flags_into(w, flags),
                None,
            )
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, LruArg, LruMode, PipelineResponse};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let result = conn
    ///     .pipeline()
    ///     .lru(LruArg::Mode(LruMode::Flat))
    ///     .execute()
    ///     .await;
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn lru(mut self, arg: LruArg) -> Self {
        self.push_with(PipelineExpect::Ok { noreply: false }, |w| {
            build_lru_cmd_into(w, arg);
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, VerbosityArg, PipelineResponse};
    /// # use smol::block_on;
    /// #
    /// # block_on(async {
    /// let conn = Connection::default().await?;
    /// let result = conn
    ///     .pipeline()
    ///     .verbosity(VerbosityArg::Off, false)
    ///     .execute()
    ///     .await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result, [PipelineResponse::Unit(())]);
    /// #     Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn verbosity(mut self, arg: VerbosityArg, noreply: bool) -> Self {
        self.push_with(PipelineExpect::Ok { noreply }, |w| {
            build_verbosity_cmd_into(w, arg, noreply);
            Ok(())
        });
        self
    }

    /// # Example
    ///
    /// ```
    /// # use mcmc_rs::{Connection, PipelineResponse};
    /// # use smol::block_on;
    /// # block_on(async {
    /// let conn = Connection::tcp_connect("127.0.0.1:11219").await?;
    /// let result = conn.pipeline().refresh_certs().execute().await?;
    /// let result = result.into_iter().collect::<mcmc_rs::Result<Vec<_>>>()?;
    /// assert_eq!(result, [PipelineResponse::Unit(())]);
    /// # Ok::<(), mcmc_rs::MemcachedError>(())
    /// # }).unwrap()
    /// ```
    pub fn refresh_certs(mut self) -> Self {
        self.push_with(PipelineExpect::Ok { noreply: false }, |w| {
            w.extend_from_slice(build_refresh_certs_cmd());
            Ok(())
        });
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use pretty_assertions::assert_eq;
    use smol::block_on;
    use std::assert_matches;

    #[test]
    fn test_version() {
        block_on(async {
            let mut c = Cursor::new(b"version\r\nVERSION 1.2.3\r\n".to_vec());
            assert_eq!("1.2.3", version_cmd(&mut c).await.unwrap());

            let mut c = Cursor::new(b"version\r\nERROR\r\n".to_vec());
            assert_matches!(
                version_cmd(&mut c).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"version\r\nCLIENT_ERROR client msg error\r\n".to_vec());
            assert_matches!(
                version_cmd(&mut c).await,
                Err(MemcachedError::Protocol(ProtocolError::Client(e)))
                    if e == "client msg error"
            );

            let mut c = Cursor::new(b"version\r\nSERVER_ERROR server msg error\r\n".to_vec());
            assert_matches!(
                version_cmd(&mut c).await,
                Err(MemcachedError::Protocol(ProtocolError::Server(e)))
                    if e == "server msg error"
            );

            let mut c = Cursor::new(b"version\r\nUNEXPECTED_ERROR msg error\r\n".to_vec());
            assert_matches!(
                version_cmd(&mut c).await,
                Err(MemcachedError::Unexpected(e)) if e == "UNEXPECTED_ERROR msg error\r\n"
            );
        })
    }

    #[test]
    fn test_quit() {
        block_on(async {
            let mut c = Cursor::new(b"quit\r\n".to_vec());
            assert!(quit_cmd(&mut c).await.is_ok())
        })
    }

    #[test]
    fn test_shutdown() {
        block_on(async {
            let mut c = Cursor::new(b"shutdown\r\n".to_vec());
            assert!(shutdown_cmd(&mut c, false).await.is_ok());

            let mut c = Cursor::new(b"shutdown graceful\r\n".to_vec());
            assert!(shutdown_cmd(&mut c, true).await.is_ok())
        })
    }

    #[test]
    fn test_cache_memlimit() {
        block_on(async {
            let mut c = Cursor::new(b"cache_memlimit 1\r\nOK\r\n".to_vec());
            assert!(cache_memlimit_cmd(&mut c, 1, false).await.is_ok());

            let mut c = Cursor::new(b"cache_memlimit 1 noreply\r\n".to_vec());
            assert!(cache_memlimit_cmd(&mut c, 1, true).await.is_ok());

            let mut c = Cursor::new(b"cache_memlimit 1\r\nERROR\r\n".to_vec());
            assert_matches!(
                cache_memlimit_cmd(&mut c, 1, false).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );
        })
    }

    #[test]
    fn test_flush_all() {
        block_on(async {
            let mut c = Cursor::new(b"flush_all\r\nOK\r\n".to_vec());
            assert!(flush_all_cmd(&mut c, None, false).await.is_ok());

            let mut c = Cursor::new(b"flush_all 1 noreply\r\n".to_vec());
            assert!(flush_all_cmd(&mut c, Some(1), true).await.is_ok());

            let mut c = Cursor::new(b"flush_all\r\nERROR\r\n".to_vec());
            assert_matches!(
                flush_all_cmd(&mut c, None, false).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );
        })
    }

    #[test]
    fn test_storage() {
        block_on(async {
            let mut c = Cursor::new(b"cas key 0 0 0 0\r\nvalue\r\nSTORED\r\n".to_vec());
            assert_eq!(
                storage_cmd(&mut c, b"cas", b"key", 0, 0, Some(0), false, b"value")
                    .await
                    .unwrap(),
                StorageResult::Stored
            );

            let mut c = Cursor::new(b"append key 0 0 0 noreply\r\nvalue\r\n".to_vec());
            assert_eq!(
                storage_cmd(&mut c, b"append", b"key", 0, 0, None, true, b"value")
                    .await
                    .unwrap(),
                StorageResult::NoReply
            );

            let mut c = Cursor::new(b"prepend key 0 0 0\r\nvalue\r\nNOT_STORED\r\n".to_vec());
            assert_eq!(
                storage_cmd(&mut c, b"prepend", b"key", 0, 0, None, false, b"value")
                    .await
                    .unwrap(),
                StorageResult::NotStored
            );

            let mut c = Cursor::new(b"prepend key 0 0 0\r\nvalue\r\nEXISTS\r\n".to_vec());
            assert_eq!(
                storage_cmd(&mut c, b"prepend", b"key", 0, 0, None, false, b"value")
                    .await
                    .unwrap(),
                StorageResult::Exists
            );

            let mut c = Cursor::new(b"prepend key 0 0 0\r\nvalue\r\nNOT_FOUND\r\n".to_vec());
            assert_eq!(
                storage_cmd(&mut c, b"prepend", b"key", 0, 0, None, false, b"value")
                    .await
                    .unwrap(),
                StorageResult::NotFound
            );

            let mut c = Cursor::new(b"add key 0 0 0\r\nvalue\r\nERROR\r\n".to_vec());
            assert_matches!(
                storage_cmd(&mut c, b"add", b"key", 0, 0, None, false, b"value").await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_delete() {
        block_on(async {
            let mut c = Cursor::new(b"delete key\r\nDELETED\r\n".to_vec());
            assert_eq!(
                delete_cmd(&mut c, b"key", false).await.unwrap(),
                DeleteResult::Deleted
            );

            let mut c = Cursor::new(b"delete key\r\nNOT_FOUND\r\n".to_vec());
            assert_eq!(
                delete_cmd(&mut c, b"key", false).await.unwrap(),
                DeleteResult::NotFound
            );

            let mut c = Cursor::new(b"delete key noreply\r\n".to_vec());
            assert_eq!(
                delete_cmd(&mut c, b"key", true).await.unwrap(),
                DeleteResult::NoReply
            );

            let mut c = Cursor::new(b"delete key\r\nERROR\r\n".to_vec());
            assert_matches!(
                delete_cmd(&mut c, b"key", false).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );
        })
    }

    #[test]
    fn test_auth() {
        block_on(async {
            let mut c = Cursor::new(b"set _ _ _ 3\r\na b\r\nSTORED\r\n".to_vec());
            assert!(auth_cmd(&mut c, b"a", b"b").await.is_ok());

            let mut c = Cursor::new(b"set _ _ _ 3\r\na b\r\nERROR\r\n".to_vec());
            assert_matches!(
                auth_cmd(&mut c, b"a", b"b").await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );
        })
    }

    #[test]
    fn test_incr_decr() {
        block_on(async {
            let mut c = Cursor::new(b"incr key 1\r\n2\r\n".to_vec());
            assert_eq!(
                incr_decr_cmd(&mut c, b"incr", b"key", 1, false)
                    .await
                    .unwrap(),
                IncrDecrResult::Value(2)
            );

            let mut c = Cursor::new(b"incr key 1 noreply\r\n".to_vec());
            assert_eq!(
                incr_decr_cmd(&mut c, b"incr", b"key", 1, true)
                    .await
                    .unwrap(),
                IncrDecrResult::NoReply,
            );

            let mut c = Cursor::new(b"decr key 1\r\n2\r\n".to_vec());
            assert_eq!(
                incr_decr_cmd(&mut c, b"decr", b"key", 1, false)
                    .await
                    .unwrap(),
                IncrDecrResult::Value(2)
            );

            let mut c = Cursor::new(b"decr key 1 noreply\r\n".to_vec());
            assert_eq!(
                incr_decr_cmd(&mut c, b"decr", b"key", 1, true)
                    .await
                    .unwrap(),
                IncrDecrResult::NoReply,
            );

            let mut c = Cursor::new(b"incr key 1\r\nNOT_FOUND\r\n".to_vec());
            assert_eq!(
                incr_decr_cmd(&mut c, b"incr", b"key", 1, false)
                    .await
                    .unwrap(),
                IncrDecrResult::NotFound
            );

            let mut c = Cursor::new(b"incr key 1\r\nERROR\r\n".to_vec());
            assert_matches!(
                incr_decr_cmd(&mut c, b"incr", b"key", 1, false).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );
        })
    }

    #[test]
    fn test_touch() {
        block_on(async {
            let mut c = Cursor::new(b"touch key 0\r\nTOUCHED\r\n".to_vec());
            assert_eq!(
                touch_cmd(&mut c, b"key", 0, false).await.unwrap(),
                TouchResult::Touched
            );

            let mut c = Cursor::new(b"touch key 0\r\nNOT_FOUND\r\n".to_vec());
            assert_eq!(
                touch_cmd(&mut c, b"key", 0, false).await.unwrap(),
                TouchResult::NotFound
            );

            let mut c = Cursor::new(b"touch key 0 noreply\r\n".to_vec());
            assert_eq!(
                touch_cmd(&mut c, b"key", 0, true).await.unwrap(),
                TouchResult::NoReply
            );

            let mut c = Cursor::new(b"touch key 0\r\nERROR\r\n".to_vec());
            assert_matches!(
                touch_cmd(&mut c, b"key", 0, false).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_retrieval() {
        block_on(async {
            let mut c = Cursor::new(b"gets key\r\nEND\r\n".to_vec());
            assert_eq!(
                retrieval_cmd(&mut c, b"gets", None, &[b"key"])
                    .await
                    .unwrap(),
                vec![]
            );

            let mut c = Cursor::new(b"gat 0 key\r\nVALUE key 0 1\r\na\r\nEND\r\n".to_vec());
            assert_eq!(
                retrieval_cmd(&mut c, b"gat", Some(0), &[b"key"])
                    .await
                    .unwrap(),
                vec![Item {
                    key: "key".to_string(),
                    flags: 0,
                    cas_unique: None,
                    data_block: b"a".to_vec(),
                }]
            );

            let mut c = Cursor::new(
                b"gats 0 key key2\r\nVALUE key 0 1 0\r\na\r\nVALUE key2 0 1 0\r\na\r\nEND\r\n"
                    .to_vec(),
            );
            assert_eq!(
                retrieval_cmd(&mut c, b"gats", Some(0), &[b"key", b"key2"])
                    .await
                    .unwrap(),
                vec![
                    Item {
                        key: "key".to_string(),
                        flags: 0,
                        cas_unique: Some(0),
                        data_block: b"a".to_vec()
                    },
                    Item {
                        key: "key2".to_string(),
                        flags: 0,
                        cas_unique: Some(0),
                        data_block: b"a".to_vec()
                    }
                ]
            );

            let mut c = Cursor::new(b"get key\r\nERROR\r\n".to_vec());
            assert_matches!(
                retrieval_cmd(&mut c, b"get", None, &[b"key"]).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_stats() {
        block_on(async {
            let mut c =
                Cursor::new(b"stats\r\nSTAT version 1.2.3\r\nSTAT threads 4\r\nEND\r\n".to_vec());
            assert_eq!(
                stats_cmd(&mut c, None).await.unwrap(),
                HashMap::from([
                    ("version".to_string(), "1.2.3".to_string()),
                    ("threads".to_string(), "4".to_string()),
                ])
            );

            let mut c = Cursor::new(b"stats settings\r\nERROR\r\n".to_vec());
            assert_matches!(
                stats_cmd(&mut c, Some(StatsArg::Settings)).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"stats items\r\nERROR\r\n".to_vec());
            assert_matches!(
                stats_cmd(&mut c, Some(StatsArg::Items)).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"stats sizes\r\nERROR\r\n".to_vec());
            assert_matches!(
                stats_cmd(&mut c, Some(StatsArg::Sizes)).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"stats slabs\r\nERROR\r\n".to_vec());
            assert_matches!(
                stats_cmd(&mut c, Some(StatsArg::Slabs)).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"stats conns\r\nERROR\r\n".to_vec());
            assert_matches!(
                stats_cmd(&mut c, Some(StatsArg::Conns)).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"stats proxy\r\nERROR\r\n".to_vec());
            assert_matches!(
                stats_cmd(&mut c, Some(StatsArg::Proxy)).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_slabs_automove() {
        block_on(async {
            let mut c = Cursor::new(b"slabs automove 0\r\nOK\r\n".to_vec());
            assert!(
                slabs_automove_cmd(&mut c, SlabsAutomoveArg::Zero)
                    .await
                    .is_ok()
            );

            let mut c = Cursor::new(b"slabs automove 1\r\nERROR\r\n".to_vec());
            assert_matches!(
                slabs_automove_cmd(&mut c, SlabsAutomoveArg::One).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"slabs automove 2\r\nERROR\r\n".to_vec());
            assert_matches!(
                slabs_automove_cmd(&mut c, SlabsAutomoveArg::Two).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_lru_crawler() {
        block_on(async {
            let mut c = Cursor::new(b"lru_crawler enable\r\nOK\r\n".to_vec());
            assert!(lru_crawler_cmd(&mut c, LruCrawlerArg::Enable).await.is_ok());

            let mut c = Cursor::new(b"lru_crawler disable\r\nERROR\r\n".to_vec());
            assert_matches!(
                lru_crawler_cmd(&mut c, LruCrawlerArg::Disable).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_lru_crawler_sleep() {
        block_on(async {
            let mut c = Cursor::new(b"lru_crawler sleep 1000000\r\nOK\r\n".to_vec());
            assert!(lru_crawler_sleep_cmd(&mut c, 1_000_000).await.is_ok());

            let mut c = Cursor::new(b"lru_crawler sleep 0\r\nERROR\r\n".to_vec());
            assert_matches!(
                lru_crawler_sleep_cmd(&mut c, 0).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_lru_crawler_tocrawl() {
        block_on(async {
            let mut c = Cursor::new(b"lru_crawler tocrawl 0\r\nOK\r\n".to_vec());
            assert!(lru_crawler_tocrawl_cmd(&mut c, 0).await.is_ok());

            let mut c = Cursor::new(b"lru_crawler tocrawl 0\r\nERROR\r\n".to_vec());
            assert_matches!(
                lru_crawler_tocrawl_cmd(&mut c, 0).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_lru_crawler_crawl() {
        block_on(async {
            let mut c = Cursor::new(b"lru_crawler crawl 1,2,3\r\nOK\r\n".to_vec());
            assert_eq!(
                lru_crawler_crawl_cmd(&mut c, LruCrawlerCrawlArg::Classids(&[1, 2, 3]))
                    .await
                    .unwrap(),
                LruCrawlerResult::Ok
            );

            let mut c = Cursor::new(b"lru_crawler crawl 1,2,3\r\nBUSY msg\r\n".to_vec());
            assert_eq!(
                lru_crawler_crawl_cmd(&mut c, LruCrawlerCrawlArg::Classids(&[1, 2, 3]))
                    .await
                    .unwrap(),
                LruCrawlerResult::Busy("msg".to_string())
            );

            let mut c = Cursor::new(b"lru_crawler crawl 1,2,3\r\nBADCLASS msg\r\n".to_vec());
            assert_eq!(
                lru_crawler_crawl_cmd(&mut c, LruCrawlerCrawlArg::Classids(&[1, 2, 3]))
                    .await
                    .unwrap(),
                LruCrawlerResult::BadClass("msg".to_string())
            );

            let mut c = Cursor::new(b"lru_crawler crawl all\r\nERROR\r\n".to_vec());
            assert_matches!(
                lru_crawler_crawl_cmd(&mut c, LruCrawlerCrawlArg::All).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_slabs_reassign() {
        block_on(async {
            let mut c = Cursor::new(b"slabs reassign 1 10\r\nOK\r\n".to_vec());
            assert_eq!(
                slabs_reassign_cmd(&mut c, 1, 10).await.unwrap(),
                SlabsReassignResult::Ok
            );

            let mut c = Cursor::new(b"slabs reassign 1 10\r\nBUSY msg\r\n".to_vec());
            assert_eq!(
                slabs_reassign_cmd(&mut c, 1, 10).await.unwrap(),
                SlabsReassignResult::Busy("msg".to_string())
            );

            let mut c = Cursor::new(b"slabs reassign 1 10\r\nBADCLASS msg\r\n".to_vec());
            assert_eq!(
                slabs_reassign_cmd(&mut c, 1, 10).await.unwrap(),
                SlabsReassignResult::BadClass("msg".to_string())
            );

            let mut c = Cursor::new(b"slabs reassign 1 10\r\nNOSPARE msg\r\n".to_vec());
            assert_eq!(
                slabs_reassign_cmd(&mut c, 1, 10).await.unwrap(),
                SlabsReassignResult::NoSpare("msg".to_string())
            );

            let mut c = Cursor::new(b"slabs reassign 1 10\r\nNOTFULL msg\r\n".to_vec());
            assert_eq!(
                slabs_reassign_cmd(&mut c, 1, 10).await.unwrap(),
                SlabsReassignResult::NotFull("msg".to_string())
            );

            let mut c = Cursor::new(b"slabs reassign 1 10\r\nUNSAFE msg\r\n".to_vec());
            assert_eq!(
                slabs_reassign_cmd(&mut c, 1, 10).await.unwrap(),
                SlabsReassignResult::UnSafe("msg".to_string())
            );

            let mut c = Cursor::new(b"slabs reassign 1 10\r\nSAME msg\r\n".to_vec());
            assert_eq!(
                slabs_reassign_cmd(&mut c, 1, 10).await.unwrap(),
                SlabsReassignResult::Same("msg".to_string())
            );

            let mut c = Cursor::new(b"slabs reassign 1 10\r\nERROR\r\n".to_vec());
            assert_matches!(
                slabs_reassign_cmd(&mut c, 1, 10).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_lru_crawler_metadump() {
        block_on(async {
            let mut c = Cursor::new(b"lru_crawler metadump all\r\nOK\r\nkey=key exp=-1 la=1745299782 cas=2 fetch=no cls=1 size=63 flags=0\r\nkey=key2 exp=-1 la=1745299782 cas=2 fetch=no cls=1 size=63 flags=0\r\nEND\r\n".to_vec());
            assert_eq!(
                lru_crawler_metadump_cmd(&mut c, LruCrawlerMetadumpArg::All)
                    .await
                    .unwrap(),
                LruCrawlerDumpResult::Ok(vec![
                    "key=key exp=-1 la=1745299782 cas=2 fetch=no cls=1 size=63 flags=0".to_string(),
                    "key=key2 exp=-1 la=1745299782 cas=2 fetch=no cls=1 size=63 flags=0"
                        .to_string()
                ])
            );

            let mut c = Cursor::new(b"lru_crawler metadump all\r\nBUSY msg\r\n".to_vec());
            assert_eq!(
                lru_crawler_metadump_cmd(&mut c, LruCrawlerMetadumpArg::All)
                    .await
                    .unwrap(),
                LruCrawlerDumpResult::Busy("msg".to_string())
            );

            let mut c = Cursor::new(b"lru_crawler metadump all\r\nBADCLASS msg\r\n".to_vec());
            assert_eq!(
                lru_crawler_metadump_cmd(&mut c, LruCrawlerMetadumpArg::All)
                    .await
                    .unwrap(),
                LruCrawlerDumpResult::BadClass("msg".to_string())
            );

            let mut c = Cursor::new(b"lru_crawler metadump 1,2,3\r\nERROR\r\n".to_vec());
            assert_matches!(
                lru_crawler_metadump_cmd(&mut c, LruCrawlerMetadumpArg::Classids(&[1, 2, 3])).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"lru_crawler metadump hash\r\nERROR\r\n".to_vec());
            assert_matches!(
                lru_crawler_metadump_cmd(&mut c, LruCrawlerMetadumpArg::Hash).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_lru_crawler_mgdump() {
        block_on(async {
            let mut c = Cursor::new(
                b"lru_crawler mgdump 1,2,3\r\nOK\r\nmg key\r\nmg key2\r\nEN\r\n".to_vec(),
            );
            assert_eq!(
                lru_crawler_mgdump_cmd(&mut c, LruCrawlerMgdumpArg::Classids(&[1, 2, 3]))
                    .await
                    .unwrap(),
                LruCrawlerDumpResult::Ok(vec!["mg key\r\n".to_string(), "mg key2\r\n".to_string()])
            );

            let mut c = Cursor::new(b"lru_crawler mgdump all\r\nBUSY msg\r\n".to_vec());
            assert_eq!(
                lru_crawler_mgdump_cmd(&mut c, LruCrawlerMgdumpArg::All)
                    .await
                    .unwrap(),
                LruCrawlerDumpResult::Busy("msg".to_string())
            );

            let mut c = Cursor::new(b"lru_crawler mgdump 1,2,3\r\nBADCLASS msg\r\n".to_vec());
            assert_eq!(
                lru_crawler_mgdump_cmd(&mut c, LruCrawlerMgdumpArg::Classids(&[1, 2, 3]))
                    .await
                    .unwrap(),
                LruCrawlerDumpResult::BadClass("msg".to_string())
            );

            let mut c = Cursor::new(b"lru_crawler mgdump hash\r\nERROR\r\n".to_vec());
            assert_matches!(
                lru_crawler_mgdump_cmd(&mut c, LruCrawlerMgdumpArg::Hash).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_mn() {
        block_on(async {
            let mut c = Cursor::new(b"mn\r\nMN\r\n".to_vec());
            assert!(mn_cmd(&mut c).await.is_ok());

            let mut c = Cursor::new(b"mn\r\nERROR\r\n".to_vec());
            assert_matches!(
                mn_cmd(&mut c).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_me() {
        block_on(async {
            let mut c = Cursor::new(b"me key\r\nEN\r\n".to_vec());
            assert!(me_cmd(&mut c, b"key").await.unwrap().is_none());

            let mut c = Cursor::new(
                b"me key\r\nME key exp=-1 la=3 cas=2 fetch=no cls=1 size=63\r\n".to_vec(),
            );
            assert_eq!(
                me_cmd(&mut c, b"key").await.unwrap().unwrap(),
                "key exp=-1 la=3 cas=2 fetch=no cls=1 size=63"
            );

            let mut c = Cursor::new(b"me key\r\nERROR\r\n".to_vec());
            assert_matches!(
                me_cmd(&mut c, b"key").await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );
        })
    }

    #[test]
    fn test_pipeline() {
        block_on(async {
            let cmds = [
                (b"version\r\n".to_vec(), PipelineExpect::Version),
                // b"quit\r\n".to_vec(),
                // b"shutdown\r\n".to_vec(),
                (
                    b"cache_memlimit 1\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: false },
                ),
                (
                    b"cache_memlimit 1 noreply\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: true },
                ),
                (
                    b"flush_all\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: false },
                ),
                (
                    b"flush_all 1 noreply\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: true },
                ),
                (
                    b"cas key 0 0 5 0\r\nvalue\r\n".to_vec(),
                    PipelineExpect::Storage { noreply: false },
                ),
                (
                    b"append key 0 0 5 noreply\r\nvalue\r\n".to_vec(),
                    PipelineExpect::Storage { noreply: true },
                ),
                (
                    b"delete key\r\n".to_vec(),
                    PipelineExpect::Delete { noreply: false },
                ),
                (
                    b"delete key noreply\r\n".to_vec(),
                    PipelineExpect::Delete { noreply: true },
                ),
                (b"set _ _ _ 3\r\na b\r\n".to_vec(), PipelineExpect::Auth),
                (
                    b"incr key 1\r\n".to_vec(),
                    PipelineExpect::IncrDecr { noreply: false },
                ),
                (
                    b"incr key 1 noreply\r\n".to_vec(),
                    PipelineExpect::IncrDecr { noreply: true },
                ),
                (
                    b"touch key 0\r\n".to_vec(),
                    PipelineExpect::Touch { noreply: false },
                ),
                (
                    b"touch key 0 noreply\r\n".to_vec(),
                    PipelineExpect::Touch { noreply: true },
                ),
                (b"gets key\r\n".to_vec(), PipelineExpect::RetrievalOne),
                (b"get key key2\r\n".to_vec(), PipelineExpect::RetrievalMulti),
                (
                    b"gat 0 key key2\r\n".to_vec(),
                    PipelineExpect::RetrievalMulti,
                ),
                (b"gats 0 key\r\n".to_vec(), PipelineExpect::RetrievalOne),
                (b"stats\r\n".to_vec(), PipelineExpect::Stats),
                (
                    b"slabs automove 0\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: false },
                ),
                (
                    b"lru_crawler enable\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: false },
                ),
                (
                    b"lru_crawler disable\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: false },
                ),
                (
                    b"lru_crawler sleep 1000000\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: false },
                ),
                (
                    b"lru_crawler tocrawl 0\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: false },
                ),
                (
                    b"lru_crawler crawl 1,2,3\r\n".to_vec(),
                    PipelineExpect::LruCrawler,
                ),
                (
                    b"slabs reassign 1 10\r\n".to_vec(),
                    PipelineExpect::SlabsReassign,
                ),
                (
                    b"lru_crawler metadump all\r\n".to_vec(),
                    PipelineExpect::LruCrawlerMetaDump,
                ),
                (
                    b"lru_crawler mgdump 3\r\n".to_vec(),
                    PipelineExpect::LruCrawlerMgDump,
                ),
                (b"mn\r\n".to_vec(), PipelineExpect::Mn),
                (b"me key\r\n".to_vec(), PipelineExpect::Me),
                (
                    b"mg 44OG44K544OI b c f h k l Oopaque s t u E0 N0 R0 T0 v\r\n".to_vec(),
                    PipelineExpect::MetaGet,
                ),
                (
                    b"ms 44OG44K544OI 2 b c C0 E0 F0 I k Oopaque s T0 MS N0\r\nhi\r\n".to_vec(),
                    PipelineExpect::MetaSet,
                ),
                (
                    b"md 44OG44K544OI b C0 E0 I k Oopaque T0 x\r\n".to_vec(),
                    PipelineExpect::MetaDelete,
                ),
                (
                    b"ma 44OG44K544OI b C0 E0 N0 J0 D0 T0 M+ Oopaque t c v k\r\n".to_vec(),
                    PipelineExpect::MetaArithmetic,
                ),
                (
                    b"lru mode flat\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: false },
                ),
                (
                    b"verbosity 0\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: false },
                ),
                (
                    b"refresh_certs\r\n".to_vec(),
                    PipelineExpect::Ok { noreply: false },
                ),
            ];
            let rps = b"\
                VERSION 1.2.3\r\n\
                OK\r\n\
                OK\r\n\
                STORED\r\n\
                DELETED\r\n\
                STORED\r\n\
                2\r\n\
                TOUCHED\r\n\
                END\r\n\
                END\r\n\
                VALUE key 0 1 0\r\na\r\nVALUE key2 0 1 0\r\na\r\nEND\r\n\
                VALUE key 0 1 0\r\na\r\nEND\r\n\
                STAT version 1.2.3\r\nSTAT threads 4\r\nEND\r\n\
                OK\r\n\
                OK\r\n\
                OK\r\n\
                OK\r\n\
                OK\r\n\
                OK\r\n\
                OK\r\n\
                OK\r\nkey=key exp=-1 la=1745299782 cas=2 fetch=no cls=1 size=63 flags=0\r\nkey=key2 exp=-1 la=1745299782 cas=2 fetch=no cls=1 size=63 flags=0\r\nEND\r\n\
                OK\r\nmg key\r\nmg key2\r\nEN\r\n\
                MN\r\n\
                ME key exp=-1 la=3 cas=2 fetch=no cls=1 size=63\r\n\
                VA 1 b c0 f0 h0 k44OG44K544OI l0 Oopaque s0 t0 W X Z\r\nA\r\n\
                HD b c0 k44OG44K544OI Oopaque s0\r\n\
                HD k44OG44K544OI Oopaque b\r\n\
                VA 2 Oopaque t0 c0 k44OG44K544OI b\r\n10\r\n\
                OK\r\n\
                OK\r\n\
                OK\r\n\
                ";
            let mut c = Cursor::new(
                [
                    cmds.iter().flat_map(|x| &x.0).copied().collect::<Vec<_>>(),
                    rps.to_vec(),
                ]
                .concat(),
            );
            assert_eq!(
                execute_cmd(&mut c, &cmds)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|x| x.unwrap())
                    .collect::<Vec<_>>(),
                [
                    PipelineResponse::String("1.2.3".to_string()),
                    PipelineResponse::Unit(()),
                    PipelineResponse::Unit(()),
                    PipelineResponse::Unit(()),
                    PipelineResponse::Unit(()),
                    PipelineResponse::StorageResult(StorageResult::Stored),
                    PipelineResponse::StorageResult(StorageResult::NoReply),
                    PipelineResponse::DeleteResult(DeleteResult::Deleted),
                    PipelineResponse::DeleteResult(DeleteResult::NoReply),
                    PipelineResponse::Unit(()),
                    PipelineResponse::IncrDecrResult(IncrDecrResult::Value(2)),
                    PipelineResponse::IncrDecrResult(IncrDecrResult::NoReply),
                    PipelineResponse::TouchResult(TouchResult::Touched),
                    PipelineResponse::TouchResult(TouchResult::NoReply),
                    PipelineResponse::OptionItem(None),
                    PipelineResponse::VecItem(Vec::new()),
                    PipelineResponse::VecItem(vec![
                        Item {
                            key: "key".to_string(),
                            flags: 0,
                            cas_unique: Some(0),
                            data_block: b"a".to_vec()
                        },
                        Item {
                            key: "key2".to_string(),
                            flags: 0,
                            cas_unique: Some(0),
                            data_block: b"a".to_vec()
                        }
                    ]),
                    PipelineResponse::OptionItem(Some(Item {
                        key: "key".to_string(),
                        flags: 0,
                        cas_unique: Some(0),
                        data_block: b"a".to_vec()
                    })),
                    PipelineResponse::HashMap(HashMap::from([
                        ("threads".to_string(), "4".to_string()),
                        ("version".to_string(), "1.2.3".to_string())
                    ])),
                    PipelineResponse::Unit(()),
                    PipelineResponse::Unit(()),
                    PipelineResponse::Unit(()),
                    PipelineResponse::Unit(()),
                    PipelineResponse::Unit(()),
                    PipelineResponse::LruCrawlerResult(LruCrawlerResult::Ok),
                    PipelineResponse::SlabsReassignResult(SlabsReassignResult::Ok),
                    PipelineResponse::LruCrawlerDumpResult(LruCrawlerDumpResult::Ok(vec![
                        "key=key exp=-1 la=1745299782 cas=2 fetch=no cls=1 size=63 flags=0"
                            .to_string(),
                        "key=key2 exp=-1 la=1745299782 cas=2 fetch=no cls=1 size=63 flags=0"
                            .to_string()
                    ])),
                    PipelineResponse::LruCrawlerDumpResult(LruCrawlerDumpResult::Ok(vec![
                        "mg key\r\n".to_string(),
                        "mg key2\r\n".to_string()
                    ])),
                    PipelineResponse::Unit(()),
                    PipelineResponse::OptionString(Some(
                        "key exp=-1 la=3 cas=2 fetch=no cls=1 size=63".to_string()
                    )),
                    PipelineResponse::MetaGet(MgItem {
                        status: MgStatus::WithBody,
                        base64_key: true,
                        cas: Some(0),
                        flags: Some(0),
                        hit: Some(0),
                        key: Some("44OG44K544OI".to_string()),
                        last_access_ttl: Some(0),
                        opaque: Some("opaque".to_string()),
                        size: Some(0),
                        ttl: Some(0),
                        data_block: Some(b"A".to_vec()),
                        won_recache: true,
                        stale: true,
                        already_win: true
                    }),
                    PipelineResponse::MetaSet(MsItem {
                        status: StorageResult::Stored,
                        cas: Some(0),
                        key: Some("44OG44K544OI".to_string()),
                        opaque: Some("opaque".to_string()),
                        size: Some(0),
                        base64_key: true
                    }),
                    PipelineResponse::MetaDelete(MdItem {
                        status: MdStatus::Deleted,
                        key: Some("44OG44K544OI".to_string()),
                        opaque: Some("opaque".to_string()),
                        base64_key: true
                    }),
                    PipelineResponse::MetaArithmetic(MaItem {
                        status: MaStatus::WithBody,
                        opaque: Some("opaque".to_string()),
                        ttl: Some(0),
                        cas: Some(0),
                        number: Some(10),
                        key: Some("44OG44K544OI".to_string()),
                        base64_key: true
                    }),
                    PipelineResponse::Unit(()),
                    PipelineResponse::Unit(()),
                    PipelineResponse::Unit(()),
                ]
            );

            let cmds = [
                (b"version\r\n".to_vec(), PipelineExpect::Version),
                (b"version\r\n".to_vec(), PipelineExpect::Version),
                (b"version\r\n".to_vec(), PipelineExpect::Version),
            ];
            let rps = b"\
                VERSION 1.2.3\r\n\
                ERROR\r\n\
                VERSION 1.2.3\r\n\
                ";
            let mut c = Cursor::new(
                [
                    cmds.iter().flat_map(|x| &x.0).copied().collect::<Vec<_>>(),
                    rps.to_vec(),
                ]
                .concat(),
            );
            assert_matches!(
                execute_cmd(&mut c, &cmds).await.unwrap().as_slice(),
                [
                    Ok(PipelineResponse::String(_)),
                    Err(MemcachedError::Protocol(ProtocolError::UnknownCommand)),
                    Ok(PipelineResponse::String(_)),
                ]
            );
        })
    }

    #[test]
    fn test_watch() {
        block_on(async {
            let mut c = Cursor::new(b"watch fetchers mutations evictions connevents proxyreqs proxyevents proxyuser deletions\r\nOK\r\n".to_vec());
            assert!(
                watch_cmd(
                    &mut c,
                    &[
                        WatchArg::Fetchers,
                        WatchArg::Mutations,
                        WatchArg::Evictions,
                        WatchArg::Connevents,
                        WatchArg::Proxyreqs,
                        WatchArg::Proxyevents,
                        WatchArg::Proxyuser,
                        WatchArg::Deletions
                    ]
                )
                .await
                .is_ok()
            );

            let mut c = Cursor::new(b"watch fetchers mutations\r\nERROR\r\n".to_vec());
            assert_matches!(
                watch_cmd(&mut c, &[WatchArg::Fetchers, WatchArg::Mutations]).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );
        })
    }

    #[test]
    fn test_mg() {
        block_on(async {
            let mut c = Cursor::new(b"mg key b Pauth-pool Leu-central\r\nEN b\r\n".to_vec());
            assert_eq!(
                mg_cmd(
                    &mut c,
                    b"key",
                    &[
                        MgFlag::Base64Key,
                        MgFlag::ProxyHint("auth-pool".to_string()),
                        MgFlag::LocationHint("eu-central".to_string())
                    ]
                )
                .await
                .unwrap(),
                MgItem {
                    status: MgStatus::NotFound,
                    base64_key: true,
                    cas: None,
                    flags: None,
                    hit: None,
                    key: None,
                    last_access_ttl: None,
                    opaque: None,
                    size: None,
                    ttl: None,
                    data_block: None,
                    already_win: false,
                    won_recache: false,
                    stale: false,
                }
            );

            let mut c = Cursor::new(b"mg 44OG44K544OI b c C0 f h k l Oopaque s t u E0 N0 R0 T0\r\nHD b c0 f0 h0 k44OG44K544OI l0 Oopaque s0 t0 W X Z\r\n".to_vec());
            assert_eq!(
                mg_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MgFlag::Base64Key,
                        MgFlag::ReturnCas,
                        MgFlag::CheckCas(0),
                        MgFlag::ReturnFlags,
                        MgFlag::ReturnHit,
                        MgFlag::ReturnKey,
                        MgFlag::ReturnLastAccess,
                        MgFlag::Opaque("opaque".to_string()),
                        MgFlag::ReturnSize,
                        MgFlag::ReturnTtl,
                        MgFlag::UnBump,
                        MgFlag::NewCas(0),
                        MgFlag::Autovivify(0),
                        MgFlag::RecacheTtl(0),
                        MgFlag::UpdateTtl(0),
                    ]
                )
                .await
                .unwrap(),
                MgItem {
                    status: MgStatus::WithoutBody,
                    base64_key: true,
                    cas: Some(0),
                    flags: Some(0),
                    hit: Some(0),
                    key: Some("44OG44K544OI".to_string()),
                    last_access_ttl: Some(0),
                    opaque: Some("opaque".to_string()),
                    size: Some(0),
                    ttl: Some(0),
                    data_block: None,
                    already_win: true,
                    won_recache: true,
                    stale: true,
                }
            );

            let mut c = Cursor::new(b"mg 44OG44K544OI b c C0 f h k l Oopaque s t u E0 N0 R0 T0 v\r\nVA 1 b c0 f0 h0 k44OG44K544OI l0 Oopaque s0 t0 W X Z\r\nA\r\n".to_vec());
            assert_eq!(
                mg_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MgFlag::Base64Key,
                        MgFlag::ReturnCas,
                        MgFlag::CheckCas(0),
                        MgFlag::ReturnFlags,
                        MgFlag::ReturnHit,
                        MgFlag::ReturnKey,
                        MgFlag::ReturnLastAccess,
                        MgFlag::Opaque("opaque".to_string()),
                        MgFlag::ReturnSize,
                        MgFlag::ReturnTtl,
                        MgFlag::UnBump,
                        MgFlag::ReturnValue,
                        MgFlag::NewCas(0),
                        MgFlag::Autovivify(0),
                        MgFlag::RecacheTtl(0),
                        MgFlag::UpdateTtl(0),
                    ]
                )
                .await
                .unwrap(),
                MgItem {
                    status: MgStatus::WithBody,
                    base64_key: true,
                    cas: Some(0),
                    flags: Some(0),
                    hit: Some(0),
                    key: Some("44OG44K544OI".to_string()),
                    last_access_ttl: Some(0),
                    opaque: Some("opaque".to_string()),
                    size: Some(0),
                    ttl: Some(0),
                    data_block: Some(b"A".to_vec()),
                    already_win: true,
                    won_recache: true,
                    stale: true,
                }
            );

            let mut c = Cursor::new(
                b"mg 44OG44K544OI b c f h k l Oopaque s t u E0 N0 R0 T0 v\r\nERROR\r\n".to_vec(),
            );
            assert_matches!(
                mg_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MgFlag::Base64Key,
                        MgFlag::ReturnCas,
                        MgFlag::ReturnFlags,
                        MgFlag::ReturnHit,
                        MgFlag::ReturnKey,
                        MgFlag::ReturnLastAccess,
                        MgFlag::Opaque("opaque".to_string()),
                        MgFlag::ReturnSize,
                        MgFlag::ReturnTtl,
                        MgFlag::UnBump,
                        MgFlag::ReturnValue,
                        MgFlag::NewCas(0),
                        MgFlag::Autovivify(0),
                        MgFlag::RecacheTtl(0),
                        MgFlag::UpdateTtl(0),
                    ]
                )
                .await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );
        })
    }

    #[test]
    fn test_ms() {
        block_on(async {
            let mut c = Cursor::new(
                b"ms 44OG44K544OI 2 b c C0 E0 F0 I k Oopaque s T0 MP N0 Pauth-pool Leu-central\r\nhi\r\nNF\r\n".to_vec(),
            );
            assert_eq!(
                ms_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MsFlag::Base64Key,
                        MsFlag::ReturnCas,
                        MsFlag::CompareCas(0),
                        MsFlag::NewCas(0),
                        MsFlag::SetFlags(0),
                        MsFlag::Invalidate,
                        MsFlag::ReturnKey,
                        MsFlag::Opaque("opaque".to_string()),
                        MsFlag::ReturnSize,
                        MsFlag::Ttl(0),
                        MsFlag::Mode(MsMode::Prepend),
                        MsFlag::Autovivify(0),
                        MsFlag::ProxyHint("auth-pool".to_string()),
                        MsFlag::LocationHint("eu-central".to_string())
                    ],
                    b"hi"
                )
                .await
                .unwrap(),
                MsItem {
                    status: StorageResult::NotFound,
                    cas: None,
                    key: None,
                    opaque: None,
                    size: None,
                    base64_key: false
                }
            );

            let mut c = Cursor::new(b"ms 44OG44K544OI 2 MR\r\nhi\r\nEX\r\n".to_vec());
            assert_eq!(
                ms_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[MsFlag::Mode(MsMode::Replace)],
                    b"hi"
                )
                .await
                .unwrap(),
                MsItem {
                    status: StorageResult::Exists,
                    cas: None,
                    key: None,
                    opaque: None,
                    size: None,
                    base64_key: false
                }
            );

            let mut c = Cursor::new(
                b"ms 44OG44K544OI 2 b c C0 E0 F0 I k Oopaque s T0 ME N0\r\nhi\r\nNS\r\n".to_vec(),
            );
            assert_eq!(
                ms_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MsFlag::Base64Key,
                        MsFlag::ReturnCas,
                        MsFlag::CompareCas(0),
                        MsFlag::NewCas(0),
                        MsFlag::SetFlags(0),
                        MsFlag::Invalidate,
                        MsFlag::ReturnKey,
                        MsFlag::Opaque("opaque".to_string()),
                        MsFlag::ReturnSize,
                        MsFlag::Ttl(0),
                        MsFlag::Mode(MsMode::Add),
                        MsFlag::Autovivify(0)
                    ],
                    b"hi"
                )
                .await
                .unwrap(),
                MsItem {
                    status: StorageResult::NotStored,
                    cas: None,
                    key: None,
                    opaque: None,
                    size: None,
                    base64_key: false
                }
            );

            let mut c = Cursor::new(
                b"ms 44OG44K544OI 2 b c C0 E0 F0 I k Oopaque s T0 ME N0\r\nhi\r\nERROR\r\n"
                    .to_vec(),
            );
            assert_matches!(
                ms_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MsFlag::Base64Key,
                        MsFlag::ReturnCas,
                        MsFlag::CompareCas(0),
                        MsFlag::NewCas(0),
                        MsFlag::SetFlags(0),
                        MsFlag::Invalidate,
                        MsFlag::ReturnKey,
                        MsFlag::Opaque("opaque".to_string()),
                        MsFlag::ReturnSize,
                        MsFlag::Ttl(0),
                        MsFlag::Mode(MsMode::Append),
                        MsFlag::Autovivify(0)
                    ],
                    b"hi"
                )
                .await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(
                b"ms 44OG44K544OI 2 b c C0 E0 F0 I k Oopaque s T0 MS N0\r\nhi\r\nHD b c0 k44OG44K544OI Oopaque s0\r\n".to_vec(),
            );
            assert_eq!(
                ms_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MsFlag::Base64Key,
                        MsFlag::ReturnCas,
                        MsFlag::CompareCas(0),
                        MsFlag::NewCas(0),
                        MsFlag::SetFlags(0),
                        MsFlag::Invalidate,
                        MsFlag::ReturnKey,
                        MsFlag::Opaque("opaque".to_string()),
                        MsFlag::ReturnSize,
                        MsFlag::Ttl(0),
                        MsFlag::Mode(MsMode::Set),
                        MsFlag::Autovivify(0)
                    ],
                    b"hi"
                )
                .await
                .unwrap(),
                MsItem {
                    status: StorageResult::Stored,
                    cas: Some(0),
                    key: Some("44OG44K544OI".to_string()),
                    opaque: Some("opaque".to_string()),
                    size: Some(0),
                    base64_key: true
                }
            );
        })
    }

    #[test]
    fn test_md() {
        block_on(async {
            let mut c = Cursor::new(
                b"md 44OG44K544OI b C0 E0 I k Oopaque T0 x Pauth-pool Leu-central\r\nNF\r\n"
                    .to_vec(),
            );
            assert_eq!(
                md_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MdFlag::Base64Key,
                        MdFlag::CompareCas(0),
                        MdFlag::NewCas(0),
                        MdFlag::Invalidate,
                        MdFlag::ReturnKey,
                        MdFlag::Opaque("opaque".to_string()),
                        MdFlag::UpdateTtl(0),
                        MdFlag::LeaveKey,
                        MdFlag::ProxyHint("auth-pool".to_string()),
                        MdFlag::LocationHint("eu-central".to_string())
                    ]
                )
                .await
                .unwrap(),
                MdItem {
                    status: MdStatus::NotFound,
                    key: None,
                    opaque: None,
                    base64_key: false,
                }
            );

            let mut c = Cursor::new(b"md 44OG44K544OI\r\nEX\r\n".to_vec());
            assert_eq!(
                md_cmd(&mut c, b"44OG44K544OI", &[]).await.unwrap(),
                MdItem {
                    status: MdStatus::Exists,
                    key: None,
                    opaque: None,
                    base64_key: false,
                }
            );

            let mut c = Cursor::new(
                b"md 44OG44K544OI b C0 E0 I k Oopaque T0 x\r\nHD k44OG44K544OI Oopaque b\r\n"
                    .to_vec(),
            );
            assert_eq!(
                md_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MdFlag::Base64Key,
                        MdFlag::CompareCas(0),
                        MdFlag::NewCas(0),
                        MdFlag::Invalidate,
                        MdFlag::ReturnKey,
                        MdFlag::Opaque("opaque".to_string()),
                        MdFlag::UpdateTtl(0),
                        MdFlag::LeaveKey,
                    ]
                )
                .await
                .unwrap(),
                MdItem {
                    status: MdStatus::Deleted,
                    key: Some("44OG44K544OI".to_string()),
                    opaque: Some("opaque".to_string()),
                    base64_key: true
                }
            );

            let mut c =
                Cursor::new(b"md 44OG44K544OI b C0 E0 I k Oopaque T0 x\r\nERROR\r\n".to_vec());
            assert_matches!(
                md_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MdFlag::Base64Key,
                        MdFlag::CompareCas(0),
                        MdFlag::NewCas(0),
                        MdFlag::Invalidate,
                        MdFlag::ReturnKey,
                        MdFlag::Opaque("opaque".to_string()),
                        MdFlag::UpdateTtl(0),
                        MdFlag::LeaveKey,
                    ]
                )
                .await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_ma() {
        block_on(async {
            let mut c = Cursor::new(
                b"ma 44OG44K544OI b C0 E0 N0 J0 D0 T0 M+ Oopaque t c v k Pauth-pool Leu-central\r\nNF\r\n".to_vec(),
            );
            assert_eq!(
                ma_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MaFlag::Base64Key,
                        MaFlag::CompareCas(0),
                        MaFlag::NewCas(0),
                        MaFlag::AutoCreate(0),
                        MaFlag::InitValue(0),
                        MaFlag::DeltaApply(0),
                        MaFlag::UpdateTtl(0),
                        MaFlag::Mode(MaMode::Incr),
                        MaFlag::Opaque("opaque".to_string()),
                        MaFlag::ReturnTtl,
                        MaFlag::ReturnCas,
                        MaFlag::ReturnValue,
                        MaFlag::ReturnKey,
                        MaFlag::ProxyHint("auth-pool".to_string()),
                        MaFlag::LocationHint("eu-central".to_string())
                    ],
                )
                .await
                .unwrap(),
                MaItem {
                    status: MaStatus::NotFound,
                    opaque: None,
                    ttl: None,
                    cas: None,
                    number: None,
                    key: None,
                    base64_key: false,
                }
            );

            let mut c = Cursor::new(
            b"ma 44OG44K544OI b C0 E0 N0 J0 D0 T0 M+ Oopaque t c v k\r\nNS Oopaque t0 c0 k44OG44K544OI b\r\n"
                .to_vec(),
        );
            assert_eq!(
                ma_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MaFlag::Base64Key,
                        MaFlag::CompareCas(0),
                        MaFlag::NewCas(0),
                        MaFlag::AutoCreate(0),
                        MaFlag::InitValue(0),
                        MaFlag::DeltaApply(0),
                        MaFlag::UpdateTtl(0),
                        MaFlag::Mode(MaMode::Incr),
                        MaFlag::Opaque("opaque".to_string()),
                        MaFlag::ReturnTtl,
                        MaFlag::ReturnCas,
                        MaFlag::ReturnValue,
                        MaFlag::ReturnKey,
                    ],
                )
                .await
                .unwrap(),
                MaItem {
                    status: MaStatus::NotStored,
                    opaque: Some("opaque".to_string()),
                    ttl: Some(0),
                    cas: Some(0),
                    number: None,
                    key: Some("44OG44K544OI".to_string()),
                    base64_key: true,
                }
            );

            let mut c = Cursor::new(b"ma 44OG44K544OI\r\nEX\r\n".to_vec());
            assert_eq!(
                ma_cmd(&mut c, b"44OG44K544OI", &[],).await.unwrap(),
                MaItem {
                    status: MaStatus::Exists,
                    opaque: None,
                    ttl: None,
                    cas: None,
                    number: None,
                    key: None,
                    base64_key: false,
                }
            );
            let mut c = Cursor::new(b"ma 44OG44K544OI\r\nHD\r\n".to_vec());
            assert_eq!(
                ma_cmd(&mut c, b"44OG44K544OI", &[],).await.unwrap(),
                MaItem {
                    status: MaStatus::WithoutBody,
                    opaque: None,
                    ttl: None,
                    cas: None,
                    number: None,
                    key: None,
                    base64_key: false,
                }
            );

            let mut c = Cursor::new(
            b"ma 44OG44K544OI b C0 E0 N0 J0 D0 T0 M+ Oopaque t c v k\r\nVA 2 Oopaque t0 c0 k44OG44K544OI b\r\n10\r\n"
                .to_vec(),
        );
            assert_eq!(
                ma_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MaFlag::Base64Key,
                        MaFlag::CompareCas(0),
                        MaFlag::NewCas(0),
                        MaFlag::AutoCreate(0),
                        MaFlag::InitValue(0),
                        MaFlag::DeltaApply(0),
                        MaFlag::UpdateTtl(0),
                        MaFlag::Mode(MaMode::Incr),
                        MaFlag::Opaque("opaque".to_string()),
                        MaFlag::ReturnTtl,
                        MaFlag::ReturnCas,
                        MaFlag::ReturnValue,
                        MaFlag::ReturnKey,
                    ],
                )
                .await
                .unwrap(),
                MaItem {
                    status: MaStatus::WithBody,
                    opaque: Some("opaque".to_string()),
                    ttl: Some(0),
                    cas: Some(0),
                    number: Some(10),
                    key: Some("44OG44K544OI".to_string()),
                    base64_key: true,
                }
            );

            let mut c = Cursor::new(
                b"ma 44OG44K544OI b C0 E0 N0 J0 D0 T0 M+ Oopaque t c v k\r\nERROR\r\n".to_vec(),
            );
            assert_matches!(
                ma_cmd(
                    &mut c,
                    b"44OG44K544OI",
                    &[
                        MaFlag::Base64Key,
                        MaFlag::CompareCas(0),
                        MaFlag::NewCas(0),
                        MaFlag::AutoCreate(0),
                        MaFlag::InitValue(0),
                        MaFlag::DeltaApply(0),
                        MaFlag::UpdateTtl(0),
                        MaFlag::Mode(MaMode::Decr),
                        MaFlag::Opaque("opaque".to_string()),
                        MaFlag::ReturnTtl,
                        MaFlag::ReturnCas,
                        MaFlag::ReturnValue,
                        MaFlag::ReturnKey,
                    ],
                )
                .await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            )
        })
    }

    #[test]
    fn test_lru() {
        block_on(async {
            let mut c = Cursor::new(b"lru mode flat\r\nERROR\r\n".to_vec());
            assert_matches!(
                lru_cmd(&mut c, LruArg::Mode(LruMode::Flat)).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"lru mode segmented\r\nOK\r\n".to_vec());
            assert!(
                lru_cmd(&mut c, LruArg::Mode(LruMode::Segmented))
                    .await
                    .is_ok()
            );

            let mut c = Cursor::new(b"lru tune 10 25 0.1 2\r\nOK\r\n".to_vec());
            assert!(
                lru_cmd(
                    &mut c,
                    LruArg::Tune {
                        percent_hot: 10,
                        percent_warm: 25,
                        max_hot_factor: 0.1,
                        max_warm_factor: 2.0
                    }
                )
                .await
                .is_ok()
            );

            let mut c = Cursor::new(b"lru temp_ttl 0\r\nOK\r\n".to_vec());
            assert!(lru_cmd(&mut c, LruArg::TempTtl(0)).await.is_ok())
        })
    }

    #[test]
    fn test_verbosity() {
        block_on(async {
            let mut c = Cursor::new(b"verbosity 0\r\nERROR\r\n".to_vec());
            assert_matches!(
                verbosity_cmd(&mut c, VerbosityArg::Off, false).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"verbosity 0 noreply\r\n".to_vec());
            assert_eq!(
                verbosity_cmd(&mut c, VerbosityArg::Off, true)
                    .await
                    .unwrap(),
                ()
            );

            let mut c = Cursor::new(b"verbosity 1\r\nOK\r\n".to_vec());
            assert_eq!(
                verbosity_cmd(&mut c, VerbosityArg::Error, false)
                    .await
                    .unwrap(),
                ()
            );

            let mut c = Cursor::new(b"verbosity 2\r\nOK\r\n".to_vec());
            assert_eq!(
                verbosity_cmd(&mut c, VerbosityArg::Info, false)
                    .await
                    .unwrap(),
                ()
            );

            let mut c = Cursor::new(b"verbosity 3\r\nOK\r\n".to_vec());
            assert_eq!(
                verbosity_cmd(&mut c, VerbosityArg::Debug, false)
                    .await
                    .unwrap(),
                ()
            );
        })
    }

    #[test]
    fn test_refresh_certs() {
        block_on(async {
            let mut c = Cursor::new(b"refresh_certs\r\nERROR\r\n".to_vec());
            assert_matches!(
                refresh_certs_cmd(&mut c).await,
                Err(MemcachedError::Protocol(ProtocolError::UnknownCommand))
            );

            let mut c = Cursor::new(b"refresh_certs\r\nOK\r\n".to_vec());
            assert!(refresh_certs_cmd(&mut c).await.is_ok());
        })
    }

    #[test]
    fn test_validate_key() {
        assert!(validate_key(b"valid_key:123").is_ok());
        assert!(validate_key("ключ_utf8".as_bytes()).is_ok());
        assert!(validate_key(&[b'a'; 250]).is_ok());

        assert_matches!(validate_key(b""), Err(MemcachedError::InvalidInput(_)));
        assert_matches!(
            validate_key(&[b'a'; 251]),
            Err(MemcachedError::InvalidInput(_))
        );
        assert_matches!(
            validate_key(b"bad key"),
            Err(MemcachedError::InvalidInput(_))
        );
        assert_matches!(
            validate_key(b"bad\r\nkey"),
            Err(MemcachedError::InvalidInput(_))
        );
        assert_matches!(
            validate_key(b"bad\0key"),
            Err(MemcachedError::InvalidInput(_))
        );
        assert_matches!(
            validate_key(b"bad\x7fkey"),
            Err(MemcachedError::InvalidInput(_))
        );
    }

    #[test]
    fn test_invalid_key_does_not_write_to_stream() {
        block_on(async {
            let mut c = Cursor::new(Vec::new());
            assert_matches!(
                storage_cmd(&mut c, b"set", b"bad key", 0, 0, None, false, b"value").await,
                Err(MemcachedError::InvalidInput(_))
            );
            assert!(c.get_ref().is_empty());

            let mut c = Cursor::new(Vec::new());
            assert_matches!(
                retrieval_cmd(&mut c, b"get", None, &[b"ok_key", b"bad\nkey"]).await,
                Err(MemcachedError::InvalidInput(_))
            );
            assert!(c.get_ref().is_empty());
        });
    }
}

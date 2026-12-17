use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use futures_channel::oneshot;

use super::*;

macro_rules! for_each_connection_command {
    ($callback:ident) => {
        $callback! {
            version() -> Result<String>;
            cache_memlimit(limit: usize, noreply: bool) -> Result<()>;
            flush_all(exptime: Option<i64>, noreply: bool) -> Result<()>;
            set(
                key: impl AsRef<[u8]>,
                flags: u32,
                exptime: i64,
                noreply: bool,
                data_block: impl AsRef<[u8]>
            ) -> Result<StorageResult>;
            add(
                key: impl AsRef<[u8]>,
                flags: u32,
                exptime: i64,
                noreply: bool,
                data_block: impl AsRef<[u8]>
            ) -> Result<StorageResult>;
            replace(
                key: impl AsRef<[u8]>,
                flags: u32,
                exptime: i64,
                noreply: bool,
                data_block: impl AsRef<[u8]>
            ) -> Result<StorageResult>;
            append(
                key: impl AsRef<[u8]>,
                flags: u32,
                exptime: i64,
                noreply: bool,
                data_block: impl AsRef<[u8]>
            ) -> Result<StorageResult>;
            prepend(
                key: impl AsRef<[u8]>,
                flags: u32,
                exptime: i64,
                noreply: bool,
                data_block: impl AsRef<[u8]>
            ) -> Result<StorageResult>;
            cas(
                key: impl AsRef<[u8]>,
                flags: u32,
                exptime: i64,
                cas_unique: u64,
                noreply: bool,
                data_block: impl AsRef<[u8]>
            ) -> Result<StorageResult>;
            auth(
                username: impl AsRef<[u8]>,
                password: impl AsRef<[u8]>
            ) -> Result<()>;
            delete(key: impl AsRef<[u8]>, noreply: bool) -> Result<DeleteResult>;
            incr(key: impl AsRef<[u8]>, value: u64, noreply: bool) -> Result<IncrDecrResult>;
            decr(key: impl AsRef<[u8]>, value: u64, noreply: bool) -> Result<IncrDecrResult>;
            touch(key: impl AsRef<[u8]>, exptime: i64, noreply: bool) -> Result<TouchResult>;
            get(key: impl AsRef<[u8]>) -> Result<Option<Item>>;
            gets(key: impl AsRef<[u8]>) -> Result<Option<Item>>;
            gat(exptime: i64, key: impl AsRef<[u8]>) -> Result<Option<Item>>;
            gats(exptime: i64, key: impl AsRef<[u8]>) -> Result<Option<Item>>;
            get_multi(keys: &[impl AsRef<[u8]>]) -> Result<Vec<Item>>;
            gets_multi(keys: &[impl AsRef<[u8]>]) -> Result<Vec<Item>>;
            gat_multi(exptime: i64, keys: &[impl AsRef<[u8]>]) -> Result<Vec<Item>>;
            gats_multi(exptime: i64, keys: &[impl AsRef<[u8]>]) -> Result<Vec<Item>>;
            stats(arg: Option<StatsArg>) -> Result<HashMap<String, String>>;
            slabs_automove(arg: SlabsAutomoveArg) -> Result<()>;
            lru_crawler(arg: LruCrawlerArg) -> Result<()>;
            lru_crawler_sleep(microseconds: usize) -> Result<()>;
            lru_crawler_tocrawl(arg: u32) -> Result<()>;
            lru_crawler_crawl(arg: LruCrawlerCrawlArg<'_>) -> Result<LruCrawlerResult>;
            slabs_reassign(source_class: isize, dest_class: isize) -> Result<SlabsReassignResult>;
            lru_crawler_metadump(arg: LruCrawlerMetadumpArg<'_>) -> Result<LruCrawlerDumpResult>;
            lru_crawler_mgdump(arg: LruCrawlerMgdumpArg<'_>) -> Result<LruCrawlerDumpResult>;
            mn() -> Result<()>;
            me(key: impl AsRef<[u8]>) -> Result<Option<String>>;
            mg(key: impl AsRef<[u8]>, flags: &[MgFlag]) -> Result<MgItem>;
            ms(
                key: impl AsRef<[u8]>,
                flags: &[MsFlag],
                data_block: impl AsRef<[u8]>
            ) -> Result<MsItem>;
            md(key: impl AsRef<[u8]>, flags: &[MdFlag]) -> Result<MdItem>;
            ma(key: impl AsRef<[u8]>, flags: &[MaFlag]) -> Result<MaItem>;
            lru(arg: LruArg) -> Result<()>;
            verbosity(arg: VerbosityArg, noreply: bool) -> Result<()>;
            refresh_certs() -> Result<()>;
        }
    };
}

pub(crate) use for_each_connection_command;

macro_rules! impl_managed_forwarders {
    (
        $(
            $name:ident($($arg:ident: $arg_ty:ty),* $(,)?) -> $ret:ty;
        )*
    ) => {
        $(
            #[doc = concat!("Forwards [`Connection::", stringify!($name), "`] through the managed connection.")]
            pub async fn $name(&self, $($arg: $arg_ty),*) -> $ret {
                let (connection, generation) = self.resolve().await?;
                let result = connection.$name($($arg),*).await;
                self.finish(generation, result)
            }
        )*
    };
}

/// A future returned by [`ConnectionFactory::connect`].
pub type ConnectFuture = Pin<Box<dyn Future<Output = Result<Connection>> + Send + 'static>>;

/// Creates fresh underlying connections for [`ManagedConnection`].
///
/// The factory is called on every reconnect, so it must capture everything
/// needed to establish a connection (address, TLS configuration, timeouts).
pub trait ConnectionFactory: Send + Sync {
    /// Establishes one new connection.
    fn connect(&self) -> ConnectFuture;
}

impl<F, Fut> ConnectionFactory for F
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Connection>> + Send + 'static,
{
    fn connect(&self) -> ConnectFuture {
        Box::pin(self())
    }
}

/// Factory for TCP Memcached connections.
#[derive(Clone, Debug)]
pub struct TcpConnectionFactory {
    addr: String,
    config: ConnectionConfig,
}

impl TcpConnectionFactory {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            config: ConnectionConfig::default(),
        }
    }

    pub fn with_config(addr: impl Into<String>, config: ConnectionConfig) -> Self {
        Self {
            addr: addr.into(),
            config,
        }
    }
}

impl ConnectionFactory for TcpConnectionFactory {
    fn connect(&self) -> ConnectFuture {
        let addr = self.addr.clone();
        let config = self.config.clone();
        Box::pin(async move { Connection::tcp_connect_with(&addr, &config).await })
    }
}

/// Factory for UDP Memcached connections.
#[derive(Clone, Debug)]
pub struct UdpConnectionFactory {
    bind_addr: String,
    connect_addr: String,
    config: ConnectionConfig,
}

impl UdpConnectionFactory {
    pub fn new(bind_addr: impl Into<String>, connect_addr: impl Into<String>) -> Self {
        Self {
            bind_addr: bind_addr.into(),
            connect_addr: connect_addr.into(),
            config: ConnectionConfig::default(),
        }
    }

    pub fn with_config(
        bind_addr: impl Into<String>,
        connect_addr: impl Into<String>,
        config: ConnectionConfig,
    ) -> Self {
        Self {
            bind_addr: bind_addr.into(),
            connect_addr: connect_addr.into(),
            config,
        }
    }
}

impl ConnectionFactory for UdpConnectionFactory {
    fn connect(&self) -> ConnectFuture {
        let bind_addr = self.bind_addr.clone();
        let connect_addr = self.connect_addr.clone();
        let config = self.config.clone();
        Box::pin(
            async move { Connection::udp_connect_with(&bind_addr, &connect_addr, &config).await },
        )
    }
}

/// Factory for Unix domain socket Memcached connections.
#[cfg(unix)]
#[derive(Clone, Debug)]
pub struct UnixConnectionFactory {
    path: String,
    config: ConnectionConfig,
}

#[cfg(unix)]
impl UnixConnectionFactory {
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            config: ConnectionConfig::default(),
        }
    }

    pub fn with_config(path: impl Into<String>, config: ConnectionConfig) -> Self {
        Self {
            path: path.into(),
            config,
        }
    }
}

#[cfg(unix)]
impl ConnectionFactory for UnixConnectionFactory {
    fn connect(&self) -> ConnectFuture {
        let path = self.path.clone();
        let config = self.config.clone();
        Box::pin(async move { Connection::unix_connect_with(&path, &config).await })
    }
}

#[cfg(any(
    feature = "smol-rustls-tls",
    feature = "tokio-rustls-tls",
    feature = "smol-native-tls-tls",
    feature = "tokio-native-tls-tls"
))]
#[derive(Clone, Debug)]
struct OwnedTlsConfig {
    verification: OwnedVerification,
    identity: Option<(String, String)>,
}

#[cfg(any(
    feature = "smol-rustls-tls",
    feature = "tokio-rustls-tls",
    feature = "smol-native-tls-tls",
    feature = "tokio-native-tls-tls"
))]
#[derive(Clone, Debug)]
enum OwnedVerification {
    SystemOnly,
    CustomOnly(String),
    SystemAndCustom(String),
    #[cfg(feature = "insecure-tls")]
    DangerAcceptAll,
}

#[cfg(any(
    feature = "smol-rustls-tls",
    feature = "tokio-rustls-tls",
    feature = "smol-native-tls-tls",
    feature = "tokio-native-tls-tls"
))]
impl OwnedTlsConfig {
    fn from_config(config: TlsConfig<'_>) -> Self {
        let verification = match config.verification {
            ServerVerification::Verify(TrustStore::SystemOnly) => OwnedVerification::SystemOnly,
            ServerVerification::Verify(TrustStore::CustomOnly(path)) => {
                OwnedVerification::CustomOnly(path.to_owned())
            }
            ServerVerification::Verify(TrustStore::SystemAndCustom(path)) => {
                OwnedVerification::SystemAndCustom(path.to_owned())
            }
            #[cfg(feature = "insecure-tls")]
            ServerVerification::DangerAcceptAll => OwnedVerification::DangerAcceptAll,
        };
        let identity = config.identity.map(|id| {
            (
                id.cert_chain_path.to_owned(),
                id.private_key_path.to_owned(),
            )
        });
        Self {
            verification,
            identity,
        }
    }

    fn as_config(&self) -> TlsConfig<'_> {
        let verification = match &self.verification {
            OwnedVerification::SystemOnly => ServerVerification::Verify(TrustStore::SystemOnly),
            OwnedVerification::CustomOnly(path) => {
                ServerVerification::Verify(TrustStore::CustomOnly(path.as_str()))
            }
            OwnedVerification::SystemAndCustom(path) => {
                ServerVerification::Verify(TrustStore::SystemAndCustom(path.as_str()))
            }
            #[cfg(feature = "insecure-tls")]
            OwnedVerification::DangerAcceptAll => ServerVerification::DangerAcceptAll,
        };
        let identity = self.identity.as_ref().map(|(cert, key)| ClientIdentity {
            cert_chain_path: cert.as_str(),
            private_key_path: key.as_str(),
        });
        TlsConfig {
            verification,
            identity,
        }
    }
}

/// Factory for TLS Memcached connections.
#[cfg(any(
    feature = "smol-rustls-tls",
    feature = "tokio-rustls-tls",
    feature = "smol-native-tls-tls",
    feature = "tokio-native-tls-tls"
))]
#[derive(Clone, Debug)]
pub struct TlsConnectionFactory {
    hostname: String,
    port: u16,
    tls: OwnedTlsConfig,
    config: ConnectionConfig,
}

#[cfg(any(
    feature = "smol-rustls-tls",
    feature = "tokio-rustls-tls",
    feature = "smol-native-tls-tls",
    feature = "tokio-native-tls-tls"
))]
impl TlsConnectionFactory {
    pub fn new(hostname: impl Into<String>, port: u16, tls_config: TlsConfig<'_>) -> Self {
        Self {
            hostname: hostname.into(),
            port,
            tls: OwnedTlsConfig::from_config(tls_config),
            config: ConnectionConfig::default(),
        }
    }

    pub fn with_config(
        hostname: impl Into<String>,
        port: u16,
        tls_config: TlsConfig<'_>,
        config: ConnectionConfig,
    ) -> Self {
        Self {
            hostname: hostname.into(),
            port,
            tls: OwnedTlsConfig::from_config(tls_config),
            config,
        }
    }
}

#[cfg(any(
    feature = "smol-rustls-tls",
    feature = "tokio-rustls-tls",
    feature = "smol-native-tls-tls",
    feature = "tokio-native-tls-tls"
))]
impl ConnectionFactory for TlsConnectionFactory {
    fn connect(&self) -> ConnectFuture {
        let hostname = self.hostname.clone();
        let port = self.port;
        let owned_tls = self.tls.clone();
        let config = self.config.clone();
        Box::pin(async move {
            let tls_config = owned_tls.as_config();
            Connection::tls_connect_with(&hostname, port, tls_config, &config).await
        })
    }
}

/// Randomization applied to reconnect delays.
///
/// Jitter spreads reconnect attempts from many pools or processes over time
/// instead of letting them retry in a synchronized wave.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BackoffJitter {
    /// Uses the exponential delay unchanged.
    None,
    /// Chooses a duration uniformly from `[0, delay]`.
    #[default]
    Full,
    /// Chooses a duration uniformly from `[delay / 2, delay]`.
    Equal,
}

impl BackoffJitter {
    fn apply(self, delay: Duration) -> Duration {
        if delay.is_zero() {
            return Duration::ZERO;
        }
        match self {
            Self::None => delay,
            Self::Full => Duration::from_nanos(fastrand::u64(..=duration_nanos(delay))),
            Self::Equal => {
                let half = delay / 2;
                let span = delay - half;
                half + Duration::from_nanos(fastrand::u64(..=duration_nanos(span)))
            }
        }
    }
}

fn duration_nanos(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

/// Tunables for automatic reconnection in [`ManagedConnection`].
#[derive(Clone, Debug)]
pub struct ManagedConnectionConfig {
    initial_backoff: Duration,
    max_backoff: Duration,
    reconnect_attempts: usize,
    jitter: BackoffJitter,
}

impl Default for ManagedConnectionConfig {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(10),
            reconnect_attempts: 1,
            jitter: BackoffJitter::Full,
        }
    }
}

impl ManagedConnectionConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the base delays used between failed reconnect attempts.
    ///
    /// The base delay starts at `initial` and doubles after every failed
    /// attempt up to `max`. Jitter is applied to the result of this
    /// calculation. A zero duration disables the delay.
    pub fn with_backoff(mut self, initial: Duration, max: Duration) -> Self {
        self.initial_backoff = initial;
        self.max_backoff = max.max(initial);
        self
    }

    pub fn with_initial_backoff(mut self, initial: Duration) -> Self {
        self.initial_backoff = initial;
        self.max_backoff = self.max_backoff.max(initial);
        self
    }

    pub fn with_max_backoff(mut self, max: Duration) -> Self {
        self.max_backoff = max.max(self.initial_backoff);
        self
    }

    /// Sets how many connect attempts one caller may make before returning an
    /// error. Zero is clamped to one.
    pub fn with_reconnect_attempts(mut self, attempts: usize) -> Self {
        self.reconnect_attempts = attempts.max(1);
        self
    }

    /// Sets how the base exponential delay is randomized.
    ///
    /// Full jitter is used by default. Use [`BackoffJitter::None`] for
    /// deterministic delays.
    pub fn with_jitter(mut self, jitter: BackoffJitter) -> Self {
        self.jitter = jitter;
        self
    }

    fn backoff(&self, failures: u32) -> Duration {
        let exponent = failures.saturating_sub(1).min(31);
        let factor = 1u32.checked_shl(exponent).unwrap_or(u32::MAX);
        let delay = self
            .initial_backoff
            .saturating_mul(factor)
            .min(self.max_backoff);
        self.jitter.apply(delay)
    }
}

fn is_connection_error(error: &MemcachedError) -> bool {
    match error {
        MemcachedError::Io(_) | MemcachedError::Unexpected(_) => true,
        MemcachedError::Protocol(_)
        | MemcachedError::ClientConfig(_)
        | MemcachedError::InvalidInput(_) => false,
        #[cfg(any(feature = "smol-native-tls-tls", feature = "tokio-native-tls-tls"))]
        MemcachedError::NativeTlsError(_) => true,
        #[cfg(any(feature = "smol-rustls-tls", feature = "tokio-rustls-tls"))]
        MemcachedError::RustlsTls(_) => true,
    }
}

#[derive(Clone, Debug)]
enum SharedError {
    Io(std::io::ErrorKind, String),
    Unexpected(String),
    ClientConfig(String),
}

impl SharedError {
    fn from_error(error: &MemcachedError) -> Self {
        match error {
            MemcachedError::Io(io) => Self::Io(io.kind(), io.to_string()),
            MemcachedError::ClientConfig(message) => Self::ClientConfig(message.clone()),
            other => Self::Unexpected(other.to_string()),
        }
    }

    fn into_error(self) -> MemcachedError {
        match self {
            Self::Io(kind, message) => MemcachedError::Io(std::io::Error::new(kind, message)),
            Self::Unexpected(message) => MemcachedError::Unexpected(message),
            Self::ClientConfig(message) => MemcachedError::ClientConfig(message),
        }
    }
}

struct ManagedState {
    current: Option<Connection>,
    generation: u64,
    reconnecting: bool,
    waiters: Vec<oneshot::Sender<std::result::Result<(), SharedError>>>,
    failure_streak: u32,
    next_retry_at: Option<Instant>,
    connections_opened: u64,
    reconnect_count: u64,
}

struct ManagedInner {
    factory: Arc<dyn ConnectionFactory>,
    config: ManagedConnectionConfig,
    state: Mutex<ManagedState>,
}

struct ReconnectGuard<'a> {
    inner: &'a ManagedInner,
    armed: bool,
}

impl Drop for ReconnectGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !state.reconnecting {
            return;
        }
        state.reconnecting = false;
        let waiters = std::mem::take(&mut state.waiters);
        drop(state);
        // Wake current waiters so one of them retries instead of hanging.
        for waiter in waiters {
            let _ = waiter.send(Ok(()));
        }
    }
}

/// A cloneable connection handle that transparently reconnects its transport.
///
/// `ManagedConnection` wraps one multiplexed [`Connection`]. When a command
/// fails because the socket or actor is gone, the current connection is marked
/// dead and the next call establishes a fresh one. Concurrent callers share a
/// single reconnect attempt and wait for its result instead of opening a storm
/// of sockets.
///
/// Commands that were already sent are not replayed automatically: a timeout
/// or reset cannot tell whether the server applied the command. The failed
/// call returns its original error; the following call uses the new socket.
/// Methods taking `&self` can be called directly on the managed handle.
///
/// # Example
///
/// ```
/// # use mcmc_rs::{Connection, ManagedConnection, StorageResult};
/// # use smol::block_on;
/// #
/// # block_on(async {
/// let managed = ManagedConnection::new(|| async {
///     Connection::tcp_connect("127.0.0.1:11211").await
/// })
/// .await?;
/// assert_eq!(
///     managed
///         .set(b"doc_managed_connection", 0, 0, false, b"value")
///         .await?,
///     StorageResult::Stored
/// );
/// assert_eq!(
///     managed
///         .get(b"doc_managed_connection")
///         .await?
///         .unwrap()
///         .data_block,
///     b"value"
/// );
/// #     Ok::<(), mcmc_rs::MemcachedError>(())
/// # }).unwrap()
/// ```
pub struct ManagedConnection {
    inner: Arc<ManagedInner>,
}

impl Clone for ManagedConnection {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl ManagedConnection {
    /// Creates a managed connection using the default reconnection settings
    /// and performs the initial connect.
    pub async fn new<F>(factory: F) -> Result<Self>
    where
        F: ConnectionFactory + 'static,
    {
        Self::with_config(factory, ManagedConnectionConfig::default()).await
    }

    /// Creates a managed connection with custom reconnection settings and
    /// performs the initial connect.
    pub async fn with_config<F>(factory: F, config: ManagedConnectionConfig) -> Result<Self>
    where
        F: ConnectionFactory + 'static,
    {
        let factory: Arc<dyn ConnectionFactory> = Arc::new(factory);
        Self::from_shared_factory_with_config(factory, config).await
    }

    pub async fn from_shared_factory(factory: Arc<dyn ConnectionFactory>) -> Result<Self> {
        Self::from_shared_factory_with_config(factory, ManagedConnectionConfig::default()).await
    }

    pub async fn from_shared_factory_with_config(
        factory: Arc<dyn ConnectionFactory>,
        config: ManagedConnectionConfig,
    ) -> Result<Self> {
        let connection = factory.connect().await?;
        Ok(Self {
            inner: Arc::new(ManagedInner {
                factory,
                config,
                state: Mutex::new(ManagedState {
                    current: Some(connection),
                    generation: 1,
                    reconnecting: false,
                    waiters: Vec::new(),
                    failure_streak: 0,
                    next_retry_at: None,
                    connections_opened: 1,
                    reconnect_count: 0,
                }),
            }),
        })
    }

    pub async fn tcp_connect(addr: &str) -> Result<Self> {
        Self::new(TcpConnectionFactory::new(addr)).await
    }

    pub async fn tcp_connect_with(addr: &str, config: &ConnectionConfig) -> Result<Self> {
        Self::new(TcpConnectionFactory::with_config(addr, config.clone())).await
    }

    pub async fn tcp_connect_with_config(
        addr: &str,
        config: &ConnectionConfig,
        managed_config: ManagedConnectionConfig,
    ) -> Result<Self> {
        Self::with_config(
            TcpConnectionFactory::with_config(addr, config.clone()),
            managed_config,
        )
        .await
    }

    #[cfg(unix)]
    pub async fn unix_connect(path: &str) -> Result<Self> {
        Self::new(UnixConnectionFactory::new(path)).await
    }

    #[cfg(unix)]
    pub async fn unix_connect_with(path: &str, config: &ConnectionConfig) -> Result<Self> {
        Self::new(UnixConnectionFactory::with_config(path, config.clone())).await
    }

    #[cfg(unix)]
    pub async fn unix_connect_with_config(
        path: &str,
        config: &ConnectionConfig,
        managed_config: ManagedConnectionConfig,
    ) -> Result<Self> {
        Self::with_config(
            UnixConnectionFactory::with_config(path, config.clone()),
            managed_config,
        )
        .await
    }

    pub async fn udp_connect(bind_addr: &str, connect_addr: &str) -> Result<Self> {
        Self::new(UdpConnectionFactory::new(bind_addr, connect_addr)).await
    }

    pub async fn udp_connect_with(
        bind_addr: &str,
        connect_addr: &str,
        config: &ConnectionConfig,
    ) -> Result<Self> {
        Self::new(UdpConnectionFactory::with_config(
            bind_addr,
            connect_addr,
            config.clone(),
        ))
        .await
    }

    pub async fn udp_connect_with_config(
        bind_addr: &str,
        connect_addr: &str,
        config: &ConnectionConfig,
        managed_config: ManagedConnectionConfig,
    ) -> Result<Self> {
        Self::with_config(
            UdpConnectionFactory::with_config(bind_addr, connect_addr, config.clone()),
            managed_config,
        )
        .await
    }

    #[cfg(any(
        feature = "smol-rustls-tls",
        feature = "tokio-rustls-tls",
        feature = "smol-native-tls-tls",
        feature = "tokio-native-tls-tls"
    ))]
    pub async fn tls_connect(hostname: &str, port: u16, tls_config: TlsConfig<'_>) -> Result<Self> {
        Self::new(TlsConnectionFactory::new(hostname, port, tls_config)).await
    }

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
        Self::new(TlsConnectionFactory::with_config(
            hostname,
            port,
            tls_config,
            config.clone(),
        ))
        .await
    }

    #[cfg(any(
        feature = "smol-rustls-tls",
        feature = "tokio-rustls-tls",
        feature = "smol-native-tls-tls",
        feature = "tokio-native-tls-tls"
    ))]
    pub async fn tls_connect_with_config(
        hostname: &str,
        port: u16,
        tls_config: TlsConfig<'_>,
        config: &ConnectionConfig,
        managed_config: ManagedConnectionConfig,
    ) -> Result<Self> {
        Self::with_config(
            TlsConnectionFactory::with_config(hostname, port, tls_config, config.clone()),
            managed_config,
        )
        .await
    }

    fn lock(&self) -> MutexGuard<'_, ManagedState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Returns `true` if the current connection exists and its actor is alive.
    pub fn is_connected(&self) -> bool {
        let state = self.lock();
        state
            .current
            .as_ref()
            .is_some_and(|connection| !connection.is_closed())
    }

    /// Returns the generation of the most recently established connection.
    pub fn generation(&self) -> u64 {
        self.lock().generation
    }

    /// Number of successful connections opened, including the initial one.
    pub fn connections_opened(&self) -> u64 {
        self.lock().connections_opened
    }

    /// Number of successful reconnects after the initial connection.
    pub fn reconnect_count(&self) -> u64 {
        self.lock().reconnect_count
    }

    /// Drops the current connection and establishes a fresh one immediately.
    pub async fn reconnect(&self) -> Result<()> {
        {
            let mut state = self.lock();
            state.current = None;
            state.failure_streak = 0;
            state.next_retry_at = None;
        }
        self.resolve().await.map(|_| ())
    }

    fn mark_failed(&self, generation: u64) {
        let mut state = self.lock();
        if state.generation == generation && state.current.is_some() {
            state.current = None;
            state.failure_streak = 0;
            state.next_retry_at = None;
        }
    }

    fn finish<T>(&self, generation: u64, result: Result<T>) -> Result<T> {
        if let Err(error) = &result
            && is_connection_error(error)
        {
            self.mark_failed(generation);
        }
        result
    }

    async fn sleep(duration: Duration) {
        if duration.is_zero() {
            return;
        }
        let _ = rt::timeout(duration, std::future::pending::<()>()).await;
    }

    async fn resolve(&self) -> Result<(Connection, u64)> {
        loop {
            let wait_rx = {
                let mut state = self.lock();
                if let Some(connection) = state.current.clone() {
                    if !connection.is_closed() {
                        return Ok((connection, state.generation));
                    }
                    state.current = None;
                    state.failure_streak = 0;
                    state.next_retry_at = None;
                }
                if state.reconnecting {
                    let (tx, rx) = oneshot::channel();
                    state.waiters.push(tx);
                    Some(rx)
                } else {
                    state.reconnecting = true;
                    None
                }
            };

            if let Some(rx) = wait_rx {
                match rx.await {
                    Ok(Ok(())) => continue,
                    Ok(Err(error)) => return Err(error.into_error()),
                    Err(_) => continue,
                }
            }
            return self.leader_connect().await;
        }
    }

    async fn leader_connect(&self) -> Result<(Connection, u64)> {
        // If this future is cancelled (for example by an outer timeout), the
        // shared state must not stay marked as reconnecting forever.
        let mut guard = ReconnectGuard {
            inner: &self.inner,
            armed: true,
        };
        let attempts = self.inner.config.reconnect_attempts.max(1);
        for attempt in 0..attempts {
            loop {
                let delay = {
                    let state = self.lock();
                    state
                        .next_retry_at
                        .map(|at| at.saturating_duration_since(Instant::now()))
                };
                match delay {
                    Some(delay) if !delay.is_zero() => Self::sleep(delay).await,
                    _ => break,
                }
            }

            match self.inner.factory.connect().await {
                Ok(connection) => {
                    let mut state = self.lock();
                    state.generation = state.generation.wrapping_add(1);
                    let generation = state.generation;
                    state.current = Some(connection.clone());
                    state.reconnecting = false;
                    state.failure_streak = 0;
                    state.next_retry_at = None;
                    state.connections_opened = state.connections_opened.saturating_add(1);
                    state.reconnect_count = state.reconnect_count.saturating_add(1);
                    let waiters = std::mem::take(&mut state.waiters);
                    drop(state);
                    guard.armed = false;
                    for waiter in waiters {
                        let _ = waiter.send(Ok(()));
                    }
                    return Ok((connection, generation));
                }
                Err(error) => {
                    let shared = SharedError::from_error(&error);
                    let last_attempt = attempt + 1 >= attempts;
                    let mut state = self.lock();
                    state.failure_streak = state.failure_streak.saturating_add(1);
                    let delay = self.inner.config.backoff(state.failure_streak);
                    state.next_retry_at = Some(Instant::now() + delay);
                    if last_attempt {
                        state.reconnecting = false;
                        let waiters = std::mem::take(&mut state.waiters);
                        drop(state);
                        guard.armed = false;
                        for waiter in waiters {
                            let _ = waiter.send(Err(shared.clone()));
                        }
                        return Err(error);
                    }
                }
            }
        }
        unreachable!("reconnect_attempts is clamped to at least one")
    }

    pub(crate) async fn execute_pipeline_batch(
        &self,
        bytes: Vec<u8>,
        expects: Vec<PipelineExpect>,
    ) -> Result<Vec<Result<PipelineResponse>>> {
        let (connection, generation) = self.resolve().await?;
        let result = connection.execute_pipeline_batch(bytes, expects).await;
        self.finish(generation, result)
    }

    pub async fn watch(self, arg: &[WatchArg]) -> Result<WatchStream> {
        let (connection, generation) = self.resolve().await?;
        let result = connection.watch(arg).await;
        if result.is_ok() || result.as_ref().err().is_some_and(is_connection_error) {
            self.mark_failed(generation);
        }
        result
    }

    pub async fn quit(self) -> Result<()> {
        let (connection, generation) = self.resolve().await?;
        let result = connection.quit().await;
        self.mark_failed(generation);
        result
    }

    pub async fn shutdown(self, graceful: bool) -> Result<()> {
        let (connection, generation) = self.resolve().await?;
        let result = connection.shutdown(graceful).await;
        self.mark_failed(generation);
        result
    }

    pub fn pipeline(&self) -> Pipeline<'_> {
        Pipeline::new(PipelineTarget::Managed(self))
    }

    for_each_connection_command!(impl_managed_forwarders);
}

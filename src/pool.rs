use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::managed::for_each_connection_command;

macro_rules! impl_pool_forwarders {
    (
        $(
            $name:ident($($arg:ident: $arg_ty:ty),* $(,)?) -> $ret:ty;
        )*
    ) => {
        $(
            #[doc = concat!("Forwards [`Connection::", stringify!($name), "`] through one pool slot selected round-robin.")]
            pub async fn $name(&self, $($arg: $arg_ty),*) -> $ret {
                let connection = self.get_connection();
                connection.$name($($arg),*).await
            }
        )*
    };
}

struct PoolInner {
    connections: Vec<ManagedConnection>,
    next: AtomicUsize,
}

/// A round-robin pool of [`ManagedConnection`] handles.
///
/// Because each [`Connection`] already multiplexes concurrent commands, a pool
/// is useful for spreading request queues over several sockets and isolating
/// connection failures. [`get_connection`](Self::get_connection) returns a
/// cheap clone of the next managed handle; no checkout or return is needed.
/// Every slot reconnects independently.
///
/// # Example
///
/// ```
/// # use mcmc_rs::{PoolManagedConnection, StorageResult};
/// # use smol::block_on;
/// #
/// # block_on(async {
/// let pool = PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?;
/// assert_eq!(pool.len(), 2);
/// assert_eq!(
///     pool.set(b"doc_pool_managed_connection", 0, 0, false, b"value")
///         .await?,
///     StorageResult::Stored
/// );
/// assert_eq!(
///     pool.get(b"doc_pool_managed_connection")
///         .await?
///         .unwrap()
///         .data_block,
///     b"value"
/// );
/// let next = pool.get_connection();
/// assert_eq!(
///     next.get(b"doc_pool_managed_connection")
///         .await?
///         .unwrap()
///         .data_block,
///     b"value"
/// );
/// #     Ok::<(), mcmc_rs::MemcachedError>(())
/// # }).unwrap()
/// ```
pub struct PoolManagedConnection {
    inner: Arc<PoolInner>,
}

impl Clone for PoolManagedConnection {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl PoolManagedConnection {
    /// Builds a pool from existing managed connections.
    ///
    /// An empty list is rejected with [`MemcachedError::ClientConfig`].
    pub fn new(connections: Vec<ManagedConnection>) -> Result<Self> {
        if connections.is_empty() {
            return Err(no_servers_err());
        }
        Ok(Self {
            inner: Arc::new(PoolInner {
                connections,
                next: AtomicUsize::new(0),
            }),
        })
    }

    /// Connects `size` managed connections sharing `factory` and a common
    /// reconnection configuration.
    pub async fn from_factory<F>(factory: F, size: usize) -> Result<Self>
    where
        F: ConnectionFactory + 'static,
    {
        Self::from_factory_with_config(factory, size, ManagedConnectionConfig::default()).await
    }

    pub async fn from_factory_with_config<F>(
        factory: F,
        size: usize,
        managed_config: ManagedConnectionConfig,
    ) -> Result<Self>
    where
        F: ConnectionFactory + 'static,
    {
        if size == 0 {
            return Err(no_servers_err());
        }
        let factory: Arc<dyn ConnectionFactory> = Arc::new(factory);
        let futures: Vec<_> = (0..size)
            .map(|_| {
                ManagedConnection::from_shared_factory_with_config(
                    Arc::clone(&factory),
                    managed_config.clone(),
                )
            })
            .collect();
        let connections = futures.try_join().await?;
        Self::new(connections)
    }

    pub async fn tcp_connect(addr: &str, size: usize) -> Result<Self> {
        Self::from_factory(TcpConnectionFactory::new(addr), size).await
    }

    pub async fn tcp_connect_with(
        addr: &str,
        size: usize,
        config: &ConnectionConfig,
    ) -> Result<Self> {
        Self::from_factory(
            TcpConnectionFactory::with_config(addr, config.clone()),
            size,
        )
        .await
    }

    pub async fn tcp_connect_with_config(
        addr: &str,
        size: usize,
        config: &ConnectionConfig,
        managed_config: ManagedConnectionConfig,
    ) -> Result<Self> {
        Self::from_factory_with_config(
            TcpConnectionFactory::with_config(addr, config.clone()),
            size,
            managed_config,
        )
        .await
    }

    #[cfg(unix)]
    pub async fn unix_connect(path: &str, size: usize) -> Result<Self> {
        Self::from_factory(UnixConnectionFactory::new(path), size).await
    }

    #[cfg(unix)]
    pub async fn unix_connect_with(
        path: &str,
        size: usize,
        config: &ConnectionConfig,
    ) -> Result<Self> {
        Self::from_factory(
            UnixConnectionFactory::with_config(path, config.clone()),
            size,
        )
        .await
    }

    pub async fn udp_connect(bind_addr: &str, connect_addr: &str, size: usize) -> Result<Self> {
        Self::from_factory(UdpConnectionFactory::new(bind_addr, connect_addr), size).await
    }

    pub async fn udp_connect_with(
        bind_addr: &str,
        connect_addr: &str,
        size: usize,
        config: &ConnectionConfig,
    ) -> Result<Self> {
        Self::from_factory(
            UdpConnectionFactory::with_config(bind_addr, connect_addr, config.clone()),
            size,
        )
        .await
    }

    #[cfg(any(
        feature = "smol-rustls-tls",
        feature = "tokio-rustls-tls",
        feature = "smol-native-tls-tls",
        feature = "tokio-native-tls-tls"
    ))]
    pub async fn tls_connect(
        hostname: &str,
        port: u16,
        tls_config: TlsConfig<'_>,
        size: usize,
    ) -> Result<Self> {
        Self::from_factory(TlsConnectionFactory::new(hostname, port, tls_config), size).await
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
        size: usize,
        config: &ConnectionConfig,
    ) -> Result<Self> {
        Self::from_factory(
            TlsConnectionFactory::with_config(hostname, port, tls_config, config.clone()),
            size,
        )
        .await
    }

    /// Number of managed slots in the pool.
    pub fn len(&self) -> usize {
        self.inner.connections.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.connections.is_empty()
    }

    /// Returns the next managed connection in round-robin order.
    pub fn get_connection(&self) -> ManagedConnection {
        let index = self.inner.next.fetch_add(1, Ordering::Relaxed);
        self.inner.connections[index % self.inner.connections.len()].clone()
    }

    pub(crate) async fn execute_pipeline_batch(
        &self,
        bytes: Vec<u8>,
        expects: Vec<PipelineExpect>,
    ) -> Result<Vec<Result<PipelineResponse>>> {
        self.get_connection()
            .execute_pipeline_batch(bytes, expects)
            .await
    }

    pub fn pipeline(&self) -> Pipeline<'_> {
        Pipeline::new(PipelineTarget::Pool(self))
    }

    pub async fn watch(self, arg: &[WatchArg]) -> Result<WatchStream> {
        self.get_connection().watch(arg).await
    }

    pub async fn quit(self) -> Result<()> {
        let mut first_error = None;
        for connection in &self.inner.connections {
            if let Err(error) = connection.clone().quit().await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub async fn shutdown(self, graceful: bool) -> Result<()> {
        let mut first_error = None;
        for connection in &self.inner.connections {
            if let Err(error) = connection.clone().shutdown(graceful).await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    for_each_connection_command!(impl_pool_forwarders);
}

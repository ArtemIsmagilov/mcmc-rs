use std::collections::HashMap;

use hashring::HashRing;
use rapidhash::quality::SeedableState;

use super::*;

macro_rules! forward_cluster_methods {
    (
        $(
            $name:ident(
                $key:ident: $key_ty:ty
                $(, $arg:ident: $arg_ty:ty)* $(,)?
            ) -> $ret:ty;
        )*
    ) => {
        $(
            #[doc = concat!("Routes the command to the pool owning the key and forwards [`Connection::", stringify!($name), "`].")]
            pub async fn $name(
                &self,
                $key: $key_ty
                $(, $arg: $arg_ty)*
            ) -> $ret {
                let pool = self.select_pool($key.as_ref())?;
                pool.$name($key $(, $arg)*).await
            }
        )*
    };
}

macro_rules! broadcast_cluster_methods {
    (
        $(
            $name:ident($($arg:ident: $arg_ty:ty),* $(,)?) -> $ret:ty;
        )*
    ) => {
        $(
            #[doc = concat!(
                "Broadcasts [`Connection::",
                stringify!($name),
                "`] to one round-robin connection of every node and returns one result per node."
            )]
            pub async fn $name(
                &self,
                $($arg: $arg_ty),*
            ) -> Result<HashMap<String, Result<$ret>>> {
                if self.pools.is_empty() {
                    return Err(no_servers_err());
                }
                let futs: Vec<_> = self
                    .pools
                    .iter()
                    .map(|(node, pool)| {
                        let node = node.clone();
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
        )*
    };
}

#[derive(Clone, Copy)]
enum MultiRetrieve {
    Get,
    Gets,
    Gat(i64),
    Gats(i64),
}

/// A cluster client whose nodes are [`PoolManagedConnection`] handles.
///
/// Keys are routed with a consistent hash ring (160 virtual nodes per server
/// by default). Every node owns its own connection pool, and each pool slot
/// reconnects independently through [`ManagedConnection`]. Single-key commands
/// take `&self`, so a cluster can be shared between tasks without a mutable
/// borrow; topology changes and the cluster pipeline take `&mut self`.
///
/// Keyed commands are routed to the node that owns the key. Multi-key
/// retrieval is split by node and executed concurrently. Commands that do not
/// take a key are broadcast to one round-robin connection of every node and
/// return a per-node result map.
///
/// # Example
///
/// ```
/// # use mcmc_rs::{ClusterClient, PoolManagedConnection, StorageResult};
/// # use smol::block_on;
/// #
/// # block_on(async {
/// let node1 = PoolManagedConnection::tcp_connect("127.0.0.1:11211", 2).await?;
/// let node2 = PoolManagedConnection::tcp_connect("127.0.0.1:11213", 2).await?;
/// let mut cluster = ClusterClient::new([("node1", node1), ("node2", node2)]);
/// assert_eq!(
///     cluster
///         .set(b"doc_cluster_client", 0, 0, false, b"value")
///         .await?,
///     StorageResult::Stored
/// );
/// assert_eq!(
///     cluster
///         .get(b"doc_cluster_client")
///         .await?
///         .unwrap()
///         .data_block,
///     b"value"
/// );
/// let versions = cluster.version().await?;
/// assert_eq!(versions.len(), 2);
/// assert!(versions.values().all(|version| version.is_ok()));
/// let results = cluster
///     .pipeline()
///     .set(b"doc_cluster_pipeline", 0, 0, false, b"pipe")
///     .get(b"doc_cluster_pipeline")
///     .execute()
///     .await?;
/// assert!(results.iter().all(|result| result.is_ok()));
/// #     Ok::<(), mcmc_rs::MemcachedError>(())
/// # }).unwrap()
/// ```
pub struct ClusterClient {
    pools: HashMap<String, PoolManagedConnection>,
    weights: HashMap<String, usize>,
    ring: HashRing<VNode, SeedableState<'static>>,
}

impl Default for ClusterClient {
    fn default() -> Self {
        Self::new(std::iter::empty::<(String, PoolManagedConnection)>())
    }
}

impl ClusterClient {
    /// Creates a cluster with the default weight for every node.
    pub fn new<I, K>(nodes: I) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection)>,
        K: Into<String>,
    {
        Self::with_weights_and_hasher(
            nodes
                .into_iter()
                .map(|(name, pool)| (name, pool, DEFAULT_WEIGHT)),
            SeedableState::fixed(),
        )
    }

    /// Creates a cluster with a custom hash seed.
    pub fn with_seed<I, K>(nodes: I, seed: u64) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection)>,
        K: Into<String>,
    {
        Self::with_weights_and_hasher(
            nodes
                .into_iter()
                .map(|(name, pool)| (name, pool, DEFAULT_WEIGHT)),
            SeedableState::new(seed),
        )
    }

    /// Creates a cluster with explicit per-node weights.
    pub fn with_weights<I, K>(nodes: I) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection, usize)>,
        K: Into<String>,
    {
        Self::with_weights_and_hasher(nodes, SeedableState::fixed())
    }

    pub fn with_weights_and_seed<I, K>(nodes: I, seed: u64) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection, usize)>,
        K: Into<String>,
    {
        Self::with_weights_and_hasher(nodes, SeedableState::new(seed))
    }

    fn with_weights_and_hasher<I, K>(nodes: I, hasher: SeedableState<'static>) -> Self
    where
        I: IntoIterator<Item = (K, PoolManagedConnection, usize)>,
        K: Into<String>,
    {
        let mut client = Self {
            pools: HashMap::new(),
            weights: HashMap::new(),
            ring: HashRing::with_hasher(hasher),
        };
        for (name, pool, weight) in nodes {
            client.add_server_with_weight(name, pool, weight);
        }
        client
    }

    pub fn add_server(
        &mut self,
        name: impl Into<String>,
        pool: PoolManagedConnection,
    ) -> Option<PoolManagedConnection> {
        let name = name.into();
        let weight = self.weights.get(&name).copied().unwrap_or(DEFAULT_WEIGHT);
        self.add_server_with_weight(name, pool, weight)
    }

    pub fn add_server_with_weight(
        &mut self,
        name: impl Into<String>,
        pool: PoolManagedConnection,
        weight: usize,
    ) -> Option<PoolManagedConnection> {
        assert!(weight > 0, "weight must be greater than 0");
        let name = name.into();
        let prev = self.pools.insert(name.clone(), pool);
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
        let pool = self.pools.remove(name)?;
        if let Some(weight) = self.weights.remove(name) {
            for i in 0..weight {
                self.ring.remove(&VNode(name.to_owned(), i));
            }
        }
        Some(pool)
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

    /// Returns the pool responsible for `key`.
    pub fn select_pool(&self, key: &[u8]) -> Result<&PoolManagedConnection> {
        let node = self.ring.get(&key).ok_or_else(no_servers_err)?;
        self.pools.get(&node.0).ok_or_else(no_servers_err)
    }

    pub fn pool(&self, node: &str) -> Option<&PoolManagedConnection> {
        self.pools.get(node)
    }

    async fn multi_retrieve(
        &self,
        operation: MultiRetrieve,
        keys: &[impl AsRef<[u8]> + Sync],
    ) -> Result<Vec<Item>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut grouped: HashMap<&str, Vec<&[u8]>> = HashMap::new();
        for key in keys {
            let key = key.as_ref();
            let node = self.server_for_key(key).ok_or_else(no_servers_err)?;
            grouped.entry(node).or_default().push(key);
        }
        let futs: Vec<_> = grouped
            .into_iter()
            .map(|(node, shard_keys)| async move {
                let pool = self.pools.get(node).ok_or_else(no_servers_err)?;
                match operation {
                    MultiRetrieve::Get => pool.get_multi(&shard_keys).await,
                    MultiRetrieve::Gets => pool.gets_multi(&shard_keys).await,
                    MultiRetrieve::Gat(exptime) => pool.gat_multi(exptime, &shard_keys).await,
                    MultiRetrieve::Gats(exptime) => pool.gats_multi(exptime, &shard_keys).await,
                }
            })
            .collect();
        let chunks = futs.try_join().await?;
        Ok(chunks.into_iter().flatten().collect())
    }

    pub async fn get_multi(&self, keys: &[impl AsRef<[u8]> + Sync]) -> Result<Vec<Item>> {
        self.multi_retrieve(MultiRetrieve::Get, keys).await
    }

    pub async fn gets_multi(&self, keys: &[impl AsRef<[u8]> + Sync]) -> Result<Vec<Item>> {
        self.multi_retrieve(MultiRetrieve::Gets, keys).await
    }

    pub async fn gat_multi(
        &self,
        exptime: i64,
        keys: &[impl AsRef<[u8]> + Sync],
    ) -> Result<Vec<Item>> {
        self.multi_retrieve(MultiRetrieve::Gat(exptime), keys).await
    }

    pub async fn gats_multi(
        &self,
        exptime: i64,
        keys: &[impl AsRef<[u8]> + Sync],
    ) -> Result<Vec<Item>> {
        self.multi_retrieve(MultiRetrieve::Gats(exptime), keys)
            .await
    }

    pub async fn gat(&self, exptime: i64, key: impl AsRef<[u8]> + Send) -> Result<Option<Item>> {
        let pool = self.select_pool(key.as_ref())?;
        pool.gat(exptime, key).await
    }

    pub async fn gats(&self, exptime: i64, key: impl AsRef<[u8]> + Send) -> Result<Option<Item>> {
        let pool = self.select_pool(key.as_ref())?;
        pool.gats(exptime, key).await
    }

    pub fn pipeline(&mut self) -> ClusterPipeline<'_, Self> {
        ClusterPipeline::new(self)
    }

    /// Broadcasts [`Connection::auth`] to one round-robin connection of
    /// every node.
    pub async fn auth(
        &self,
        username: impl AsRef<[u8]>,
        password: impl AsRef<[u8]>,
    ) -> Result<HashMap<String, Result<()>>> {
        if self.pools.is_empty() {
            return Err(no_servers_err());
        }
        let username = username.as_ref();
        let password = password.as_ref();
        let futs: Vec<_> = self
            .pools
            .iter()
            .map(|(node, pool)| {
                let node = node.clone();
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

    broadcast_cluster_methods! {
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

    forward_cluster_methods! {
        get(key: impl AsRef<[u8]> + Send) -> Result<Option<Item>>;
        gets(key: impl AsRef<[u8]> + Send) -> Result<Option<Item>>;
        set(
            key: impl AsRef<[u8]> + Send,
            flags: u32,
            exptime: i64,
            noreply: bool,
            data_block: impl AsRef<[u8]> + Send
        ) -> Result<StorageResult>;
        add(
            key: impl AsRef<[u8]> + Send,
            flags: u32,
            exptime: i64,
            noreply: bool,
            data_block: impl AsRef<[u8]> + Send
        ) -> Result<StorageResult>;
        replace(
            key: impl AsRef<[u8]> + Send,
            flags: u32,
            exptime: i64,
            noreply: bool,
            data_block: impl AsRef<[u8]> + Send
        ) -> Result<StorageResult>;
        append(
            key: impl AsRef<[u8]> + Send,
            flags: u32,
            exptime: i64,
            noreply: bool,
            data_block: impl AsRef<[u8]> + Send
        ) -> Result<StorageResult>;
        prepend(
            key: impl AsRef<[u8]> + Send,
            flags: u32,
            exptime: i64,
            noreply: bool,
            data_block: impl AsRef<[u8]> + Send
        ) -> Result<StorageResult>;
        cas(
            key: impl AsRef<[u8]> + Send,
            flags: u32,
            exptime: i64,
            cas_unique: u64,
            noreply: bool,
            data_block: impl AsRef<[u8]> + Send
        ) -> Result<StorageResult>;
        delete(key: impl AsRef<[u8]> + Send, noreply: bool) -> Result<DeleteResult>;
        incr(
            key: impl AsRef<[u8]> + Send,
            value: u64,
            noreply: bool
        ) -> Result<IncrDecrResult>;
        decr(
            key: impl AsRef<[u8]> + Send,
            value: u64,
            noreply: bool
        ) -> Result<IncrDecrResult>;
        touch(
            key: impl AsRef<[u8]> + Send,
            exptime: i64,
            noreply: bool
        ) -> Result<TouchResult>;
        me(key: impl AsRef<[u8]> + Send) -> Result<Option<String>>;
        mg(key: impl AsRef<[u8]> + Send, flags: &[MgFlag]) -> Result<MgItem>;
        ms(
            key: impl AsRef<[u8]> + Send,
            flags: &[MsFlag],
            data_block: impl AsRef<[u8]> + Send
        ) -> Result<MsItem>;
        md(key: impl AsRef<[u8]> + Send, flags: &[MdFlag]) -> Result<MdItem>;
        ma(key: impl AsRef<[u8]> + Send, flags: &[MaFlag]) -> Result<MaItem>;
    }
}

impl ClusterPipelineSelector for ClusterClient {
    fn select_pipeline_connections<'a>(
        &mut self,
        keys: &'a [&'a [u8]],
    ) -> Result<Vec<(PipelineConnection, Vec<&'a [u8]>)>> {
        if self.pools.is_empty() {
            return Err(no_servers_err());
        }
        let mut grouped: HashMap<&str, Vec<&'a [u8]>> = HashMap::new();
        for &key in keys {
            let node = self.server_for_key(key).ok_or_else(no_servers_err)?;
            grouped.entry(node).or_default().push(key);
        }
        let mut routed = Vec::with_capacity(grouped.len());
        for (node, shard_keys) in grouped {
            let pool = self.pools.get(node).ok_or_else(no_servers_err)?;
            routed.push((
                PipelineConnection::Managed(pool.get_connection()),
                shard_keys,
            ));
        }
        Ok(routed)
    }
}

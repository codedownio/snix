//! nox: a local read-through cache of path infos that can be told to forget everything.
//!
//! A build's Nix eval issues tens of thousands of IsValidPath/QueryPathInfo queries, mostly for
//! the same store paths, and a rebuild re-queries almost the same closure; answering them
//! locally saves a round trip to the remote store each. Path info is immutable while it exists,
//! but the remote store's garbage collector deletes paths, so whoever runs the daemon must
//! [flush](FlushablePathInfoCache::serve_flushes) the cache after every sweep.

use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use futures::stream::BoxStream;
use lru::LruCache;
use snix_store::nar::NarCalculationService;
use snix_store::pathinfoservice::{Error, PathInfo, PathInfoService};
use tokio::net::UnixListener;
use tracing::{info, warn};

pub struct FlushablePathInfoCache {
    inner: Arc<dyn PathInfoService>,
    lru: Mutex<LruCache<[u8; 20], PathInfo>>,
    flushes: AtomicU64,
}

impl FlushablePathInfoCache {
    pub fn new(inner: Arc<dyn PathInfoService>, capacity: NonZeroUsize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            lru: Mutex::new(LruCache::new(capacity)),
            flushes: AtomicU64::new(0),
        })
    }

    pub fn flush(&self) {
        let mut lru = self.lru.lock().unwrap();
        self.flushes.fetch_add(1, SeqCst);
        lru.clear();
    }

    /// Remember `path_info` unless a flush has happened since `flushes_before` was read: it may
    /// describe a path that flush was about.
    fn remember(&self, path_info: &PathInfo, flushes_before: u64) {
        let mut lru = self.lru.lock().unwrap();
        if self.flushes.load(SeqCst) == flushes_before {
            lru.put(*path_info.store_path.digest(), path_info.clone());
        }
    }

    /// Flush on every connection to the unix socket at `path`, closing the connection once the
    /// cache is empty.
    pub fn serve_flushes(self: Arc<Self>, path: &Path) -> std::io::Result<()> {
        let _ = std::fs::remove_file(path);
        let listener = UnixListener::bind(path)?;
        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok(_connection) => {
                        self.flush();
                        info!("path-info cache flushed");
                    }
                    Err(e) => warn!(error = %e, "accepting a flush connection failed"),
                }
            }
        });
        Ok(())
    }
}

#[tonic::async_trait]
impl PathInfoService for FlushablePathInfoCache {
    async fn get(&self, digest: [u8; 20]) -> Result<Option<PathInfo>, Error> {
        if let Some(hit) = self.lru.lock().unwrap().get(&digest).cloned() {
            return Ok(Some(hit));
        }
        let flushes_before = self.flushes.load(SeqCst);
        let found = self.inner.get(digest).await?;
        if let Some(path_info) = &found {
            self.remember(path_info, flushes_before);
        }
        Ok(found)
    }

    async fn put(&self, path_info: PathInfo) -> Result<PathInfo, Error> {
        let flushes_before = self.flushes.load(SeqCst);
        let path_info = self.inner.put(path_info).await?;
        self.remember(&path_info, flushes_before);
        Ok(path_info)
    }

    fn list(&self) -> BoxStream<'static, Result<PathInfo, Error>> {
        self.inner.list()
    }

    fn nar_calculation_service(&self) -> Option<Arc<dyn NarCalculationService>> {
        self.inner.nar_calculation_service()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use snix_store::fixtures::PATH_INFO;

    /// A store holding at most one path info, which a "sweep" can take away.
    #[derive(Default)]
    struct Store(Mutex<Option<PathInfo>>);

    #[tonic::async_trait]
    impl PathInfoService for Store {
        async fn get(&self, _digest: [u8; 20]) -> Result<Option<PathInfo>, Error> {
            Ok(self.0.lock().unwrap().clone())
        }

        async fn put(&self, path_info: PathInfo) -> Result<PathInfo, Error> {
            *self.0.lock().unwrap() = Some(path_info.clone());
            Ok(path_info)
        }

        fn list(&self) -> BoxStream<'static, Result<PathInfo, Error>> {
            unimplemented!()
        }
    }

    fn cache_over(store: Arc<Store>) -> Arc<FlushablePathInfoCache> {
        FlushablePathInfoCache::new(store, NonZeroUsize::new(8).unwrap())
    }

    #[tokio::test]
    async fn a_hit_outlives_the_store_until_a_flush() {
        let store = Arc::new(Store::default());
        let cache = cache_over(store.clone());
        let digest = *PATH_INFO.store_path.digest();
        assert!(cache.get(digest).await.unwrap().is_none());

        store.put(PATH_INFO.clone()).await.unwrap();
        assert!(cache.get(digest).await.unwrap().is_some());

        *store.0.lock().unwrap() = None;
        assert!(cache.get(digest).await.unwrap().is_some());
        cache.flush();
        assert!(cache.get(digest).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn an_answer_fetched_across_a_flush_is_not_remembered() {
        let cache = cache_over(Arc::default());
        let before = cache.flushes.load(SeqCst);
        cache.flush();
        cache.remember(&PATH_INFO, before);
        assert!(cache.lru.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_connection_to_the_flush_socket_empties_the_cache() {
        use tokio::io::AsyncReadExt;
        let dir = std::env::temp_dir().join(format!("snix-flush-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cache = cache_over(Arc::default());
        cache.put(PATH_INFO.clone()).await.unwrap();
        cache
            .clone()
            .serve_flushes(&dir.join("flush.sock"))
            .unwrap();

        // The daemon closes the connection once it has flushed.
        let mut connection = tokio::net::UnixStream::connect(dir.join("flush.sock"))
            .await
            .unwrap();
        assert_eq!(connection.read(&mut [0u8; 1]).await.unwrap(), 0);
        assert!(cache.lru.lock().unwrap().is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }
}

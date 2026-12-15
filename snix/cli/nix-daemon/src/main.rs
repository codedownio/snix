use clap::Parser;
use mimalloc::MiMalloc;
use nix_compat::nix_daemon::handler::NixDaemon;
use nix_daemon::SnixDaemon;
use snix_build::buildservice;
use snix_cli::make_listener;
use snix_store::pathinfoservice::PathInfoService;
use snix_store::utils::{ServiceUrlsGrpc, construct_services};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::{error::Error, num::NonZeroUsize, sync::Arc};
use tracing::{error, info};

mod pathinfo_cache;
use pathinfo_cache::FlushablePathInfoCache;

/// nox: counts every pathinfo query the daemon serves and the time spent answering, so pod logs
/// show how much of a build's wall-clock goes to store metadata queries. Logged periodically.
struct CountingPathInfoService {
    inner: Arc<dyn PathInfoService>,
    gets: AtomicU64,
    found: AtomicU64,
    nanos: AtomicU64,
}

#[tonic::async_trait]
impl PathInfoService for CountingPathInfoService {
    async fn get(
        &self,
        digest: [u8; 20],
    ) -> Result<Option<snix_store::pathinfoservice::PathInfo>, snix_store::pathinfoservice::Error>
    {
        let t = std::time::Instant::now();
        let r = self.inner.get(digest).await;
        self.nanos.fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
        self.gets.fetch_add(1, Relaxed);
        if let Ok(Some(_)) = &r {
            self.found.fetch_add(1, Relaxed);
        }
        r
    }

    async fn has(&self, digest: [u8; 20]) -> Result<bool, snix_store::pathinfoservice::Error> {
        let t = std::time::Instant::now();
        let r = self.inner.has(digest).await;
        self.nanos.fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
        self.gets.fetch_add(1, Relaxed);
        if let Ok(true) = &r {
            self.found.fetch_add(1, Relaxed);
        }
        r
    }

    async fn put(
        &self,
        path_info: snix_store::pathinfoservice::PathInfo,
    ) -> Result<snix_store::pathinfoservice::PathInfo, snix_store::pathinfoservice::Error> {
        self.inner.put(path_info).await
    }

    fn list(
        &self,
    ) -> futures::stream::BoxStream<
        'static,
        Result<snix_store::pathinfoservice::PathInfo, snix_store::pathinfoservice::Error>,
    > {
        self.inner.list()
    }

    fn nar_calculation_service(&self) -> Option<Arc<dyn snix_store::nar::NarCalculationService>> {
        self.inner.nar_calculation_service()
    }
}

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Run Nix-compatible store daemon backed by snix.
#[derive(Parser)]
struct Cli {
    #[clap(flatten)]
    service_addrs: ServiceUrlsGrpc,

    /// The address to listen on. Must be a unix domain socket.
    #[clap(flatten)]
    listen_args: tokio_listener::ListenerAddressLFlag,

    #[clap(flatten)]
    tracing_args: snix_tracing::TracingArgs,

    /// Build service URI.
    ///
    /// The following schemes are supported by the following services:
    ///
    /// * dummy: for a dummy build service
    ///
    /// * oci:/path/to/bundle for a OCI build service
    ///
    /// * bwrap:/path/to/bundle for a bubblewrap service
    ///
    /// * grpc+http://[::1]:8000, grpc+https://[::1]:8000 or grpc+unix:/path/to/socket
    ///   for a GRPC remote builder.
    #[arg(long, env, default_value = "dummy:")]
    build_service_addr: String,

    /// nox: entries in the local path-info cache; 0 disables it. The remote store's garbage
    /// collector can delete what the cache remembers, so only enable it together with
    /// `--pathinfo-cache-flush-socket` and something that flushes after every sweep.
    #[arg(long, env = "NIX_DAEMON_PATHINFO_CACHE_ENTRIES", default_value_t = 0)]
    pathinfo_cache_entries: usize,

    /// nox: a unix socket to create; every connection to it empties the path-info cache and is
    /// closed once that is done.
    #[arg(long, env = "NIX_DAEMON_PATHINFO_CACHE_FLUSH_SOCKET")]
    pathinfo_cache_flush_socket: Option<std::path::PathBuf>,

    /// nox: seconds a cached path info is served for before the store is asked again; unset =
    /// until the next flush.
    #[arg(long, env = "NIX_DAEMON_PATHINFO_CACHE_LIFETIME_SECS")]
    pathinfo_cache_lifetime_secs: Option<u64>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let args = Cli::parse();

    let mut tracing_handle = snix_tracing::TracingBuilder::default()
        .handle_tracing_args(&args.tracing_args)
        .build()?;

    tokio::select! {
        _ = snix_cli::shutdown_signal() => {
            if let Err(e) = tracing_handle.shutdown().await {
                eprintln!("failed to shutdown tracing: {e}");
            }
            Ok(())
        },
        res = run(args) => {
            if let Err(e) = tracing_handle.shutdown().await {
                eprintln!("failed to shutdown tracing: {e}");
            }
            res
        }
    }
}

async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (
        _blob_store,
        _chunk_store,
        blob_engine,
        directory_service,
        path_info_service,
        nar_calculation_service,
    ) = construct_services(cli.service_addrs).await?;

    let build_service = buildservice::from_addr(
        &cli.build_service_addr,
        blob_engine.clone(),
        directory_service.clone(),
    )
    .await?;

    let path_info_service: Arc<dyn PathInfoService> =
        match NonZeroUsize::new(cli.pathinfo_cache_entries) {
            None => path_info_service,
            Some(capacity) => {
                let lifetime = cli
                    .pathinfo_cache_lifetime_secs
                    .map(std::time::Duration::from_secs);
                let cache = FlushablePathInfoCache::new(path_info_service, capacity, lifetime);
                if let Some(socket) = &cli.pathinfo_cache_flush_socket {
                    cache.clone().serve_flushes(socket)?;
                }
                cache
            }
        };

    // Count queries + daemon-side answer time; log every 5s while queries are flowing.
    let counting = Arc::new(CountingPathInfoService {
        inner: path_info_service,
        gets: AtomicU64::new(0),
        found: AtomicU64::new(0),
        nanos: AtomicU64::new(0),
    });
    let path_info_service: Arc<dyn PathInfoService> = counting.clone();
    tokio::spawn({
        let c = counting;
        async move {
            let mut last = 0u64;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                let gets = c.gets.load(Relaxed);
                if gets != last {
                    last = gets;
                    info!(
                        gets,
                        found = c.found.load(Relaxed),
                        total_ms = c.nanos.load(Relaxed) / 1_000_000,
                        "pathinfo query stats (cumulative)"
                    );
                }
            }
        }
    });

    let io = Arc::new(SnixDaemon::new(
        blob_engine,
        directory_service,
        path_info_service,
        nar_calculation_service,
        build_service,
        Vec::new(),
    ));

    let listen_address = cli.listen_args.listen_address.unwrap_or_else(|| {
        "/tmp/snix-daemon.sock"
            .parse()
            .expect("invalid fallback listen address")
    });

    let mut listener = make_listener(&listen_address, &cli.listen_args.listener_options).await?;

    while let Ok((connection, _)) = listener.accept().await {
        let io = io.clone();
        tokio::spawn(async move {
            match NixDaemon::initialize(io.clone(), connection).await {
                Ok(mut daemon) => {
                    if let Err(error) = daemon.handle_client().await {
                        match error.kind() {
                            std::io::ErrorKind::UnexpectedEof => {
                                // client disconnected, nothing to do
                            }
                            _ => {
                                // otherwise log the error and disconnect
                                error!(error=?error, "client error");
                            }
                        }
                    }
                }
                Err(err) => {
                    error!(%err, "nix-daemon handshake failed");
                }
            }
        });
    }
    Ok(())
}

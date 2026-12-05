use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(windows)]
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread;
use std::time::Duration;

use fs2::FileExt as _;
use notify::Watcher as _;
use sinomo_runtime::config::{ConfigRegistry, ConfigStore, ConfigWriteTarget};
use sinomo_runtime::daemon::{DaemonComponentFactory, DaemonPaths};
use sinomo_runtime::dfs::{
    SIFS_MOUNT_CONFIG_KEY, SIFS_MOUNT_CURSOR_ONLY_RECOVERY_ROUTE, SIFS_MOUNT_STATUS_CONFIG_KEY,
    SIFS_MOUNT_STATUS_ROUTE, SifsMountConfig, SifsMountCursorOnlyRecoveryRequest,
    SifsMountPlatform, SifsMountRuntimePhase, SifsMountRuntimeStatus, SifsMountStatusRequest,
    SifsMountStatusResponse, sifs_mount_config_definition, sifs_mount_status_config_definition,
};
use sinomo_runtime::local::SinomoDataDir;
use sinomo_runtime::network::ObjectRpcRequest;
use sinomo_runtime::service::{
    Service, ServiceContext, ServiceDisposition, ServiceError, ServiceFuture,
    ServiceRegistryBuilder, ServiceRoute,
};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

const RETRY_DELAY: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub(crate) struct SifsMountSupervisorService {
    inner: Arc<SupervisorInner>,
}

struct SupervisorInner {
    status: RwLock<SifsMountRuntimeStatus>,
    persisted_status: Mutex<Option<SifsMountRuntimeStatus>>,
    config_dirty: AtomicBool,
    shutdown: AtomicBool,
    wake: Arc<SupervisorWake>,
    worker: Mutex<Option<thread::JoinHandle<()>>>,
}

#[derive(Default)]
struct SupervisorWake {
    pending: Mutex<bool>,
    changed: Condvar,
}

impl SupervisorWake {
    fn signal(&self) {
        if let Ok(mut pending) = self.pending.lock() {
            *pending = true;
            self.changed.notify_all();
        }
    }

    fn wait(&self, timeout: Option<Duration>) {
        let Ok(mut pending) = self.pending.lock() else {
            return;
        };
        if *pending {
            *pending = false;
            return;
        }
        match timeout {
            Some(timeout) => {
                let (mut pending, _) = self
                    .changed
                    .wait_timeout(pending, timeout)
                    .unwrap_or_else(|error| error.into_inner());
                *pending = false;
            }
            None => {
                let mut pending = self
                    .changed
                    .wait(pending)
                    .unwrap_or_else(|error| error.into_inner());
                *pending = false;
            }
        }
    }
}

impl SifsMountSupervisorService {
    fn new(data_dir: SinomoDataDir, daemon_paths: DaemonPaths, daemon_pid: u32) -> Self {
        let wake = Arc::new(SupervisorWake::default());
        let inner = Arc::new(SupervisorInner {
            status: RwLock::new(SifsMountRuntimeStatus::default()),
            persisted_status: Mutex::new(None),
            config_dirty: AtomicBool::new(true),
            shutdown: AtomicBool::new(false),
            wake: Arc::clone(&wake),
            worker: Mutex::new(None),
        });
        let worker_inner = Arc::clone(&inner);
        let worker = thread::Builder::new()
            .name("sinomo-sifs-mount".to_string())
            .spawn(move || run_supervisor(data_dir, daemon_paths, daemon_pid, worker_inner))
            .expect("spawn SIFS mount component worker");
        *inner.worker.lock().expect("mount worker lock") = Some(worker);
        Self { inner }
    }

    fn status(&self) -> SifsMountRuntimeStatus {
        self.inner
            .status
            .read()
            .map(|status| status.clone())
            .unwrap_or_else(|_| {
                error_status(&SifsMountConfig::default(), None, "status lock failed")
            })
    }
}

impl Drop for SupervisorInner {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.wake.signal();
        if let Ok(worker) = self.worker.get_mut()
            && let Some(worker) = worker.take()
        {
            let _ = worker.join();
        }
    }
}

impl Service for SifsMountSupervisorService {
    fn name(&self) -> &'static str {
        "sifs-mount-supervisor"
    }

    fn routes(&self) -> &'static [&'static str] {
        &[
            SIFS_MOUNT_STATUS_ROUTE,
            SIFS_MOUNT_CURSOR_ONLY_RECOVERY_ROUTE,
        ]
    }

    fn route_categories(&self) -> Vec<ServiceRoute> {
        vec![
            ServiceRoute::new(SIFS_MOUNT_STATUS_ROUTE, "sinomo.dfs.mount.status")
                .with_auth_scope("admin"),
            ServiceRoute::new(
                SIFS_MOUNT_CURSOR_ONLY_RECOVERY_ROUTE,
                "sinomo.dfs.mount.recovery",
            )
            .with_auth_scope("local-command"),
        ]
    }

    fn handle(&self, mut ctx: ServiceContext, request: ObjectRpcRequest) -> ServiceFuture<'_> {
        let status = self.status();
        Box::pin(async move {
            match request.route.as_str() {
                SIFS_MOUNT_STATUS_ROUTE => {
                    let _: SifsMountStatusRequest = ctx.decode_request_body(&request).await?;
                    ctx.respond_value(SIFS_MOUNT_STATUS_ROUTE, SifsMountStatusResponse { status })?;
                }
                SIFS_MOUNT_CURSOR_ONLY_RECOVERY_ROUTE => {
                    let _: SifsMountCursorOnlyRecoveryRequest =
                        ctx.decode_request_body(&request).await?;
                    return Err(ServiceError::Service(
                        "filesystem-provider recovery is owned by the active external component"
                            .to_string(),
                    ));
                }
                route => return Err(ServiceError::UnknownRoute(route.to_string())),
            }
            Ok(ServiceDisposition::Continue)
        })
    }
}

pub(crate) fn sifs_mount_supervisor_component_factory(
    data_dir: SinomoDataDir,
    daemon_paths: DaemonPaths,
) -> DaemonComponentFactory {
    let service = SifsMountSupervisorService::new(data_dir, daemon_paths, std::process::id());
    let ready = service.clone();
    Arc::new(
        sinomo_runtime::module::StaticComponentFactory::new(
            sinomo_runtime::module::ComponentDescriptor::new(
                "sifs-mount-supervisor",
                env!("CARGO_PKG_VERSION"),
            ),
            move |_, scope| {
                scope.set_services(
                    ServiceRegistryBuilder::default()
                        .register(service.clone())
                        .build(),
                );
                let ready = ready.clone();
                scope.on_host_ready(move || ready.inner.wake.signal());
                Ok(())
            },
        )
        .expect("SIFS mount supervisor component descriptor"),
    )
}

fn run_supervisor(
    data_dir: SinomoDataDir,
    _daemon_paths: DaemonPaths,
    daemon_pid: u32,
    inner: Arc<SupervisorInner>,
) {
    let store = match mount_config_store() {
        Ok(store) => store,
        Err(error) => {
            publish_observed(
                &inner,
                error_status(&SifsMountConfig::default(), None, error),
            );
            return;
        }
    };
    // An inactive supervisor observes configuration; it owns no mount. Acquire
    // the shared foreground/managed fence only before starting a provider.
    let mut lease: Option<SifsMountLease> = None;
    let config_watcher = match start_config_watcher(&data_dir, Arc::clone(&inner)) {
        Ok(watcher) => Some(watcher),
        Err(error) => {
            tracing::warn!("watch SIFS mount config; falling back to bounded polling: {error}");
            None
        }
    };
    let mut active: Option<ActiveMount> = None;
    let mut active_config: Option<SifsMountConfig> = None;
    let mut desired_config: Option<SifsMountConfig> = None;
    let mut restart_count = 0_u64;
    while !inner.shutdown.load(Ordering::Acquire) {
        if config_watcher.is_none() {
            inner.config_dirty.store(true, Ordering::Release);
        }
        if desired_config.is_none() || inner.config_dirty.swap(false, Ordering::AcqRel) {
            match store.get_typed::<SifsMountConfig>(&data_dir, None, SIFS_MOUNT_CONFIG_KEY) {
                Ok(config) => desired_config = Some(config),
                Err(error) => {
                    stop_active(&mut active, ActiveMountStopDisposition::Disconnect);
                    active_config = None;
                    inner.config_dirty.store(true, Ordering::Release);
                    publish(
                        &store,
                        &data_dir,
                        &inner,
                        error_status(
                            &SifsMountConfig::default(),
                            None,
                            format!("read SIFS mount config: {error}"),
                        ),
                    );
                    inner.wake.wait(Some(RETRY_DELAY));
                    continue;
                }
            }
        }
        let config = desired_config
            .as_ref()
            .expect("mount config is loaded before reconciliation")
            .clone();
        if !config.enabled {
            stop_active(
                &mut active,
                ActiveMountStopDisposition::UnregisterPreservingState,
            );
            if let Some(ActiveMount::UnconfirmedStop(error)) = active.as_ref() {
                publish(
                    &store,
                    &data_dir,
                    &inner,
                    error_status(&config, None, error.clone()),
                );
                inner.wake.wait(None);
                continue;
            }
            lease.take();
            active_config = None;
            publish(
                &store,
                &data_dir,
                &inner,
                disabled_status(&config, daemon_pid, restart_count),
            );
            inner.wake.wait(None);
            continue;
        }
        let mount_point = match resolve_mount_point(&data_dir, &config.mount_point) {
            Ok(path) => path,
            Err(error) => {
                stop_active(&mut active, ActiveMountStopDisposition::Disconnect);
                publish(
                    &store,
                    &data_dir,
                    &inner,
                    error_status(&config, None, error),
                );
                inner.wake.wait(Some(RETRY_DELAY));
                continue;
            }
        };
        let needs_start = active.is_none() || active_config.as_ref() != Some(&config);
        if needs_start {
            let stop_disposition = replacement_stop_disposition(active_config.as_ref(), &config);
            stop_active(&mut active, stop_disposition);
            if let Some(ActiveMount::UnconfirmedStop(error)) = active.as_ref() {
                publish(
                    &store,
                    &data_dir,
                    &inner,
                    error_status(&config, None, error.clone()),
                );
                inner.wake.wait(None);
                continue;
            }
            if lease.is_none() {
                match SifsMountLease::try_acquire(&data_dir, "managed daemon component") {
                    Ok(acquired) => lease = Some(acquired),
                    Err(error) => {
                        publish(
                            &store,
                            &data_dir,
                            &inner,
                            error_status(&config, Some(&mount_point), error),
                        );
                        inner.wake.wait(Some(RETRY_DELAY));
                        continue;
                    }
                }
            }
            restart_count = restart_count.saturating_add(1);
            publish(
                &store,
                &data_dir,
                &inner,
                starting_status(&config, &mount_point, daemon_pid, restart_count),
            );
            match ActiveMount::start(
                &data_dir,
                &config,
                &mount_point,
                Arc::clone(&inner),
                daemon_pid,
                restart_count,
            ) {
                Ok(mount) => {
                    active = Some(mount);
                    active_config = Some(config.clone());
                }
                Err(error) => {
                    let retry_delay = mount_error_retry_delay(&error);
                    publish(
                        &store,
                        &data_dir,
                        &inner,
                        error_status(&config, Some(&mount_point), error),
                    );
                    inner.wake.wait(retry_delay);
                    continue;
                }
            }
        }
        if let Some(mount) = active.as_mut() {
            match mount.status(daemon_pid, restart_count) {
                Ok(status) => {
                    // A newly mounted provider and callback-driven Windows
                    // updates are state transitions. Linux's bounded health
                    // poll is intentionally memory-only while healthy.
                    if cfg!(windows) {
                        // The callback already published this observation. A newer
                        // callback can arrive while the config file is written.
                        persist_status(&store, &data_dir, &inner, &status);
                    } else if needs_start {
                        publish(&store, &data_dir, &inner, status);
                    }
                }
                Err(error) => {
                    let retry_delay = mount_error_retry_delay(&error);
                    publish(
                        &store,
                        &data_dir,
                        &inner,
                        error_status(&config, Some(&mount_point), error),
                    );
                    stop_active(&mut active, ActiveMountStopDisposition::Disconnect);
                    active_config = None;
                    inner.wake.wait(retry_delay);
                    continue;
                }
            }
        }
        let wait = active
            .as_ref()
            .map_or(Some(RETRY_DELAY), ActiveMount::health_poll_interval);
        inner.wake.wait(wait);
    }
    stop_active(&mut active, ActiveMountStopDisposition::Disconnect);
}

fn mount_error_retry_delay(error: &str) -> Option<Duration> {
    if error.contains("mount-cancellation-event:")
        || error
            .contains("full-reconciliation-effect: refusing to remove non-placeholder local path")
    {
        None
    } else {
        Some(RETRY_DELAY)
    }
}

fn mount_config_store() -> Result<ConfigStore, String> {
    let registry = ConfigRegistry::builder()
        .register(sifs_mount_config_definition())
        .map_err(|error| error.to_string())?
        .register(sifs_mount_status_config_definition())
        .map_err(|error| error.to_string())?
        .build();
    Ok(ConfigStore::new(registry))
}

pub(crate) fn managed_sifs_mount_config(
    data_dir: &SinomoDataDir,
) -> Result<SifsMountConfig, String> {
    mount_config_store()?
        .get_typed(data_dir, None, SIFS_MOUNT_CONFIG_KEY)
        .map_err(|error| error.to_string())
}

pub(crate) fn configure_managed_sifs_mount(
    data_dir: &SinomoDataDir,
    config: &SifsMountConfig,
) -> Result<PathBuf, String> {
    data_dir
        .ensure_root_layout()
        .map_err(|error| error.to_string())?;
    let mount_point = resolve_mount_point(data_dir, &config.mount_point)?;
    mount_config_store()?
        .set_typed(
            data_dir,
            None,
            SIFS_MOUNT_CONFIG_KEY,
            config,
            ConfigWriteTarget::Local,
        )
        .map_err(|error| error.to_string())?;
    Ok(mount_point)
}

fn start_config_watcher(
    data_dir: &SinomoDataDir,
    inner: Arc<SupervisorInner>,
) -> Result<notify::RecommendedWatcher, String> {
    let path = sifs_mount_config_definition().local_path(data_dir);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    let watched = path.clone();
    let mut watcher = notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
        if event
            .ok()
            .is_some_and(|event| config_watcher_event_requires_reload(&event, &watched))
        {
            inner.config_dirty.store(true, Ordering::Release);
            inner.wake.signal();
        }
    })
    .map_err(|error| error.to_string())?;
    watcher
        .watch(
            path.parent().unwrap_or_else(|| Path::new(".")),
            notify::RecursiveMode::NonRecursive,
        )
        .map_err(|error| error.to_string())?;
    Ok(watcher)
}

fn config_watcher_event_requires_reload(event: &notify::Event, watched: &Path) -> bool {
    !matches!(event.kind, notify::EventKind::Access(_))
        && event.paths.iter().any(|path| path == watched)
}

pub(crate) struct SifsMountLease {
    file: File,
}

impl SifsMountLease {
    pub(crate) fn try_acquire(data_dir: &SinomoDataDir, owner: &str) -> Result<Self, String> {
        let path = data_dir.root().join("daemon/sifs-mount.lock");
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|error| format!("open mount lease {}: {error}", path.display()))?;
        file.try_lock_exclusive().map_err(|error| {
            format!(
                "another managed or foreground mount owns {} while {owner} requested it: {error}",
                path.display()
            )
        })?;
        Ok(Self { file })
    }
}

impl Drop for SifsMountLease {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

enum ActiveMount {
    // A consumed provider handle may fail to confirm unmount. Keep its fence
    // until the supervisor ends; neither disable nor replacement implies exit.
    UnconfirmedStop(String),
    #[cfg(all(target_os = "linux", feature = "dfs-fuse"))]
    Fuse {
        handle: Option<sinomo_dfs_fuse::DfsFuseMountHandle>,
        config: SifsMountConfig,
        mount_point: PathBuf,
    },
    #[cfg(windows)]
    External(ExternalMount),
    #[cfg(not(any(all(target_os = "linux", feature = "dfs-fuse"), windows)))]
    Unsupported,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ActiveMountStopDisposition {
    /// End the process-local projection worker while retaining Windows' durable
    /// sync-root registration and every placeholder identity beneath it.
    Disconnect,
    /// Explicitly relinquish this configured mount identity while retaining
    /// the provider's private queue/reconciliation state for a later re-enable.
    UnregisterPreservingState,
}

fn replacement_stop_disposition(
    active: Option<&SifsMountConfig>,
    desired: &SifsMountConfig,
) -> ActiveMountStopDisposition {
    if active.is_some_and(|active| {
        active.mount_point != desired.mount_point || active.root_path != desired.root_path
    }) {
        ActiveMountStopDisposition::UnregisterPreservingState
    } else {
        ActiveMountStopDisposition::Disconnect
    }
}

impl ActiveMount {
    fn health_poll_interval(&self) -> Option<Duration> {
        match self {
            Self::UnconfirmedStop(_) => None,
            #[cfg(all(target_os = "linux", feature = "dfs-fuse"))]
            Self::Fuse { .. } => Some(RETRY_DELAY),
            #[cfg(windows)]
            Self::External(_) => None,
            #[cfg(not(any(all(target_os = "linux", feature = "dfs-fuse"), windows)))]
            Self::Unsupported => Some(RETRY_DELAY),
        }
    }

    fn start(
        data_dir: &SinomoDataDir,
        config: &SifsMountConfig,
        mount_point: &Path,
        inner: Arc<SupervisorInner>,
        daemon_pid: u32,
        restart_count: u64,
    ) -> Result<Self, String> {
        #[cfg(not(windows))]
        let _ = (&inner, daemon_pid, restart_count);
        #[cfg(all(target_os = "linux", feature = "dfs-fuse"))]
        {
            let mut options = sinomo_dfs_fuse::DfsFuseMountOptions::new(mount_point)
                .with_data_dir(data_dir.root())
                .with_root_path(&config.root_path);
            options.read_only = config.read_only;
            options.allow_other = config.allow_other;
            options.operation_budget = sinomo_runtime::dfs::parse_mount_operation_budget(
                config.operation_budget.as_deref().unwrap_or_default(),
            )?;
            let handle = sinomo_dfs_fuse::mount_sifs_background(options)
                .map_err(|error| format!("start Unix FUSE mount: {error}"))?;
            return Ok(Self::Fuse {
                handle: Some(handle),
                config: config.clone(),
                mount_point: mount_point.to_path_buf(),
            });
        }
        #[cfg(windows)]
        {
            return ExternalMount::start(
                data_dir,
                config,
                mount_point,
                inner,
                daemon_pid,
                restart_count,
            )
            .map(Self::External);
        }
        #[cfg(not(any(all(target_os = "linux", feature = "dfs-fuse"), windows)))]
        {
            let _ = (data_dir, config, mount_point);
            return Ok(Self::Unsupported);
        }
        #[allow(unreachable_code)]
        Err("host filesystem presentation is unsupported on this platform".to_string())
    }

    fn status(
        &mut self,
        daemon_pid: u32,
        restart_count: u64,
    ) -> Result<SifsMountRuntimeStatus, String> {
        #[cfg(not(any(all(target_os = "linux", feature = "dfs-fuse"), windows)))]
        let _ = (daemon_pid, restart_count);
        match self {
            Self::UnconfirmedStop(error) => Err(error.clone()),
            #[cfg(all(target_os = "linux", feature = "dfs-fuse"))]
            Self::Fuse {
                handle,
                config,
                mount_point,
            } => {
                if !handle.as_ref().is_some_and(|handle| handle.is_active()) {
                    return Err("Unix FUSE mount stopped".to_string());
                }
                let mut status = starting_status(config, mount_point, daemon_pid, restart_count);
                status.phase = SifsMountRuntimePhase::Mounted;
                status.detail = "SIFS is mounted through Unix FUSE".to_string();
                Ok(status)
            }
            #[cfg(windows)]
            Self::External(mount) => mount.status(daemon_pid, restart_count),
            #[cfg(not(any(all(target_os = "linux", feature = "dfs-fuse"), windows)))]
            Self::Unsupported => Err("host filesystem presentation is unsupported".to_string()),
        }
    }

    fn stop(&mut self, disposition: ActiveMountStopDisposition) -> Result<(), String> {
        #[cfg(not(windows))]
        let _ = disposition;
        match self {
            Self::UnconfirmedStop(error) => Err(error.clone()),
            #[cfg(all(target_os = "linux", feature = "dfs-fuse"))]
            Self::Fuse { handle, .. } => match handle.take() {
                Some(handle) => handle.shutdown().map_err(|error| error.to_string()),
                None => Ok(()),
            },
            #[cfg(windows)]
            Self::External(mount) => mount.stop(disposition),
            #[cfg(not(any(all(target_os = "linux", feature = "dfs-fuse"), windows)))]
            Self::Unsupported => Ok(()),
        }
    }
}

#[cfg(windows)]
struct ExternalMount {
    config: SifsMountConfig,
    mount_point: PathBuf,
    data_dir_root: PathBuf,
    cancellation: sinomo_runtime::dfs::HostFilesystemCancellation,
    finished: mpsc::Receiver<Result<(), String>>,
    thread: Option<thread::JoinHandle<()>>,
    inner: Arc<SupervisorInner>,
}

#[cfg(windows)]
impl ExternalMount {
    fn start(
        data_dir: &SinomoDataDir,
        config: &SifsMountConfig,
        mount_point: &Path,
        inner: Arc<SupervisorInner>,
        daemon_pid: u32,
        restart_count: u64,
    ) -> Result<Self, String> {
        let data_dir_root = data_dir.root();
        let cancellation = sinomo_runtime::dfs::HostFilesystemCancellation::default();
        let worker_cancellation = cancellation.clone();
        let worker_data_dir = data_dir_root.clone();
        let worker_mount_point = mount_point.to_path_buf();
        let worker_config = config.clone();
        let finished_inner = Arc::clone(&inner);
        let sink: Arc<dyn sinomo_runtime::dfs::HostFilesystemStatusSink> =
            Arc::new(ExternalStatusSink {
                inner: Arc::clone(&inner),
                daemon_pid,
                restart_count,
            });
        let (finished_tx, finished) = mpsc::sync_channel(1);
        let thread = thread::Builder::new()
            .name("sinomo-host-filesystem-provider".to_string())
            .spawn(move || {
                let result = (|| {
                    let provider =
                        sinomo_runtime::dfs::HostFilesystemProviderClient::from_active_component(
                            &worker_data_dir,
                        )
                        .map_err(|error| error.to_string())?;
                    match provider
                        .reconcile(
                            worker_data_dir,
                            worker_mount_point,
                            worker_config,
                            Some(sink),
                            worker_cancellation,
                        )
                        .map_err(|error| error.to_string())?
                    {
                        sinomo_runtime::dfs::HostFilesystemProviderResponse::Error(error) => {
                            Err(format!("{}: {}", error.code, error.detail))
                        }
                        _ => Ok(()),
                    }
                })();
                let _ = finished_tx.send(result);
                finished_inner.wake.signal();
            })
            .map_err(|error| error.to_string())?;
        Ok(Self {
            config: config.clone(),
            mount_point: mount_point.to_path_buf(),
            data_dir_root,
            cancellation,
            finished,
            thread: Some(thread),
            inner,
        })
    }

    fn status(
        &mut self,
        daemon_pid: u32,
        restart_count: u64,
    ) -> Result<SifsMountRuntimeStatus, String> {
        match self.finished.try_recv() {
            Ok(Ok(())) => return Err("filesystem provider stopped while enabled".to_string()),
            Ok(Err(error)) => return Err(error),
            Err(mpsc::TryRecvError::Disconnected) => {
                return Err("filesystem provider result channel disconnected".to_string());
            }
            Err(mpsc::TryRecvError::Empty) => {}
        }
        Ok(self
            .inner
            .status
            .read()
            .map(|status| status.clone())
            .unwrap_or_else(|_| {
                starting_status(&self.config, &self.mount_point, daemon_pid, restart_count)
            }))
    }

    fn stop(&mut self, disposition: ActiveMountStopDisposition) -> Result<(), String> {
        self.cancellation.cancel();
        if let Some(thread) = self.thread.take() {
            thread
                .join()
                .map_err(|_| "filesystem provider thread panicked".to_string())?;
        }
        if disposition == ActiveMountStopDisposition::Disconnect {
            // The long-running native invocation has already stopped its
            // writable worker and called CfDisconnectSyncRoot. Registration is
            // persistent Windows state and must survive daemon restarts and
            // routine provider retries; CfUnregisterSyncRoot would rewrite
            // fully hydrated placeholders into ordinary files.
            return Ok(());
        }
        let provider = sinomo_runtime::dfs::HostFilesystemProviderClient::from_active_component(
            &self.data_dir_root,
        )
        .map_err(|error| error.to_string())?;
        match provider
            .stop(
                self.data_dir_root.clone(),
                self.mount_point.clone(),
                self.config.clone(),
                true,
            )
            .map_err(|error| error.to_string())?
        {
            sinomo_runtime::dfs::HostFilesystemProviderResponse::Error(error) => {
                Err(format!("{}: {}", error.code, error.detail))
            }
            _ => Ok(()),
        }
    }
}

#[cfg(windows)]
struct ExternalStatusSink {
    inner: Arc<SupervisorInner>,
    daemon_pid: u32,
    restart_count: u64,
}

#[cfg(windows)]
impl sinomo_runtime::dfs::HostFilesystemStatusSink for ExternalStatusSink {
    fn status(&self, mut status: SifsMountRuntimeStatus) {
        status.updated_at = now();
        status.daemon_pid = Some(self.daemon_pid);
        status.restart_count = self.restart_count;
        publish_observed(&self.inner, status);
        self.inner.wake.signal();
    }
}

fn stop_active(active: &mut Option<ActiveMount>, disposition: ActiveMountStopDisposition) {
    if let Some(mut mount) = active.take()
        && let Err(error) = mount.stop(disposition)
    {
        tracing::warn!("stop SIFS host mount: {error}");
        *active = Some(ActiveMount::UnconfirmedStop(error));
    }
}

pub(crate) fn resolve_mount_point(
    data_dir: &SinomoDataDir,
    value: &str,
) -> Result<PathBuf, String> {
    if value.trim() != value || value.is_empty() {
        return Err("mount point must be non-empty without surrounding whitespace".to_string());
    }
    let path = if value == "~" || value.starts_with("~/") || value.starts_with("~\\") {
        let home = std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .ok_or_else(|| "cannot expand mount point without a home directory".to_string())?;
        PathBuf::from(home).join(value.trim_start_matches(['~', '/', '\\']))
    } else {
        PathBuf::from(value)
    };
    if !path.is_absolute() {
        return Err("mount point must be absolute or begin with ~/".to_string());
    }
    if path.starts_with(data_dir.root()) || data_dir.root().starts_with(&path) {
        return Err("mount point must not overlap the Sinomo data directory".to_string());
    }
    Ok(path)
}

fn starting_status(
    config: &SifsMountConfig,
    mount_point: &Path,
    daemon_pid: u32,
    restart_count: u64,
) -> SifsMountRuntimeStatus {
    SifsMountRuntimeStatus {
        phase: SifsMountRuntimePhase::Starting,
        platform: SifsMountPlatform::current(),
        configured_mount_point: config.mount_point.clone(),
        resolved_mount_point: Some(mount_point.display().to_string()),
        root_path: config.root_path.clone(),
        read_only: config.read_only,
        sync_local_changes: config.sync_local_changes,
        daemon_pid: Some(daemon_pid),
        restart_count,
        detail: "starting SIFS host filesystem provider".to_string(),
        updated_at: now(),
        ..SifsMountRuntimeStatus::default()
    }
}

fn disabled_status(
    config: &SifsMountConfig,
    daemon_pid: u32,
    restart_count: u64,
) -> SifsMountRuntimeStatus {
    SifsMountRuntimeStatus {
        phase: SifsMountRuntimePhase::Disabled,
        platform: SifsMountPlatform::current(),
        configured_mount_point: config.mount_point.clone(),
        root_path: config.root_path.clone(),
        read_only: config.read_only,
        sync_local_changes: config.sync_local_changes,
        daemon_pid: Some(daemon_pid),
        restart_count,
        detail: "SIFS host mount is disabled".to_string(),
        updated_at: now(),
        ..SifsMountRuntimeStatus::default()
    }
}

fn error_status(
    config: &SifsMountConfig,
    mount_point: Option<&Path>,
    error: impl Into<String>,
) -> SifsMountRuntimeStatus {
    let error = error.into();
    SifsMountRuntimeStatus {
        phase: SifsMountRuntimePhase::Error,
        platform: SifsMountPlatform::current(),
        configured_mount_point: config.mount_point.clone(),
        resolved_mount_point: mount_point.map(|path| path.display().to_string()),
        root_path: config.root_path.clone(),
        read_only: config.read_only,
        sync_local_changes: config.sync_local_changes,
        last_error: Some(error.clone()),
        detail: error,
        updated_at: now(),
        ..SifsMountRuntimeStatus::default()
    }
}

fn publish(
    store: &ConfigStore,
    data_dir: &SinomoDataDir,
    inner: &SupervisorInner,
    status: SifsMountRuntimeStatus,
) {
    if persist_status(store, data_dir, inner, &status) {
        publish_observed(inner, status);
    }
}

fn persist_status(
    store: &ConfigStore,
    data_dir: &SinomoDataDir,
    inner: &SupervisorInner,
    status: &SifsMountRuntimeStatus,
) -> bool {
    let unchanged = inner
        .persisted_status
        .lock()
        .ok()
        .and_then(|persisted| persisted.as_ref().cloned())
        .is_some_and(|persisted| mount_status_persistence_equal(&persisted, status));
    if unchanged {
        return false;
    }
    let persisted = match store.set_typed(
        data_dir,
        None,
        SIFS_MOUNT_STATUS_CONFIG_KEY,
        status,
        ConfigWriteTarget::Local,
    ) {
        Ok(_) => true,
        Err(error) => {
            tracing::warn!("persist SIFS mount status: {error}");
            false
        }
    };
    if persisted && let Ok(mut previous) = inner.persisted_status.lock() {
        *previous = Some(status.clone());
    }
    true
}

fn mount_status_persistence_equal(
    left: &SifsMountRuntimeStatus,
    right: &SifsMountRuntimeStatus,
) -> bool {
    let mut left = left.clone();
    let mut right = right.clone();
    left.updated_at.clear();
    right.updated_at.clear();
    left == right
}

fn publish_observed(inner: &SupervisorInner, status: SifsMountRuntimeStatus) {
    if let Ok(mut observed) = inner.status.write() {
        let was_functional =
            observed.phase == SifsMountRuntimePhase::Connected && observed.worker_ready;
        let is_functional = status.phase == SifsMountRuntimePhase::Connected && status.worker_ready;
        for attention in &status.attention {
            if !observed.attention.iter().any(|previous| {
                previous.kind == attention.kind
                    && previous.path == attention.path
                    && previous.reason_code == attention.reason_code
            }) {
                tracing::warn!(
                    target: "sinomo.sifs.mount",
                    path = %attention.path,
                    reason_code = %attention.reason_code,
                    reason = %attention.reason,
                    safe_next_action = ?attention.safe_next_action,
                    mount_functional = status.phase == SifsMountRuntimePhase::Connected
                        && status.worker_ready,
                    "SIFS mount preserved a path-level issue for operator review"
                );
            }
        }
        for previous in &observed.attention {
            if !status.attention.iter().any(|attention| {
                attention.kind == previous.kind
                    && attention.path == previous.path
                    && attention.reason_code == previous.reason_code
            }) {
                tracing::info!(
                    target: "sinomo.sifs.mount",
                    path = %previous.path,
                    reason_code = %previous.reason_code,
                    "SIFS mount path-level issue was resolved"
                );
            }
        }
        if status.last_error != observed.last_error
            && let Some(error) = status.last_error.as_deref()
        {
            tracing::warn!(
                target: "sinomo.sifs.mount",
                error = %error,
                "SIFS mount entered an error state"
            );
        }
        if is_functional && !was_functional && status.conflict_count > 0 {
            tracing::warn!(
                target: "sinomo.sifs.mount",
                conflict_count = status.conflict_count,
                attention_overflow = status.attention_overflow,
                "SIFS mount is functional with preserved path-level issues; unrelated paths remain available"
            );
        }
        *observed = status;
    }
}

fn now() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn disabled_supervisor_leaves_foreground_mount_lease_available() {
        let root = sinomo_testdir::TestDir::new("disabled-supervisor-mount-lease");
        let data = SinomoDataDir::new(&root);
        data.ensure_root_layout().unwrap();
        let service = SifsMountSupervisorService::new(data.clone(), DaemonPaths::new(&data), 123);
        // Always drain this actual worker, including on an assertion failure.
        struct Stop(SifsMountSupervisorService);
        impl Drop for Stop {
            fn drop(&mut self) {
                self.0.inner.shutdown.store(true, Ordering::Release);
                self.0.inner.wake.signal();
                if let Some(worker) = self.0.inner.worker.lock().unwrap().take() {
                    worker.join().unwrap();
                }
            }
        }
        let stopped = Stop(service);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let status = stopped.0.status();
            if status.daemon_pid == Some(123) && status.phase == SifsMountRuntimePhase::Disabled {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "disabled status: {status:?}"
            );
            thread::sleep(Duration::from_millis(5));
        }
        let foreground = SifsMountLease::try_acquire(&data, "test foreground")
            .expect("a disabled supervisor owns no mount");
        assert!(SifsMountLease::try_acquire(&data, "competing foreground").is_err());
        drop(foreground);
        assert!(SifsMountLease::try_acquire(&data, "next foreground").is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn unconfirmed_mount_stop_retains_exclusion_through_repeated_disable() {
        let root = sinomo_testdir::TestDir::new("unconfirmed-supervisor-stop");
        let data = SinomoDataDir::new(&root);
        let lease = SifsMountLease::try_acquire(&data, "managed mount").unwrap();
        let mut active = Some(ActiveMount::UnconfirmedStop("unmount not confirmed".into()));
        for _ in 0..2 {
            stop_active(
                &mut active,
                ActiveMountStopDisposition::UnregisterPreservingState,
            );
            assert!(matches!(active, Some(ActiveMount::UnconfirmedStop(_))));
            assert!(SifsMountLease::try_acquire(&data, "replacement").is_err());
        }
        drop(lease);
    }

    #[test]
    fn component_registers_provider_neutral_status_routes() {
        let root = sinomo_testdir::TestDir::new("sifs-mount-component");
        let data_dir = SinomoDataDir::new(&root);
        let factory =
            sifs_mount_supervisor_component_factory(data_dir.clone(), DaemonPaths::new(&data_dir));
        let scope = factory
            .mount(&sinomo_runtime::module::ComponentContext::new(Arc::new(
                data_dir,
            )))
            .expect("mount component");
        assert!(scope.services().owns(SIFS_MOUNT_STATUS_ROUTE));
        assert!(scope.services().owns(SIFS_MOUNT_CURSOR_ONLY_RECOVERY_ROUTE));
    }

    #[test]
    fn managed_configuration_roundtrips_without_provider_types() {
        let root = sinomo_testdir::TestDir::new("sifs-mount-config");
        let data_dir = SinomoDataDir::new(root.join("data"));
        let config = SifsMountConfig {
            mount_point: root.join("mount").display().to_string(),
            ..SifsMountConfig::default()
        };
        let resolved = configure_managed_sifs_mount(&data_dir, &config).expect("configure");
        assert_eq!(resolved, root.join("mount"));
        assert_eq!(managed_sifs_mount_config(&data_dir).expect("read"), config);
    }

    #[test]
    fn routine_restart_disconnects_but_mount_identity_change_unregisters() {
        let active = SifsMountConfig {
            enabled: true,
            mount_point: r"D:\sinomo".to_string(),
            root_path: "/".to_string(),
            read_only: false,
            sync_local_changes: true,
            ..SifsMountConfig::default()
        };
        let mut same_identity = active.clone();
        same_identity.allow_other = !same_identity.allow_other;
        assert_eq!(
            replacement_stop_disposition(Some(&active), &same_identity),
            ActiveMountStopDisposition::Disconnect
        );
        assert_eq!(
            replacement_stop_disposition(None, &same_identity),
            ActiveMountStopDisposition::Disconnect
        );

        let mut moved = active.clone();
        moved.mount_point = r"E:\sinomo".to_string();
        assert_eq!(
            replacement_stop_disposition(Some(&active), &moved),
            ActiveMountStopDisposition::UnregisterPreservingState
        );
        let mut rerooted = active.clone();
        rerooted.root_path = "/services".to_string();
        assert_eq!(
            replacement_stop_disposition(Some(&active), &rerooted),
            ActiveMountStopDisposition::UnregisterPreservingState
        );
    }

    #[test]
    fn mount_status_persistence_ignores_only_observation_time() {
        let mut current = SifsMountRuntimeStatus {
            phase: SifsMountRuntimePhase::Mounted,
            updated_at: "2026-08-29T00:00:00Z".to_string(),
            ..SifsMountRuntimeStatus::default()
        };
        let mut next = current.clone();
        next.updated_at = "2026-08-29T00:00:01Z".to_string();

        assert!(mount_status_persistence_equal(&current, &next));

        next.pending_operations = 1;
        assert!(!mount_status_persistence_equal(&current, &next));

        current.pending_operations = 1;
        assert!(mount_status_persistence_equal(&current, &next));
    }

    fn test_supervisor_inner() -> Arc<SupervisorInner> {
        Arc::new(SupervisorInner {
            status: RwLock::new(SifsMountRuntimeStatus::default()),
            persisted_status: Mutex::new(None),
            config_dirty: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
            wake: Arc::new(SupervisorWake::default()),
            worker: Mutex::new(None),
        })
    }

    #[cfg(windows)]
    #[test]
    fn provider_observation_time_survives_reads_and_persisting_an_older_snapshot() {
        use sinomo_runtime::dfs::HostFilesystemStatusSink;
        let root = sinomo_testdir::TestDir::new("sifs-provider-observation");
        let data_dir = SinomoDataDir::new(&root);
        data_dir.ensure_root_layout().unwrap();
        let store = mount_config_store().unwrap();
        let inner = test_supervisor_inner();
        let service = SifsMountSupervisorService {
            inner: Arc::clone(&inner),
        };
        let sink = ExternalStatusSink {
            inner: Arc::clone(&inner),
            daemon_pid: 42,
            restart_count: 1,
        };
        let mut event = SifsMountRuntimeStatus {
            phase: SifsMountRuntimePhase::Connected,
            worker_health_generation: 1,
            ..SifsMountRuntimeStatus::default()
        };
        sink.status(event.clone());
        let first = service.status();
        OffsetDateTime::parse(&first.updated_at, &Rfc3339).expect("supervisor timestamp");
        assert_eq!((first.daemon_pid, first.restart_count), (Some(42), 1));
        assert_eq!(service.status(), first);
        event.worker_health_generation = 2;
        sink.status(event);
        let latest = service.status();
        assert!(persist_status(&store, &data_dir, &inner, &first));
        assert_eq!(service.status(), latest);
        assert!(persist_status(&store, &data_dir, &inner, &latest));
        assert_eq!(
            store
                .get_typed::<SifsMountRuntimeStatus>(&data_dir, None, SIFS_MOUNT_STATUS_CONFIG_KEY)
                .unwrap(),
            latest
        );
    }

    #[test]
    fn mount_status_persistence_is_transition_driven() {
        let root = sinomo_testdir::TestDir::new("sifs-mount-status-transition");
        let data_dir = SinomoDataDir::new(&root);
        data_dir.ensure_root_layout().expect("data layout");
        let store = mount_config_store().expect("config store");
        let inner = test_supervisor_inner();
        let initial = SifsMountRuntimeStatus {
            phase: SifsMountRuntimePhase::Mounted,
            updated_at: "2026-08-29T00:00:00Z".to_string(),
            ..SifsMountRuntimeStatus::default()
        };

        publish(&store, &data_dir, &inner, initial.clone());
        let mut timestamp_only = initial.clone();
        timestamp_only.updated_at = "2026-08-29T00:00:01Z".to_string();
        publish(&store, &data_dir, &inner, timestamp_only);

        let persisted = store
            .get_typed::<SifsMountRuntimeStatus>(&data_dir, None, SIFS_MOUNT_STATUS_CONFIG_KEY)
            .expect("persisted status");
        assert_eq!(persisted.updated_at, initial.updated_at);

        let mut changed = initial;
        changed.pending_operations = 1;
        changed.updated_at = "2026-08-29T00:00:02Z".to_string();
        publish(&store, &data_dir, &inner, changed.clone());
        let persisted = store
            .get_typed::<SifsMountRuntimeStatus>(&data_dir, None, SIFS_MOUNT_STATUS_CONFIG_KEY)
            .expect("updated persisted status");
        assert_eq!(persisted, changed);
    }

    #[test]
    fn missing_native_cancellation_event_waits_for_a_state_change() {
        assert_eq!(
            mount_error_retry_delay(
                "mount-cancellation-event: Cloud Files mount requires a host-owned cancellation event"
            ),
            None
        );
        assert_eq!(
            mount_error_retry_delay("connect-sync-root: transient failure"),
            Some(RETRY_DELAY)
        );
        assert_eq!(
            mount_error_retry_delay(
                "full-reconciliation-effect: refusing to remove non-placeholder local path D:\\sinomo\\protected.json for a remote delete",
            ),
            None,
            "protected local conflicts require an operator or config change"
        );
        assert_eq!(
            mount_error_retry_delay("network: cluster is read-only while authority rejoins"),
            Some(RETRY_DELAY),
            "transient cluster failures must remain recoverable"
        );
    }
    #[test]
    fn config_watcher_ignores_reads_but_wakes_for_changes() {
        let watched = PathBuf::from("/tmp/sifs-mount.json");
        let access = notify::Event::new(notify::EventKind::Access(notify::event::AccessKind::Read))
            .add_path(watched.clone());
        assert!(!config_watcher_event_requires_reload(&access, &watched));

        let modified = notify::Event::new(notify::EventKind::Modify(
            notify::event::ModifyKind::Data(notify::event::DataChange::Any),
        ))
        .add_path(watched.clone());
        assert!(config_watcher_event_requires_reload(&modified, &watched));

        let unrelated =
            notify::Event::new(notify::EventKind::Modify(notify::event::ModifyKind::Any))
                .add_path(PathBuf::from("/tmp/sifs-mount-status.json"));
        assert!(!config_watcher_event_requires_reload(&unrelated, &watched));
    }
}

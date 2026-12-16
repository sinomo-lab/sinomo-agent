use super::*;

fn own_dfs_publish_task(data_dir: &SinomoDataDir, task: Option<tokio::task::JoinHandle<()>>) {
    let Some(task) = task else {
        return;
    };
    match dfs_runtime_host(data_dir) {
        Ok(host) => host.own_task(task),
        Err(_) => task.abort(),
    }
}

pub(super) fn daemon_dfs_metadata_replication_options() -> DfsMetadataJournalReplicationOptions {
    DfsMetadataJournalReplicationOptions {
        background_publication: true,
        max_batches_per_target: 1,
        ..sinomo_dfs::dfs_resident_metadata_replication_options()
    }
}

/// A lane publish runs because its shard committed new journal entries; it
/// sends those entries and nothing to a replica already at the head. Probing
/// caught-up replicas stays with explicit repair, so a publish leaves no
/// round in flight after every target has acknowledged the head.
pub(super) fn daemon_dfs_metadata_lane_replication_options() -> DfsMetadataJournalReplicationOptions
{
    DfsMetadataJournalReplicationOptions {
        probe_caught_up_replicas: false,
        ..daemon_dfs_metadata_replication_options()
    }
}

pub(super) fn daemon_dfs_smoke_options() -> sinomo_dfs::DfsSmokeOptions {
    sinomo_dfs::dfs_resident_smoke_options()
}

pub(super) fn daemon_dfs_metadata_publish_schedule_options() -> DfsMetadataPublishScheduleOptions {
    DfsMetadataPublishScheduleOptions {
        max_retry_rounds: DAEMON_DFS_METADATA_PUBLISH_MAX_RETRY_ROUNDS,
        retry_delay: DAEMON_DFS_METADATA_PUBLISH_RETRY_INITIAL_DELAY,
        max_retry_delay: DAEMON_DFS_METADATA_PUBLISH_RETRY_MAX_DELAY,
    }
}

pub(super) fn daemon_dfs_metadata_publish_discovery_schedule_options()
-> DfsMetadataPublishScheduleOptions {
    DfsMetadataPublishScheduleOptions {
        max_retry_rounds: DAEMON_DFS_METADATA_PUBLISH_MAX_RETRY_ROUNDS,
        retry_delay: DAEMON_DFS_METADATA_DISCOVERY_RETRY_INITIAL,
        max_retry_delay: DAEMON_DFS_METADATA_DISCOVERY_RETRY_MAX,
    }
}

/// Why a background generation refresh did not get its admission.
enum DaemonDfsGenerationRefreshRefusal {
    /// Foreground work asked for admission first. `releases` follows the
    /// scheduler's admission releases from before the yield.
    Yielded {
        releases: tokio::sync::watch::Receiver<u64>,
    },
    Failed(String),
}

impl DaemonDfsGenerationRefreshRefusal {
    fn message(&self) -> String {
        match self {
            Self::Yielded { .. } => {
                "DFS metadata generation refresh yielded to foreground protocol work".into()
            }
            Self::Failed(error) => error.clone(),
        }
    }
}

async fn admit_daemon_dfs_background_generation_refresh(
    scheduler: &Arc<DaemonDfsMutationScheduler>,
) -> Result<DaemonDfsMutationAdmission, DaemonDfsGenerationRefreshRefusal> {
    // A queued global writer also blocks later exact readers. Background cache
    // refresh must use the same preemption edge as maintenance, or a publisher
    // on another shard can wait for an acknowledgement trapped behind it.
    // Yield only before admission: the existing publish owner retains its work
    // and retries, while admitted initialization remains protected to completion.
    // Subscribe before the admission can be refused, so the release of the
    // foreground work this refresh yields to is not missed.
    let mut releases = scheduler.subscribe_admission_releases();
    releases.mark_unchanged();
    let foreground = scheduler.begin_maintenance_interest();
    crate::runtime_admission::acquire_dfs_maintenance_admission_until_foreground_waits(
        &foreground,
        scheduler.admit(&DfsMessageExecutionScope::GlobalExclusive),
    )
    .await
    .map_err(|error| {
        DaemonDfsGenerationRefreshRefusal::Failed(format!(
            "DFS metadata generation admission failed: {error}"
        ))
    })?
    .ok_or(DaemonDfsGenerationRefreshRefusal::Yielded { releases })
}

// Idle discovery has no primary lane to reschedule. Its current owner can
// wait for the same foreground release and rejoin admission.
async fn admit_idle_generation_refresh(
    scheduler: &Arc<DaemonDfsMutationScheduler>,
    deadline: Option<tokio::time::Instant>,
) -> Result<DaemonDfsMutationAdmission, String> {
    let acquire = async {
        loop {
            match admit_daemon_dfs_background_generation_refresh(scheduler).await {
                Ok(admission) => return Ok(admission),
                Err(DaemonDfsGenerationRefreshRefusal::Failed(error)) => return Err(error),
                Err(DaemonDfsGenerationRefreshRefusal::Yielded { mut releases }) => {
                    releases.changed().await.map_err(|_| "DFS admission scheduler closed".to_string())?;
                }
            }
        }
    };
    match deadline {
        Some(limit) => tokio::time::timeout_at(limit, acquire)
            .await
            .map_err(|_| "DFS metadata generation admission deadline elapsed".to_string())?,
        None => acquire.await,
    }
}

/// A lane publish whose refresh yielded to foreground work is requested again
/// when that work releases its admission. The publish scheduler's own retry
/// timer stays behind it as a fallback only.
fn request_daemon_dfs_lane_publish_after_foreground_work(
    task_owner: &Arc<DfsRuntimeHost>,
    mut releases: tokio::sync::watch::Receiver<u64>,
    data_dir: SinomoDataDir,
    cluster_paths: ClusterPaths,
    runtime: tokio::runtime::Handle,
    lane: DaemonDfsMutationLaneKey,
) {
    let wake_runtime = runtime.clone();
    task_owner.own_task(runtime.spawn(async move {
        if releases.changed().await.is_ok() {
            schedule_daemon_dfs_metadata_publish_lane_on_runtime(
                data_dir,
                cluster_paths,
                &wake_runtime,
                None,
                lane,
            );
        }
    }));
}

pub(super) fn log_dfs_metadata_replication_report(report: DfsMetadataJournalReplicationReport) {
    for (level, line) in crate::metadata_replication::dfs_metadata_replication_notices(&report) {
        if level == tracing::Level::INFO {
            tracing::info!("sinomo daemon {line}");
        } else {
            tracing::warn!("sinomo daemon {line}");
        }
    }
    for line in sinomo_dfs::dfs_metadata_replication_fault_notice_lines(&report) {
        tracing::warn!(
            healing_class = "fault-inconsistency",
            "sinomo daemon {line}"
        );
    }
}

pub(crate) fn schedule_daemon_dfs_metadata_publish_on_runtime(
    paths: &DaemonPaths,
    runtime: &tokio::runtime::Handle,
    traceparent: Option<String>,
) -> Result<DfsMetadataPublishScheduleStart, DaemonError> {
    let data_dir = SinomoDataDir::new(daemon_data_dir(paths)?);
    let cluster_paths = ClusterPaths::new(&data_dir);
    Ok(
        schedule_daemon_dfs_metadata_publish_for_data_dir_on_runtime(
            data_dir,
            cluster_paths,
            runtime,
            traceparent,
            None,
        ),
    )
}

pub(super) fn schedule_daemon_dfs_metadata_publish_for_data_dir_on_runtime(
    data_dir: SinomoDataDir,
    cluster_paths: ClusterPaths,
    runtime: &tokio::runtime::Handle,
    traceparent: Option<String>,
    exact_lane: Option<DaemonDfsMutationLaneKey>,
) -> DfsMetadataPublishScheduleStart {
    // A served mutation already carries its authoritative filesystem/shard
    // identity. Mark that exact lane dirty before any fallible topology read;
    // planning inside the retained publisher will retry transient state or KV
    // projection failures without losing the committed journal edge.
    if let Some(lane) = exact_lane {
        return schedule_daemon_dfs_metadata_publish_lane_on_runtime(
            data_dir,
            cluster_paths,
            runtime,
            traceparent,
            lane,
        );
    }

    // Namespace/global operations and lifecycle materialization can append to
    // several shards. Retain the discovery edge before reading fallible
    // cluster state or topology; a transient read failure therefore retries
    // from this per-root lane without needing another DFS mutation.
    schedule_daemon_dfs_metadata_publish_discovery_on_runtime(
        data_dir,
        cluster_paths,
        runtime,
        traceparent,
    )
}

pub(super) fn schedule_daemon_dfs_allocator_cleanup_on_runtime(
    data_dir: SinomoDataDir,
    runtime: &tokio::runtime::Handle,
    mutation_scheduler: Arc<DaemonDfsMutationScheduler>,
) {
    #[cfg(test)]
    record_daemon_dfs_allocator_cleanup_request(&data_dir);
    let cleanup_scheduler = match daemon_dfs_allocator_cleanup_scheduler(&data_dir) {
        Ok(scheduler) => scheduler,
        Err(error) => {
            tracing::warn!(
                data_root = %data_dir.root().display(),
                "sinomo daemon DFS allocator cleanup could not be scheduled: {error}"
            );
            return;
        }
    };
    let run_scheduler = Arc::clone(&cleanup_scheduler);
    let report_data_root = data_dir.root();
    let error_data_root = report_data_root.clone();
    let owner_data_dir = data_dir.clone();
    let (_, task) = crate::schedule_dfs_metadata_publish_async_on_runtime_owned(
        Arc::clone(&cleanup_scheduler),
        runtime.clone(),
        DfsMetadataPublishScheduleOptions {
            max_retry_rounds: 0,
            ..daemon_dfs_metadata_publish_schedule_options()
        },
        move || {
            let data_dir = data_dir.clone();
            let mutation_scheduler = Arc::clone(&mutation_scheduler);
            let run_scheduler = Arc::clone(&run_scheduler);
            async move {
                loop {
                    // Publish interest before waiting for quiet. A foreground
                    // mutation can then invalidate this pass without queueing
                    // behind allocator work, even while it is still entering
                    // cluster or local admission.
                    let foreground_preemption = mutation_scheduler.begin_maintenance_interest();
                    tokio::select! {
                        biased;
                        _ = foreground_preemption.requested() => continue,
                        _ = tokio::time::sleep(DAEMON_DFS_ALLOCATOR_CLEANUP_QUIET_PERIOD) => {}
                    }
                    if run_scheduler.has_pending_request() {
                        // Let the retained scheduler consume the new cleanup
                        // edge and restart the quiet period from that request.
                        return Ok(DfsMetadataJournalReplicationReport {
                            outcomes: Vec::new(),
                        });
                    }
                    // Hold the node without admission: the trim changes no DFS
                    // state, and its end must wake none of the work that waits
                    // for an admission to be released.
                    let Some(global_admission) = mutation_scheduler.try_hold_node() else {
                        // Never become a queued writer ahead of foreground
                        // exact-shard traffic. A later quiet pass retries.
                        continue;
                    };
                    if foreground_preemption.is_requested() {
                        drop(global_admission);
                        continue;
                    }

                    let trim_data_dir = data_dir.clone();
                    let trim_started = Instant::now();
                    let allocator_trimmed = tokio::task::spawn_blocking(move || {
                        release_daemon_dfs_idle_allocator_pages(&trim_data_dir)
                    })
                    .await
                    .map_err(|error| format!("DFS allocator cleanup task failed: {error}"))?;
                    daemon_dfs_perf_trace(format_args!(
                        "dfs-allocator-cleanup data_root={} trimmed={} elapsed_ms={}",
                        data_dir.root().display(),
                        allocator_trimmed,
                        trim_started.elapsed().as_millis(),
                    ));
                    drop(global_admission);
                    return Ok(DfsMetadataJournalReplicationReport {
                        outcomes: Vec::new(),
                    });
                }
            }
        },
        move |_| {
            daemon_dfs_perf_trace(format_args!(
                "dfs-allocator-cleanup-complete data_root={}",
                report_data_root.display()
            ));
        },
        move |error| {
            tracing::warn!(
                data_root = %error_data_root.display(),
                "sinomo daemon DFS allocator cleanup failed: {error}"
            );
        },
    );
    own_dfs_publish_task(&owner_data_dir, task);
}

pub(super) fn schedule_daemon_dfs_replica_materialization_on_runtime(
    data_dir: SinomoDataDir,
    runtime: &tokio::runtime::Handle,
    shard: ResidentLocalMetadataShardHandle,
    data_owner_lock: Arc<DaemonDataOwnerLock>,
    admission: DaemonDfsMutationAdmission,
) {
    let owner_data_dir = data_dir.clone();
    let task = start_daemon_dfs_replica_materialization_on_runtime(
        data_dir,
        runtime,
        shard,
        data_owner_lock,
        admission,
    );
    own_dfs_publish_task(&owner_data_dir, task);
}

pub(super) fn start_daemon_dfs_replica_materialization_on_runtime(
    data_dir: SinomoDataDir,
    runtime: &tokio::runtime::Handle,
    shard: ResidentLocalMetadataShardHandle,
    data_owner_lock: Arc<DaemonDataOwnerLock>,
    admission: DaemonDfsMutationAdmission,
) -> Option<tokio::task::JoinHandle<()>> {
    let file_system_id = shard.file_system_id().clone();
    let shard_id = shard.shard_id().clone();
    let scheduler = match daemon_dfs_metadata_materialization_lane_scheduler(
        &data_dir,
        &file_system_id,
        &shard_id,
    ) {
        Ok(scheduler) => scheduler,
        Err(error) => {
            tracing::warn!(
                file_system_id = %file_system_id,
                shard_id = %shard_id.0,
                "sinomo daemon DFS replica materialization could not be scheduled: {error}"
            );
            return None;
        }
    };
    debug_assert!(admission.is_exact() || admission.is_global());
    let mutation_scheduler = admission.scheduler();
    // The accepted journal is durable. Keep producer admission through
    // registration, then retain only identity/data ownership while queued.
    // Replay resolves the current canonical generation after admission.
    #[cfg(any(test, feature = "test-support"))]
    let materialization_capture = materialization_test::capture(&data_dir, &shard);
    #[cfg(any(test, feature = "test-support"))]
    let materialization_observer = materialization_capture
        .as_ref()
        .map(|capture| capture.task_observer());
    drop(shard);
    let lane = Arc::new(DaemonDfsReplicaMaterializationLane {
        data_dir,
        runtime: runtime.clone(),
        lane: DaemonDfsMutationLaneKey {
            file_system_id: file_system_id.clone(),
            shard_id: shard_id.clone(),
        },
        mutation_scheduler,
        _data_owner_lock: data_owner_lock,
        allocator_cleanup_needed: AtomicBool::new(false),
    });
    let report_file_system_id = file_system_id.clone();
    let report_shard_id = shard_id.clone();
    let error_file_system_id = file_system_id;
    let error_shard_id = shard_id;
    #[cfg(any(test, feature = "test-support"))]
    let materialization_capture = Arc::new(Mutex::new(materialization_capture));
    let (_, task) = crate::schedule_dfs_metadata_publish_async_on_runtime_owned(
        Arc::clone(&scheduler),
        runtime.clone(),
        // A transient authority rollover must not discard accepted replay.
        // Retry/backoff retains only identity and data ownership, never a
        // mutation admission or a stale resident handle.
        daemon_dfs_metadata_publish_schedule_options(),
        move || {
            let lane = Arc::clone(&lane);
            let scheduler = Arc::clone(&scheduler);
            #[cfg(any(test, feature = "test-support"))]
            let materialization_capture = materialization_capture
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take();
            async move {
                #[cfg(any(test, feature = "test-support"))]
                if let Some(capture) = materialization_capture {
                    capture.wait().await;
                }
                use crate::DfsMetadataPublishPlanningAttempt::{Complete, WaitForResidentShard};
                let mut observation = crate::background_observation::DfsBackgroundObservation::new(
                    "materialization",
                    "journal",
                );
                let task_owner = registered_dfs_runtime_host(&lane.data_dir)
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| {
                        "DFS replica materialization has no registered runtime task owner"
                            .to_string()
                    })?;
                let materialized = loop {
                    let cluster_paths = ClusterPaths::new(&lane.data_dir);
                    let peer_snapshot = ensure_daemon_dfs_metadata_publish_resident_generation(
                        Arc::clone(&lane.mutation_scheduler),
                        lane.data_dir.clone(),
                        cluster_paths.clone(),
                        lane.lane.clone(),
                        lane.runtime.clone(),
                        Arc::clone(&lane._data_owner_lock),
                    )
                    .await?;
                    let materialize_lane = Arc::clone(&lane);
                    let scheduler = Arc::clone(&scheduler);
                    let attempt = sinomo_dfs::run_metadata_publish_lane_planning_with_admission(
                        Arc::clone(&lane.mutation_scheduler),
                        lane.lane.clone(),
                        task_owner.as_ref(),
                        move |_admission| {
                            // This closure and the helper's admission move
                            // into the blocking task. Cancelling the scheduler
                            // cannot release either capability during replay.
                            let Some(shard) = daemon_dfs_message_cache_exact_admission_handle(
                                &materialize_lane.data_dir,
                                &cluster_paths,
                                &peer_snapshot,
                                &materialize_lane.lane,
                                &materialize_lane.runtime,
                            )
                            .map_err(|error| error.to_string())?
                            else {
                                // Replan immediately after an authority change
                                // while queued; it is not a transport failure.
                                return Ok(Complete(None));
                            };
                            let Some(backend) =
                                shard.try_checkout().map_err(|error| error.to_string())?
                            else {
                                return Ok(WaitForResidentShard(shard));
                            };
                            // Exact-shard admission excludes journal producers.
                            // Replay consumes every append accepted before this
                            // claim, including notifications coalesced while queued.
                            scheduler.claim_pending_requests();
                            let materialized = {
                                #[cfg(any(test, feature = "test-support"))]
                                let _native_boundary =
                                    crate::native_shard_trace::enter_resident_replica_boundary_context(
                                        &materialize_lane.data_dir.root(),
                                        &materialize_lane._data_owner_lock,
                                        &shard,
                                        &peer_snapshot.local_node_id,
                                        _admission,
                                    );
                                materialize_lane
                                    .materialize(backend)
                                    .map_err(|error| error.to_string())?
                            };
                            Ok(Complete(Some(materialized)))
                        },
                    )
                    .await?;
                    if let Some(materialized) = attempt {
                        break materialized;
                    }
                    tokio::task::yield_now().await;
                };
                observation.finish("complete");
                daemon_dfs_perf_trace(format_args!(
                    "dfs-replica-materialization filesystem={} shard={} entries={materialized}",
                    lane.lane.file_system_id, lane.lane.shard_id.0,
                ));
                Ok(DfsMetadataJournalReplicationReport {
                    outcomes: Vec::new(),
                })
            }
        },
        move |_| {
            daemon_dfs_perf_trace(format_args!(
                "dfs-replica-materialization-complete filesystem={} shard={}",
                report_file_system_id, report_shard_id.0
            ));
        },
        move |error| {
            tracing::warn!(
                file_system_id = %error_file_system_id,
                shard_id = %error_shard_id.0,
                "sinomo daemon DFS replica materialization failed: {error}"
            );
        },
    );
    #[cfg(any(test, feature = "test-support"))]
    if let (Some(observer), Some(task)) = (materialization_observer, task.as_ref()) {
        observer.record(task);
    }
    drop(admission);
    task
}

/// Resolve a retained global publish edge without polling a synchronous cold
/// cache miss. The preflight owns the weak-registry authority generation until
/// lane discovery has consumed the exact proof; concurrent callers join its
/// single bounded ReadIndex and are woken by the refresh-owner guard.
pub(super) async fn daemon_dfs_metadata_publish_discovery_lanes_async(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    runtime: &tokio::runtime::Handle,
) -> Result<Vec<DaemonDfsMutationLaneKey>, String> {
    let state = sinomo_core::cluster::read_cluster_state_without_kv_async(runtime, cluster_paths)
        .await
        .map_err(|error| format!("DFS metadata lanes lack cluster state: {error}"))?;
    // Lane discovery has no caller and no deadline: its native authority and
    // routing reads wait for the projection's own event. No-primary nodes
    // still roll their resident metadata generation forward; their route read
    // must join the actual native owner outside DFS admission.
    let deadline = None::<tokio::time::Instant>;
    let authority = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        &state.cluster_id,
        &state.local_node_id,
        Some(runtime),
    )
    .map_err(|error| format!("DFS metadata lanes lack authority projection: {error}"))?;
    let preflight = warm_daemon_dfs_metadata_authority_before_deadline(authority, deadline)
        .await
        .map_err(|error| format!("DFS metadata lanes lack authority projection: {error}"))?;
    let authoritative = preflight
        .authority
        .retained_complete_prefix_for_generation(preflight.generation)
        .ok_or_else(|| {
            format!(
                "DFS metadata authority advanced after discovery preflight of generation {}",
                preflight.generation
            )
        })?;
    let lanes =
        sinomo_dfs::metadata_publish_lanes_from_authority(&state.local_node_id, &authoritative)?;
    if lanes.is_empty() {
        let peer_snapshot =
            read_daemon_dfs_message_peer_snapshot_before(cluster_paths, runtime, deadline)
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| "DFS metadata lanes lack a cluster peer snapshot".to_string())?;
        ensure_daemon_dfs_idle_resident_generation_after_preflight(
            data_dir.clone(),
            cluster_paths.clone(),
            peer_snapshot,
            preflight,
            runtime.clone(),
            deadline,
        )
        .await?;
    }
    Ok(lanes)
}

/// Keep a node with no local-primary publish lanes on the current resident
/// metadata generation. Without this authority-edge rollover, a node omitted
/// from every shard placement can retain its startup generation forever:
/// neither a primary publisher nor replica ingress exists to take the global
/// admission that replaces the stale cache entry.
pub(super) async fn ensure_daemon_dfs_idle_resident_generation_after_preflight(
    data_dir: SinomoDataDir,
    cluster_paths: ClusterPaths,
    peer_snapshot: DaemonDfsMessagePeerSnapshot,
    preflight: DaemonDfsMetadataAuthorityPreflight,
    runtime: tokio::runtime::Handle,
    deadline: Option<tokio::time::Instant>,
) -> Result<(), String> {
    let already_current = {
        let slot = daemon_dfs_message_service_cache()
            .existing_root(&data_dir.root())
            .map_err(|error| error.to_string())?;
        let cache = slot
            .as_ref()
            .map(|slot| slot.lock())
            .transpose()
            .map_err(|_| "DFS metadata resident cache is poisoned".to_string())?;
        cache
            .as_ref()
            .and_then(|entry| entry.as_ref())
            .is_some_and(|entry| {
                entry.signature.cluster_id == peer_snapshot.cluster_id
                    && entry.signature.local_node_id == peer_snapshot.local_node_id
                    && entry.signature.metadata_authority_generation == preflight.generation
                    && Arc::ptr_eq(&entry.metadata_authority_generation, &preflight.authority)
                    && entry.resident_metadata_initialized
                    && entry.resident_metadata_backend.is_some()
            })
    };
    if already_current {
        return Ok(());
    }

    let data_owner_lock = DaemonDfsControlPlaneKvClient::discover_data_owner_lock(&cluster_paths)
        .ok_or_else(|| {
        "DFS metadata idle-generation rollover lacks the live data-owner capability".to_string()
    })?;
    let mutation_scheduler =
        daemon_dfs_mutation_scheduler(&data_dir).map_err(|error| error.to_string())?;
    let task_owner = registered_dfs_runtime_host(&data_dir)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| {
            "DFS metadata idle-generation rollover lacks its live task owner".to_string()
        })?;
    let mut preflight = preflight;
    for replan in 0..=2 {
        #[cfg(test)]
        if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(&data_dir) {
            hook(super::message_host::DaemonDfsPreDispatchTestPoint::PublishGenerationAdmissionRequested { owner: "idle", caller_task: tokio::task::try_id() }, None, Some(&preflight)).map_err(|error|error.to_string())?;
        }
        let admission = admit_idle_generation_refresh(&mutation_scheduler, deadline).await?;
        let initialize_data_dir = data_dir.clone();
        let initialize_cluster_paths = cluster_paths.clone();
        let initialize_peer_snapshot = peer_snapshot.clone();
        let initialize_preflight = preflight.clone();
        let initialize_runtime = runtime.clone();
        let initialize_owner = Arc::clone(&data_owner_lock);
        #[cfg(test)]
        let caller_task = tokio::task::try_id();
        let initialized = crate::runtime_publish::run_owned_dfs_blocking(&task_owner, move || {
            let _admission = admission;
            let _data_owner_lock = initialize_owner;
            #[cfg(test)]
            if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(&initialize_data_dir) {
                hook(super::message_host::DaemonDfsPreDispatchTestPoint::PublishGenerationWorkerStarted {
                    owner: "idle", caller_task, global_admission: _admission.is_global(), data_owner_token: Arc::as_ptr(&_data_owner_lock) as usize,
                }, None, Some(&initialize_preflight))?;
            }
            try_daemon_dfs_resident_metadata_backend_after_preflight(
                &initialize_data_dir,
                &initialize_cluster_paths,
                &initialize_peer_snapshot,
                &initialize_preflight,
                &initialize_runtime,
            )
            .map(drop)
        })
        .await
        .map_err(|error| format!("DFS metadata idle-generation task failed: {error}"))?;
        match initialized {
            Ok(()) => return Ok(()),
            Err(DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale))
                if replan < 2 =>
            {
                daemon_dfs_record_authority_replan(&data_dir, "publish-idle", replan + 1, stale)
                    .map_err(|error| error.to_string())?;
                // The replan waits within the caller's budget, as the first
                // preflight did; lane discovery has none, so its replan
                // waits for the publication itself.
                preflight = warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
                    &cluster_paths,
                    &peer_snapshot,
                    &runtime,
                    deadline,
                    #[cfg(test)]
                    None,
                )
                .await
                .map_err(|error| error.to_string())?;
            }
            Err(error) => {
                return Err(format!(
                    "DFS metadata idle-generation rollover failed: {}",
                    error.into_dfs_error()
                ));
            }
        }
    }
    unreachable!("bounded idle resident preflight always returns")
}

pub(super) type DaemonDfsMetadataPublishDiscoveryFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<Vec<DaemonDfsMutationLaneKey>, String>> + Send + 'a,
    >,
>;

/// Heap-erases the deep Raft-forwarding future below the retained publisher.
///
/// The discovery path can enter network route selection through an
/// authoritative prefix read. Keeping that generic future inline makes one
/// scheduler poll construct the complete nested transport stack on a Tokio
/// worker. Dynamic dispatch here bounds the scheduler's poll frame while the
/// future state itself remains owned by the task.
pub(super) fn daemon_dfs_metadata_publish_discovery_lanes_boxed_async<'a>(
    data_dir: &'a SinomoDataDir,
    cluster_paths: &'a ClusterPaths,
    runtime: &'a tokio::runtime::Handle,
) -> DaemonDfsMetadataPublishDiscoveryFuture<'a> {
    Box::pin(daemon_dfs_metadata_publish_discovery_lanes_async(
        data_dir,
        cluster_paths,
        runtime,
    ))
}

/// Plan against one retained authority certificate. Only a typed rejection
/// before backend planning may release admission and rebind this same owner.
/// The immutable plan is executed by the caller once, outside this retry loop.
pub(super) async fn prepare_daemon_dfs_metadata_publish_with_replanning(
    mutation_scheduler: Arc<DaemonDfsMutationScheduler>,
    data_dir: SinomoDataDir,
    cluster_paths: ClusterPaths,
    lane: DaemonDfsMutationLaneKey,
    runtime: tokio::runtime::Handle,
    data_owner_lock: Arc<DaemonDataOwnerLock>,
    replication_options: sinomo_dfs::DfsMetadataJournalReplicationOptions,
    #[cfg(test)] invocation_hook: Option<Arc<super::message_host::DaemonDfsPreDispatchTestHook>>,
) -> Result<Option<sinomo_dfs::DfsPreparedClusterMetadataJournalPublish>, String> {
    // Planning has no deadline of its own. Its native reads and exact-lane
    // waits end on their own events; a failed attempt is retried by the
    // publish scheduler, whose timer only re-sends.
    let task_owner = registered_dfs_runtime_host(&data_dir)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| {
            "DFS metadata publish planning has no registered runtime task owner".to_string()
        })?;
    #[cfg(test)]
    let observed_admission = Arc::new(std::sync::Mutex::new(
        None::<std::sync::Weak<DaemonDfsMutationAdmission>>,
    ));
    for replan in 0..=2 {
        #[cfg(test)]
        if let Some(hook) = invocation_hook.as_ref() {
            hook(
                super::message_host::DaemonDfsPreDispatchTestPoint::PublishPlanningAttemptStarted {
                    replan,
                },
                None,
                None,
            )
            .map_err(|error| error.to_string())?;
        }
        let resident = ensure_daemon_dfs_metadata_publish_resident_generation_before_deadline(
            Arc::clone(&mutation_scheduler),
            data_dir.clone(),
            cluster_paths.clone(),
            lane.clone(),
            runtime.clone(),
            Arc::clone(&data_owner_lock),
            None,
            None,
        )
        .await;
        #[cfg(test)]
        if let Some(hook) = invocation_hook.as_ref() {
            use super::message_host::DaemonDfsPublishPlanningAttemptOutcome as Outcome;
            let outcome = match &resident {
                Err(_) => Some(Outcome::Failed),
                Ok(_) => None,
            };
            if let Some(outcome) = outcome {
                hook(super::message_host::DaemonDfsPreDispatchTestPoint::PublishPlanningAttemptFinished { replan, outcome },
                    None, None).map_err(|error| error.to_string())?;
            }
        }
        let (peer_snapshot, preflight) = resident?;
        let planning_data_dir = data_dir.clone();
        let planning_cluster_paths = cluster_paths.clone();
        let planning_runtime = runtime.clone();
        let planning_data_owner_lock = Arc::clone(&data_owner_lock);
        #[cfg(test)]
        let planning_invocation_hook = invocation_hook.clone();
        #[cfg(test)]
        let planning_observed_admission = Arc::clone(&observed_admission);
        let file_system_id = lane.file_system_id.clone();
        let shard_id = lane.shard_id.clone();
        let attempt = sinomo_dfs::run_metadata_publish_lane_planning_with_admission(
            Arc::clone(&mutation_scheduler),
            lane.clone(),
            task_owner.as_ref(),
            move |_admission| {
                #[cfg(test)]
                {
                    *planning_observed_admission.lock().expect("actual planner admission observer") =
                        Some(Arc::downgrade(_admission));
                }
                // A cancelled async caller cannot release these owners while
                // the blocking planner is still capturing local durable work.
                let _data_owner_lock = Arc::clone(&planning_data_owner_lock);
                let authority = &preflight.authority;
                let generation = preflight.generation;
                if let Err(error) = daemon_dfs_require_retained_authority(authority, generation) {
                    return match error {
                        DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale) =>
                            Ok(sinomo_dfs::DfsMetadataPublishPlanningAttempt::Complete(Err(stale))),
                        DaemonDfsAuthorityPreExecutionError::Failed(error) => Err(error.to_string()),
                    };
                }
                let Some(projection) = authority.retained_complete_prefix_for_generation(generation) else {
                    let DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale) =
                        daemon_dfs_stale_authority(authority, generation)
                    else { unreachable!("retained-proof rejection is typed staleness") };
                    return Ok(sinomo_dfs::DfsMetadataPublishPlanningAttempt::Complete(Err(stale)));
                };
                let context = daemon_dfs_metadata_replica_context_from_authority_projection(
                    &projection,
                    &peer_snapshot.local_node_id,
                    &file_system_id,
                    &shard_id,
                )
                .map_err(|error| error.to_string())?
                .ok_or_else(|| format!(
                    "DFS metadata publish authority is missing filesystem {} shard {}",
                    file_system_id, shard_id.0,
                ))?;
                #[cfg(test)]
                if let Some(hook) = planning_invocation_hook.as_ref() {
                    hook(
                        super::message_host::DaemonDfsPreDispatchTestPoint::PublishPlanningAuthorityCaptured {
                            admission_held: Arc::downgrade(_admission).upgrade().is_some(),
                        },
                        None,
                        Some(&preflight),
                    ).map_err(|error| error.to_string())?;
                }
                // Cache lookup can observe a successor while the captured
                // context remains unchanged. Check this exact certificate on
                // both sides; stable-generation cache failures stay terminal.
                if let Err(error) = daemon_dfs_require_retained_authority(authority, generation) {
                    return match error {
                        DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale) =>
                            Ok(sinomo_dfs::DfsMetadataPublishPlanningAttempt::Complete(Err(stale))),
                        DaemonDfsAuthorityPreExecutionError::Failed(error) => Err(error.to_string()),
                    };
                }
                let shard = daemon_dfs_message_cache_exact_admission_handle_for_replica_context(
                    &planning_data_dir,
                    &planning_cluster_paths,
                    &peer_snapshot,
                    &context,
                    &planning_runtime,
                ).map_err(|error| error.to_string())?;
                if let Err(error) = daemon_dfs_require_retained_authority(authority, generation) {
                    return match error {
                        DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale) =>
                            Ok(sinomo_dfs::DfsMetadataPublishPlanningAttempt::Complete(Err(stale))),
                        DaemonDfsAuthorityPreExecutionError::Failed(error) => Err(error.to_string()),
                    };
                }
                let shard = shard.ok_or_else(|| format!(
                    "DFS metadata publish resident backend does not match retained authority for filesystem {} shard {}",
                    file_system_id, shard_id.0,
                ))?;
                let Some(mut backend) = shard.try_checkout().map_err(|error| error.to_string())? else {
                    return Ok(sinomo_dfs::DfsMetadataPublishPlanningAttempt::WaitForResidentShard(shard));
                };
                if let Err(error) = daemon_dfs_require_retained_authority(authority, generation) {
                    return match error {
                        DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale) =>
                            Ok(sinomo_dfs::DfsMetadataPublishPlanningAttempt::Complete(Err(stale))),
                        DaemonDfsAuthorityPreExecutionError::Failed(error) => Err(error.to_string()),
                    };
                }
                let execution_exclusions =
                    sinomo_core::cluster::read_cluster_state_without_kv_cached_shared(&planning_cluster_paths)
                        .map(|state| daemon_dfs_maintenance_execution_exclusions(&planning_cluster_paths, &state))
                        .unwrap_or_default();
                // A writer that holds the shard's journal fence refuses the
                // plan, and this attempt fails as before. That writer's
                // release asks for the lane again, so the release, not the
                // scheduler's retry timer, publishes what it refused.
                let shard_root = backend.shard_root().to_path_buf();
                let releases = crate::metadata_lock::metadata_write_release_generation(&shard_root);
                let plan = match sinomo_dfs::prepare_cluster_dfs_metadata_shard_publish_with_backend_and_authority(
                    &planning_data_dir,
                    &peer_snapshot.local_node_id,
                    peer_snapshot.peer_node_ids.clone(),
                    file_system_id.clone(),
                    shard_id.clone(),
                    Some(context.shard),
                    &mut backend,
                    &execution_exclusions,
                    replication_options,
                ) {
                    Err(sinomo_dfs::DfsError::Busy { path })
                        if std::path::Path::new(&path) == shard_root =>
                    {
                        request_lane_on_writer_release(
                            &planning_data_dir,
                            &planning_cluster_paths,
                            &planning_runtime,
                            DaemonDfsMutationLaneKey {
                                file_system_id: file_system_id.clone(),
                                shard_id: shard_id.clone(),
                            },
                            &shard_root,
                            releases,
                        );
                        return Err(sinomo_dfs::DfsError::Busy { path }.to_string());
                    }
                    plan => plan.map_err(|error| error.to_string())?,
                };
                Ok(sinomo_dfs::DfsMetadataPublishPlanningAttempt::Complete(Ok(plan)))
            },
        )
        .await;
        #[cfg(test)]
        if let Some(hook) = invocation_hook.as_ref() {
            let released = observed_admission
                .lock()
                .expect("actual planner admission observer")
                .as_ref()
                .is_some_and(|admission| admission.upgrade().is_none());
            hook(
                super::message_host::DaemonDfsPreDispatchTestPoint::ReplicaAdmissionReleased {
                    released,
                },
                None,
                None,
            )
            .map_err(|error| error.to_string())?;
        }
        #[cfg(test)]
        if let Some(hook) = invocation_hook.as_ref() {
            use super::message_host::DaemonDfsPublishPlanningAttemptOutcome as Outcome;
            let outcome = match &attempt {
                Err(_) => Outcome::Failed,
                Ok(Ok(_)) => Outcome::Complete,
                Ok(Err(_)) => Outcome::AuthorityStale,
            };
            hook(super::message_host::DaemonDfsPreDispatchTestPoint::PublishPlanningAttemptFinished { replan, outcome },
                None, None).map_err(|error| error.to_string())?;
        }
        let attempt = attempt?;
        // The helper has dropped exact-shard admission and any checked-out
        // backend before returning this typed pre-effect outcome.
        match attempt {
            Ok(plan) => return Ok(plan),
            Err(stale) if replan < 2 => {
                daemon_dfs_record_authority_replan(
                    &data_dir,
                    "publish-planning",
                    replan + 1,
                    stale,
                )
                .map_err(|error| error.to_string())?;
                #[cfg(test)]
                if let Some(hook) = invocation_hook.as_ref() {
                    hook(
                        super::message_host::DaemonDfsPreDispatchTestPoint::BeforeAuthorityRefresh {
                            owner: "publish-planning", replan: replan + 1,
                        },
                        None,
                        None,
                    ).map_err(|error| error.to_string())?;
                }
            }
            Err(stale) => return Err(stale.into_dfs_error().to_string()),
        }
    }
    unreachable!("bounded publication planning always returns")
}

/// Ask for `lane`'s publication again once the writer in this process that
/// holds the shard's journal fence at `root` releases it after `since`, the
/// release generation read before the refused attempt. The wait holds no
/// admission or owner and ends with the host's stop. A writer in another
/// process has no release edge here; the scheduler's retry covers it.
fn request_lane_on_writer_release(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    runtime: &tokio::runtime::Handle,
    lane: DaemonDfsMutationLaneKey,
    root: &std::path::Path,
    since: u64,
) {
    let Some(released) = crate::metadata_lock::metadata_write_release_after(root, since) else {
        return;
    };
    let Ok(stopping) = dfs_runtime_host(data_dir).map(|host| host.shutting_down.clone()) else {
        return;
    };
    let (data_dir, cluster_paths, publish_runtime) =
        (data_dir.clone(), cluster_paths.clone(), runtime.clone());
    let owner_data_dir = data_dir.clone();
    let task = runtime.spawn(async move {
        // A release the node's stop brings asks for nothing.
        tokio::select! {
            () = released => {}
            () = stopping.cancelled() => return,
        }
        schedule_daemon_dfs_metadata_publish_lane_on_runtime(
            data_dir,
            cluster_paths,
            &publish_runtime,
            None,
            lane,
        );
    });
    own_dfs_publish_task(&owner_data_dir, Some(task));
}

pub(super) async fn ensure_daemon_dfs_metadata_publish_resident_generation(
    mutation_scheduler: Arc<DaemonDfsMutationScheduler>,
    data_dir: SinomoDataDir,
    cluster_paths: ClusterPaths,
    lane: DaemonDfsMutationLaneKey,
    runtime: tokio::runtime::Handle,
    data_owner_lock: Arc<DaemonDataOwnerLock>,
) -> Result<DaemonDfsMessagePeerSnapshot, String> {
    // A background publish has no caller and no deadline: its authority reads
    // wait for the projection's own event.
    let deadline = None::<tokio::time::Instant>;
    let owner_snapshot =
        read_daemon_dfs_replica_owner_snapshot_before(&cluster_paths, &runtime, deadline)
            .await
            .map_err(|error| error.to_string())?;
    ensure_daemon_dfs_metadata_publish_resident_generation_before_deadline(
        mutation_scheduler,
        data_dir,
        cluster_paths,
        lane,
        runtime,
        data_owner_lock,
        deadline,
        owner_snapshot,
    )
    .await
    .map(|(peer, _)| peer)
}

async fn ensure_daemon_dfs_metadata_publish_resident_generation_before_deadline(
    mutation_scheduler: Arc<DaemonDfsMutationScheduler>,
    data_dir: SinomoDataDir,
    cluster_paths: ClusterPaths,
    lane: DaemonDfsMutationLaneKey,
    runtime: tokio::runtime::Handle,
    data_owner_lock: Arc<DaemonDataOwnerLock>,
    deadline: Option<tokio::time::Instant>,
    owner_snapshot: Option<DaemonDfsMessagePeerSnapshot>,
) -> Result<
    (
        DaemonDfsMessagePeerSnapshot,
        DaemonDfsMetadataAuthorityPreflight,
    ),
    String,
> {
    let peer_snapshot = match owner_snapshot {
        Some(snapshot) => snapshot,
        None => read_daemon_dfs_message_peer_snapshot_before(&cluster_paths, &runtime, deadline)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "DFS metadata publish lacks a cluster peer snapshot".to_string())?,
    };
    let task_owner = registered_dfs_runtime_host(&data_dir)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| {
            "DFS metadata resident initialization lacks its live task owner".to_string()
        })?;
    for replan in 0..=2 {
        let authority = daemon_dfs_metadata_authority_generation_for_identity(
            &cluster_paths,
            &peer_snapshot.cluster_id,
            &peer_snapshot.local_node_id,
            Some(&runtime),
        )
        .map_err(|error| error.to_string())?;
        let metadata_authority_preflight =
            warm_daemon_dfs_metadata_authority_before_deadline(authority, deadline)
                .await
                .map_err(|error| {
                    format!("DFS metadata publish authority preflight failed: {error}")
                })?;
        // A cache another request holds for a moment is not a stale
        // generation: wait for it on a blocking worker, so only a generation
        // that really moved takes the refresh below, which yields to
        // foreground work and leaves this publish for a later retry.
        let current = {
            let data_dir = data_dir.clone();
            let cluster_paths = cluster_paths.clone();
            let peer_snapshot = peer_snapshot.clone();
            let lane = lane.clone();
            let runtime = runtime.clone();
            crate::runtime_publish::run_owned_dfs_blocking(&task_owner, move || {
                daemon_dfs_message_cache_exact_admission_is_current_waiting(
                    &data_dir,
                    &cluster_paths,
                    &peer_snapshot,
                    &lane,
                    &runtime,
                )
            })
            .await
            .map_err(|error| format!("DFS metadata publish currency check failed: {error}"))?
            .map_err(|error| error.to_string())?
        };
        if current {
            return Ok((peer_snapshot, metadata_authority_preflight));
        }

        // Authority can advance while global admission waits. Only a typed
        // retained-proof rejection before any publication replans this owner.
        #[cfg(test)]
        if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(&data_dir) {
            hook(super::message_host::DaemonDfsPreDispatchTestPoint::PublishGenerationAdmissionRequested { owner: "lane", caller_task: tokio::task::try_id() }, None, Some(&metadata_authority_preflight)).map_err(|error|error.to_string())?;
        }
        let admission =
            match admit_daemon_dfs_background_generation_refresh(&mutation_scheduler).await {
                Ok(admission) => admission,
                Err(refusal) => {
                    let message = refusal.message();
                    if let DaemonDfsGenerationRefreshRefusal::Yielded { releases } = refusal {
                        request_daemon_dfs_lane_publish_after_foreground_work(
                            &task_owner,
                            releases,
                            data_dir.clone(),
                            cluster_paths.clone(),
                            runtime.clone(),
                            lane.clone(),
                        );
                    }
                    return Err(message);
                }
            };
        let initialize_data_dir = data_dir.clone();
        let initialize_cluster_paths = cluster_paths.clone();
        let initialize_peer_snapshot = peer_snapshot.clone();
        let initialize_lane = lane.clone();
        let initialize_runtime = runtime.clone();
        let initialize_owner = Arc::clone(&data_owner_lock);
        let initialize_preflight = DaemonDfsMetadataAuthorityPreflight {
            authority: Arc::clone(&metadata_authority_preflight.authority),
            generation: metadata_authority_preflight.generation,
        };
        #[cfg(test)]
        let caller_task = tokio::task::try_id();
        let initialized = crate::runtime_publish::run_owned_dfs_blocking(&task_owner, move || {
            let _admission = admission;
            let _data_owner_lock = initialize_owner;
            #[cfg(test)]
            if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(&initialize_data_dir) {
                hook(super::message_host::DaemonDfsPreDispatchTestPoint::PublishGenerationWorkerStarted {
                    owner: "lane", caller_task, global_admission: _admission.is_global(), data_owner_token: Arc::as_ptr(&_data_owner_lock) as usize,
                }, None, Some(&initialize_preflight))?;
            }
            let resident = try_daemon_dfs_resident_metadata_backend_after_preflight(
                &initialize_data_dir,
                &initialize_cluster_paths,
                &initialize_peer_snapshot,
                &initialize_preflight,
                &initialize_runtime,
            )?
            .ok_or_else(|| sinomo_dfs::DfsError::Metadata {
                message: format!(
                    "DFS metadata publish has no resident backend for filesystem {} shard {}",
                    initialize_lane.file_system_id, initialize_lane.shard_id.0
                ),
            })?;
            resident
                .scope_shard(&initialize_lane.file_system_id, &initialize_lane.shard_id)
                .map(|_| ())
                .map_err(DaemonDfsAuthorityPreExecutionError::from)
        })
        .await
        .map_err(|error| format!("DFS metadata resident initialization task failed: {error}"))?;
        match initialized {
            Ok(()) => return Ok((peer_snapshot, metadata_authority_preflight)),
            Err(DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale))
                if replan < 2 =>
            {
                daemon_dfs_record_authority_replan(&data_dir, "publish", replan + 1, stale)
                    .map_err(|error| error.to_string())?;
            }
            Err(error) => return Err(error.into_dfs_error().to_string()),
        }
    }
    unreachable!("bounded resident publication preflight always returns")
}

pub(super) fn schedule_daemon_dfs_metadata_publish_discovery_on_runtime(
    data_dir: SinomoDataDir,
    cluster_paths: ClusterPaths,
    runtime: &tokio::runtime::Handle,
    traceparent: Option<String>,
) -> DfsMetadataPublishScheduleStart {
    let scheduler = match daemon_dfs_metadata_publish_discovery_scheduler(&data_dir) {
        Ok(scheduler) => scheduler,
        Err(error) => {
            tracing::warn!("sinomo daemon DFS metadata discovery could not be scheduled: {error}");
            return DfsMetadataPublishScheduleStart::AlreadyRunning;
        }
    };
    let owner_data_dir = data_dir.clone();
    let publish_data_dir = data_dir;
    let publish_cluster_paths = cluster_paths;
    let publish_runtime = runtime.clone();
    let report_traceparent = traceparent.clone();
    let error_traceparent = traceparent;
    let (start, task) = crate::schedule_dfs_metadata_publish_async_on_runtime_owned(
        scheduler,
        runtime.clone(),
        daemon_dfs_metadata_publish_discovery_schedule_options(),
        move || {
            let data_dir = publish_data_dir.clone();
            let cluster_paths = publish_cluster_paths.clone();
            let runtime = publish_runtime.clone();
            async move {
                let discovered = daemon_dfs_metadata_publish_discovery_lanes_boxed_async(
                    &data_dir,
                    &cluster_paths,
                    &runtime,
                )
                .await;
                #[cfg(test)]
                record_daemon_dfs_metadata_publish_discovery_attempt(
                    &data_dir.root(),
                    discovered.is_ok(),
                );
                let lanes = discovered?;
                for lane in lanes {
                    schedule_daemon_dfs_metadata_publish_lane_on_runtime(
                        data_dir.clone(),
                        cluster_paths.clone(),
                        &runtime,
                        None,
                        lane,
                    );
                }
                Ok(DfsMetadataJournalReplicationReport {
                    outcomes: Vec::new(),
                })
            }
        },
        move |report| {
            daemon_dfs_perf_trace_with_traceparent(
                report_traceparent.as_deref(),
                format_args!(
                    "dfs-metadata-publish-discovery-complete outcomes={}",
                    report.outcomes.len()
                ),
            );
        },
        move |error| {
            daemon_dfs_perf_trace_with_traceparent(
                error_traceparent.as_deref(),
                format_args!("dfs-metadata-publish-discovery-failed error={error}"),
            );
            tracing::warn!("sinomo daemon DFS metadata lane discovery failed: {error}");
        },
    );
    own_dfs_publish_task(&owner_data_dir, task);
    start
}

/// Re-dirty only publisher lanes that are currently retained by durable
/// backlog/failure state for this data root. Connectivity owns the route
/// generation and calls this edge when its semantic projection changes; no
/// DFS-wide scan or steady-state timer is involved.
pub(crate) fn notify_daemon_dfs_metadata_publish_route_generation_on_runtime(
    paths: &DaemonPaths,
    runtime: &tokio::runtime::Handle,
) -> Result<usize, DaemonError> {
    let data_dir = SinomoDataDir::new(daemon_data_dir(paths)?);
    let data_root = data_dir.root();
    let lanes = DAEMON_DFS_METADATA_PUBLISH_SCHEDULERS
        .get_or_init(|| DfsMetadataSchedulerRegistry::new("DFS metadata publish scheduler"))
        .live_keys()?
        .into_iter()
        .filter(|key| key.data_root == data_root)
        .map(|key| DaemonDfsMutationLaneKey {
            file_system_id: key.file_system_id,
            shard_id: key.shard_id,
        })
        .collect::<Vec<_>>();
    let cluster_paths = ClusterPaths::new(&data_dir);
    for lane in &lanes {
        schedule_daemon_dfs_metadata_publish_lane_on_runtime(
            data_dir.clone(),
            cluster_paths.clone(),
            runtime,
            None,
            lane.clone(),
        );
    }
    Ok(lanes.len())
}

pub(super) fn schedule_daemon_dfs_metadata_publish_lane_on_runtime(
    data_dir: SinomoDataDir,
    cluster_paths: ClusterPaths,
    runtime: &tokio::runtime::Handle,
    traceparent: Option<String>,
    lane: DaemonDfsMutationLaneKey,
) -> DfsMetadataPublishScheduleStart {
    let scheduler = match daemon_dfs_metadata_publish_lane_scheduler(
        &data_dir,
        &lane.file_system_id,
        &lane.shard_id,
    ) {
        Ok(scheduler) => scheduler,
        Err(error) => {
            tracing::warn!(
                file_system_id = %lane.file_system_id,
                shard_id = %lane.shard_id.0,
                "sinomo daemon DFS metadata lane could not be scheduled: {error}"
            );
            return DfsMetadataPublishScheduleStart::AlreadyRunning;
        }
    };
    let Some(data_owner_lock) =
        DaemonDfsControlPlaneKvClient::discover_data_owner_lock(&cluster_paths)
    else {
        tracing::warn!(
            file_system_id = %lane.file_system_id,
            shard_id = %lane.shard_id.0,
            "sinomo daemon DFS metadata lane lacks the live data-owner capability"
        );
        return DfsMetadataPublishScheduleStart::AlreadyRunning;
    };
    #[cfg(test)]
    record_daemon_dfs_metadata_publish_lane_request(&data_dir, &lane);
    let mutation_scheduler = match daemon_dfs_mutation_scheduler(&data_dir) {
        Ok(scheduler) => scheduler,
        Err(error) => {
            tracing::warn!(
                file_system_id = %lane.file_system_id,
                shard_id = %lane.shard_id.0,
                "sinomo daemon DFS metadata lane lacks mutation admission: {error}"
            );
            return DfsMetadataPublishScheduleStart::AlreadyRunning;
        }
    };
    let (_peer_transport, async_peer_transport) =
        daemon_dfs_peer_transports_on_runtime(&data_dir, runtime);
    // A lane publishes after admission ends, on its own behalf: its batches
    // and snapshot installs ask no replica's maintenance to give way.
    let async_peer_transport: Arc<dyn sinomo_dfs::AsyncDfsPeerTransport> = Arc::new(
        crate::node_transport::DfsMaintenancePeerTransport(async_peer_transport),
    );
    let owner_data_dir = data_dir.clone();
    let publish_data_dir = data_dir;
    let publish_cluster_paths = cluster_paths;
    let publish_file_system_id = lane.file_system_id.clone();
    let publish_shard_id = lane.shard_id.clone();
    let publish_runtime = runtime.clone();
    let report_lane = lane.clone();
    let error_lane = lane;
    let report_traceparent = traceparent.clone();
    let error_traceparent = traceparent;
    let (start, task) = crate::schedule_dfs_metadata_publish_async_on_runtime_owned(
        scheduler,
        runtime.clone(),
        daemon_dfs_metadata_publish_schedule_options(),
        move || {
            let data_dir = publish_data_dir.clone();
            let cluster_paths = publish_cluster_paths.clone();
            let file_system_id = publish_file_system_id.clone();
            let shard_id = publish_shard_id.clone();
            let async_peer_transport = Arc::clone(&async_peer_transport);
            let runtime = publish_runtime.clone();
            let data_owner_lock = Arc::clone(&data_owner_lock);
            let mutation_scheduler = Arc::clone(&mutation_scheduler);
            let lane = DaemonDfsMutationLaneKey {
                file_system_id: file_system_id.clone(),
                shard_id: shard_id.clone(),
            };
            async move {
                let task_owner = registered_dfs_runtime_host(&data_dir)
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| {
                        "DFS metadata publish execution has no registered runtime task owner"
                            .to_string()
                    })?;
                let replication_options = daemon_dfs_metadata_lane_replication_options();
                let plan = prepare_daemon_dfs_metadata_publish_with_replanning(
                    mutation_scheduler,
                    data_dir,
                    cluster_paths,
                    lane,
                    runtime.clone(),
                    Arc::clone(&data_owner_lock),
                    replication_options,
                    #[cfg(test)]
                    None,
                )
                .await?;
                let Some(plan) = plan else {
                    return Ok(DfsMetadataJournalReplicationReport {
                        outcomes: Vec::new(),
                    });
                };

                // Keep the daemon's data-owner capability alive while the
                // immutable plan is in flight, without occupying mutation
                // admission for its potentially multi-second network budget.
                // The outer blocking closure retains that capability even if
                // the scheduler future is cancelled during runtime shutdown.
                sinomo_dfs::run_metadata_publish_blocking_execution(
                    runtime,
                    task_owner.as_ref(),
                    data_owner_lock,
                    async move {
                        sinomo_dfs::execute_prepared_cluster_dfs_metadata_publish_with_async_peer_transport(
                            plan,
                            async_peer_transport,
                            replication_options,
                        )
                        .await
                        .map_err(|error| error.to_string())
                    },
                )
                .await
            }
        },
        move |report| {
            daemon_dfs_perf_trace_with_traceparent(
                report_traceparent.as_deref(),
                format_args!(
                    "dfs-metadata-publish-complete filesystem={} shard={} outcomes={}",
                    report_lane.file_system_id,
                    report_lane.shard_id.0,
                    report.outcomes.len()
                ),
            );
            log_dfs_metadata_replication_report(report);
        },
        move |error| {
            daemon_dfs_perf_trace_with_traceparent(
                error_traceparent.as_deref(),
                format_args!(
                    "dfs-metadata-publish-failed filesystem={} shard={} error={error}",
                    error_lane.file_system_id, error_lane.shard_id.0
                ),
            );
            tracing::warn!(
                file_system_id = %error_lane.file_system_id,
                shard_id = %error_lane.shard_id.0,
                "sinomo daemon DFS scheduled metadata publish failed: {error}"
            );
        },
    );
    own_dfs_publish_task(&owner_data_dir, task);
    start
}

pub(super) async fn run_daemon_dfs_smoke_async(
    paths: &DaemonPaths,
    runtime: &tokio::runtime::Handle,
) -> Result<sinomo_dfs::DfsSmokeReport, DaemonError> {
    let data_owner_lock = require_daemon_dfs_data_owner_lock(paths)?;
    let data_dir = daemon_data_dir(paths)?;
    let data_dir = SinomoDataDir::new(data_dir);
    let cluster_paths = ClusterPaths::new(&data_dir);
    let metadata_authority_preflight = if cluster_paths.state.exists() {
        let Some(peer_snapshot) = read_daemon_dfs_message_peer_snapshot(&cluster_paths)? else {
            return Err(DaemonError::ClusterOrphan);
        };
        // The smoke waits for the local authority's publication; the
        // operator's request owns any bound on it, and its cancellation ends
        // the wait.
        Some(
            warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
                &cluster_paths,
                &peer_snapshot,
                runtime,
                None,
                #[cfg(test)]
                None,
            )
            .await?,
        )
    } else {
        None
    };
    let smoke_guard = DaemonDfsSmokeInFlightGuard::acquire()?;
    let runtime = runtime.clone();
    let smoke_task = tokio::task::spawn_blocking(move || {
        let _data_owner_lock = data_owner_lock;
        let _smoke_guard = smoke_guard;
        // Keep the warmed generation alive while the synchronous smoke client
        // borrows it from the weak process registry.
        let _metadata_authority_preflight = metadata_authority_preflight;
        let (peer_transport, _) = daemon_dfs_peer_transports_on_runtime(&data_dir, &runtime);
        sinomo_dfs::run_default_cluster_dfs_smoke_with_peer_transport(
            &data_dir,
            &cluster_paths,
            peer_transport,
            daemon_dfs_smoke_options(),
        )
    });
    let Some(report) = tokio::time::timeout(DAEMON_DFS_SMOKE_TIMEOUT, smoke_task)
        .await
        .map_err(|_| DaemonError::Network {
            address: "DFS smoke".to_string(),
            detail: format!(
                "DFS smoke did not finish within {}ms",
                DAEMON_DFS_SMOKE_TIMEOUT.as_millis()
            ),
        })?
        .map_err(|source| DaemonError::Network {
            address: "DFS smoke".to_string(),
            detail: format!("DFS smoke task failed: {source}"),
        })??
    else {
        return Err(DaemonError::ClusterOrphan);
    };
    Ok(report)
}

#[cfg(test)]
mod generation_admission_tests {
    use super::*;

    #[tokio::test]
    async fn preempted_source_refresh_rejoins_after_the_foreground_request() {
        use std::future::{Future, poll_fn};
        use std::task::Poll;

        let scheduler = Arc::new(DaemonDfsMutationScheduler::new());
        let global = DfsMessageExecutionScope::GlobalExclusive;
        let held = scheduler.admit(&global).await.unwrap();
        let deadline = tokio::time::Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
        let mut refresh = Box::pin(admit_idle_generation_refresh(&scheduler, Some(deadline)));
        assert!(poll_fn(|cx| Poll::Ready(refresh.as_mut().poll(cx))).await.is_pending());
        let mut foreground = Box::pin(admit_daemon_dfs_foreground_message(&scheduler, &global));
        assert!(poll_fn(|cx| Poll::Ready(foreground.as_mut().poll(cx))).await.is_pending());
        assert!(poll_fn(|cx| Poll::Ready(refresh.as_mut().poll(cx))).await.is_pending());
        drop(held);
        let first = tokio::time::timeout_at(deadline, foreground).await.unwrap().unwrap();
        drop(first);
        assert!(refresh.await.is_ok());
    }
}

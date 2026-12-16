use super::*;

use crate::inline_preparation::{InlineWrite, StoredContent};

mod stage_answer;
mod write_continuation;

fn open_daemon_native_content_store(
    data_dir: &SinomoDataDir,
) -> Result<LocalContentStore, crate::DfsError> {
    crate::runtime_host::open_dfs_runtime_content_store(data_dir).map_err(|error| match error {
        DfsRuntimeError::StoragePreparationPending {
            root,
            processed_records,
        } => crate::DfsError::StoragePreparationPending {
            root,
            processed_records,
        },
        error => crate::DfsError::Metadata {
            message: error.to_string(),
        },
    })
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DaemonDfsPublishPlanningAttemptOutcome {
    Complete,
    AuthorityStale,
    Failed,
    Deadline,
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DaemonDfsPreDispatchTestPoint<'a> {
    ContentStoreCacheAccess,
    #[cfg(test)]
    PlacementRecoveryOwnerAcquired,
    #[cfg(test)]
    PlacementPermitQuorum {
        releasing: bool,
    },
    #[cfg(test)]
    PlacementPermitRetry,
    /// A repair receipt found its placement permit held and ended its
    /// attempt as one awaiting authority.
    #[cfg(test)]
    ReceiptPermitHeld,
    #[cfg(test)]
    LocalPlacementAuthorityAcquired {
        job_id: &'a str,
        path: &'a str,
        namespace_shards: Option<&'a [crate::DfsMetadataShardConfig]>,
    },
    #[cfg(test)]
    BeforeLocalPlacementIntentPublication {
        job_id: &'a str,
        intent_id: &'a str,
        owner_epoch: u64,
    },
    #[cfg(test)]
    BeforeMetadataEffectPrepare {
        payload: &'a crate::DfsPreparedOperationPayload,
    },
    #[cfg(test)]
    BeforeReservedSourceRead {
        job_id: &'a str,
    },
    /// A served file sync handed its request back to wait for the repair
    /// executor's progress, with its lanes and admission released.
    #[cfg(test)]
    AwaitRepairProgress {
        object_id: &'a crate::DfsObjectId,
        version: &'a crate::DfsVersion,
    },
    ExactLaneCacheAccess,
    #[cfg(test)]
    ServedCommand,
    #[cfg(test)]
    BeforeInlineGenesisCheck,
    #[cfg(test)]
    BeforeInlineContentPersistence,
    #[cfg(test)]
    AfterInlineContentPersistence,
    #[cfg(test)]
    InlineWriteClaimPending,
    BeforePreflightFence,
    AfterPreflightFence,
    PublishPlanningAuthorityCaptured {
        /// Whether this exact planner callback still owns its actual admission.
        admission_held: bool,
    },
    BeforeResidentPreflight,
    /// Negative-only local activation cut after observing completed authority.
    BeforeCompletedPrimaryRebind {
        shard_id: &'a crate::DfsMetadataShardId,
    },
    BeforeReplicaContextComparison,
    BeforeResidentBackendOpen,
    /// Actual publisher cache-generation task boundaries; observers supply no owner.
    PublishGenerationAdmissionRequested {
        owner: &'static str,
        caller_task: Option<tokio::task::Id>,
    },
    PublishGenerationWorkerStarted {
        owner: &'static str,
        caller_task: Option<tokio::task::Id>,
        global_admission: bool,
        data_owner_token: usize,
    },
    /// Whether the captured actual runtime admission owner has been dropped.
    ReplicaAdmissionReleased {
        released: bool,
    },
    /// Entry into the original bounded outer publication attempt.
    PublishPlanningAttemptStarted {
        replan: usize,
    },
    /// Typed result of that actual attempt, before error propagation.
    PublishPlanningAttemptFinished {
        replan: usize,
        outcome: DaemonDfsPublishPlanningAttemptOutcome,
    },
    BeforeAuthorityRefresh {
        owner: &'static str,
        replan: usize,
    },
    /// Negative control before the common transfer claim; facts are copied
    /// from the actual command and current native owner, never test flags.
    BeforeReplicaTransferClaim {
        kind: sinomo_api::dfs::maintenance::DfsRepairTransferKind,
        background_repair: bool,
        intent_id_digest: [u8; 32],
        target_id_digest: [u8; 32],
        request_id_digest: [u8; 32],
    },
    BeforeExecute {
        /// Presence of the original owned runtime admission at execution entry.
        admission_held: bool,
    },
    AfterExecute,
    #[cfg(test)]
    AfterMessageResponse {
        response: &'a crate::DfsMessageResponse,
    },
    /// Facts from a Running copy job reloaded at its durable step boundary.
    BeforeContentCopyStep {
        job_id_digest: [u8; 32],
        source_reference_selected: bool,
        source_reference_applied: bool,
    },
    /// Read-only facts from the actual Main report and its queue capture.
    AfterReport {
        committed_work: DfsMessageCommittedWork,
        succeeded: bool,
    },
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) type DaemonDfsPreDispatchTestHook = dyn for<'a> Fn(
        DaemonDfsPreDispatchTestPoint<'a>,
        Option<&DfsMessageCommand>,
        Option<&DaemonDfsMetadataAuthorityPreflight>,
    ) -> Result<(), sinomo_dfs::DfsError>
    + Send
    + Sync;

#[cfg(any(test, feature = "test-support"))]
static DAEMON_DFS_PRE_DISPATCH_TEST_HOOKS: std::sync::OnceLock<
    Mutex<BTreeMap<PathBuf, Arc<DaemonDfsPreDispatchTestHook>>>,
> = std::sync::OnceLock::new();

#[cfg(any(test, feature = "test-support"))]
pub(crate) struct DaemonDfsPreDispatchTestHookGuard {
    root: PathBuf,
}

#[cfg(any(test, feature = "test-support"))]
impl Drop for DaemonDfsPreDispatchTestHookGuard {
    fn drop(&mut self) {
        if let Some(hooks) = DAEMON_DFS_PRE_DISPATCH_TEST_HOOKS.get() {
            hooks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&self.root);
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn install_daemon_dfs_pre_dispatch_test_hook(
    data_dir: &SinomoDataDir,
    hook: Arc<DaemonDfsPreDispatchTestHook>,
) -> DaemonDfsPreDispatchTestHookGuard {
    let root = data_dir.root();
    let mut hooks = DAEMON_DFS_PRE_DISPATCH_TEST_HOOKS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    assert!(
        !hooks.contains_key(&root),
        "pre-dispatch test hook already installed for root"
    );
    hooks.insert(root.clone(), hook);
    DaemonDfsPreDispatchTestHookGuard { root }
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn daemon_dfs_pre_dispatch_test_hook(
    data_dir: &SinomoDataDir,
) -> Option<Arc<DaemonDfsPreDispatchTestHook>> {
    DAEMON_DFS_PRE_DISPATCH_TEST_HOOKS.get().and_then(|hooks| {
        hooks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&data_dir.root())
            .cloned()
    })
}

pub(crate) fn daemon_dfs_message_service_cache() -> &'static sinomo_dfs::DfsRuntimeMessageCache {
    sinomo_dfs::dfs_runtime_message_cache()
}

/// Borrow only an already-published resident metadata generation for status.
/// A busy cache, missing hydration, or observed authority rollover is an
/// explicit unavailable result: this read-only path must never wait for or
/// initiate the mutation lane's cold-open work.
pub(crate) fn daemon_dfs_bounded_status_resident(
    data_dir: &SinomoDataDir,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
) -> Result<ResidentLocalShardedMetadataBackend, sinomo_dfs::DfsError> {
    let slot = daemon_dfs_message_service_cache()
        .try_existing_root(&data_dir.root())?
        .ok_or_else(|| sinomo_dfs::DfsError::Network {
            message: "bounded DFS status unavailable because no resident metadata generation has been published".into(),
        })?;
    let cache = match slot.try_lock() {
        Ok(cache) => cache,
        Err(std::sync::TryLockError::WouldBlock) => {
            tracing::trace!(target: "sinomo.dfs.cache_diagnostic",
                data_root = %data_dir.root().display(), branch = "root-entry",
                "bounded status cache busy");
            return Err(sinomo_dfs::DfsError::Network {
                message: "bounded DFS status unavailable while the resident generation cache is being updated"
                    .to_string(),
            });
        }
        Err(std::sync::TryLockError::Poisoned(_)) => {
            return Err(daemon_dfs_cache_lock_error());
        }
    };
    let entry = cache.as_ref().ok_or_else(|| {
        sinomo_dfs::DfsError::Network {
            message:
                "bounded DFS status unavailable because no resident metadata generation has been published"
                    .to_string(),
        }
    })?;
    entry.bounded_status_resident(peer_snapshot)
}

pub(crate) fn resident_dfs_observe_metrics(
    data_dir: &SinomoDataDir,
) -> Result<Vec<sinomo_api::observe::ObserveMetricRecord>, String> {
    let (resident, local_node_id) = {
        let slot = daemon_dfs_message_service_cache()
            .try_existing_root(&data_dir.root())
            .map_err(|error| format!("resident DFS metric exporter cache is busy: {error}"))?
            .ok_or_else(|| {
                "resident DFS metric exporter has no published metadata generation".to_string()
            })?;
        let cache = slot
            .try_lock()
            .map_err(|error| format!("resident DFS metric exporter cache is busy: {error}"))?;
        let entry = cache.as_ref().ok_or_else(|| {
            "resident DFS metric exporter has no published metadata generation".to_string()
        })?;
        let resident = entry
            .bounded_status_resident_current()
            .map_err(|error| format!("resident DFS metric exporter is unavailable: {error}"))?;
        (resident, entry.signature.local_node_id.clone())
    };
    let snapshot = resident
        .bounded_status_snapshot()
        .map_err(|error| format!("resident DFS metric snapshot is unavailable: {error}"))?;
    let status =
        sinomo_dfs::project_dfs_status_from_resident_snapshot(Some(&local_node_id), snapshot);
    Ok(crate::dfs_status_observe_metrics(status))
}

#[cfg(test)]
pub(crate) fn record_daemon_dfs_test_message_service_lane_open(data_dir: &SinomoDataDir) {
    let mut opens = DAEMON_DFS_TEST_MESSAGE_SERVICE_LANE_OPENS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .expect("test message service lane open counts");
    *opens.entry(data_dir.root()).or_default() += 1;
}

#[cfg(test)]
pub(crate) fn daemon_dfs_test_message_service_lane_open_count(data_dir: &SinomoDataDir) -> usize {
    DAEMON_DFS_TEST_MESSAGE_SERVICE_LANE_OPENS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .expect("test message service lane open counts")
        .get(&data_dir.root())
        .copied()
        .unwrap_or_default()
}

#[cfg(test)]
pub(crate) fn record_daemon_dfs_test_authoritative_exact_set_call(cluster_paths: &ClusterPaths) {
    let mut calls = DAEMON_DFS_TEST_AUTHORITATIVE_EXACT_SET_CALLS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .expect("test authoritative exact-set call counts");
    *calls.entry(cluster_paths.root.clone()).or_default() += 1;
}

#[cfg(test)]
pub(crate) fn take_daemon_dfs_test_authoritative_exact_set_call_count(
    cluster_paths: &ClusterPaths,
) -> usize {
    DAEMON_DFS_TEST_AUTHORITATIVE_EXACT_SET_CALLS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .expect("test authoritative exact-set call counts")
        .remove(&cluster_paths.root)
        .unwrap_or_default()
}

#[cfg(test)]
pub(crate) fn record_daemon_dfs_test_authoritative_prefix_call(cluster_paths: &ClusterPaths) {
    let mut calls = DAEMON_DFS_TEST_AUTHORITATIVE_PREFIX_CALLS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .expect("test authoritative prefix call counts");
    *calls.entry(cluster_paths.root.clone()).or_default() += 1;
}

#[cfg(test)]
pub(crate) fn take_daemon_dfs_test_authoritative_prefix_call_count(
    cluster_paths: &ClusterPaths,
) -> usize {
    DAEMON_DFS_TEST_AUTHORITATIVE_PREFIX_CALLS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .expect("test authoritative prefix call counts")
        .remove(&cluster_paths.root)
        .unwrap_or_default()
}

pub(crate) fn evict_daemon_dfs_message_service_cache(
    data_dir: &SinomoDataDir,
) -> Result<bool, DaemonError> {
    let cache_key = data_dir.root();
    let removed = daemon_dfs_message_service_cache()
        .evict(&cache_key)
        .map_err(|_| DaemonError::Network {
            address: "DFS message service cache".to_string(),
            detail: "DFS message service cache is poisoned".to_string(),
        })?;
    if removed {
        tracing::info!(
            data_root = %cache_key.display(),
            "released daemon DFS message service before mandatory lifecycle work"
        );
    }
    Ok(removed)
}

#[cfg(test)]
pub(crate) fn take_daemon_dfs_message_mutation_service_for_maintenance(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    cluster_state: &sinomo_core::ClusterBootstrapState,
    runtime: &tokio::runtime::Handle,
    metadata_authority_preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
) -> Result<DaemonDfsMaintenanceServiceLane, sinomo_dfs::DfsError> {
    try_take_daemon_dfs_message_mutation_service_for_maintenance(
        data_dir,
        cluster_paths,
        cluster_state,
        runtime,
        metadata_authority_preflight,
    )
    .map_err(DaemonDfsAuthorityPreExecutionError::into_dfs_error)
}

pub(super) fn try_take_daemon_dfs_message_mutation_service_for_maintenance(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    cluster_state: &sinomo_core::ClusterBootstrapState,
    runtime: &tokio::runtime::Handle,
    metadata_authority_preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
) -> Result<DaemonDfsMaintenanceServiceLane, DaemonDfsAuthorityPreExecutionError> {
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::BeforeResidentPreflight,
            None,
            metadata_authority_preflight,
        )?;
    }
    // Route discovery uses the same mounted owner's existing membership and
    // service projections as ordinary message admission. A fresh generic
    // configuration client would download the service catalog on every tick.
    // Publication still validates the retained authority generation below.
    let peer_snapshot = read_daemon_dfs_message_peer_snapshot(cluster_paths)?
        .filter(|snapshot| {
            snapshot.cluster_id == cluster_state.cluster_id
                && snapshot.local_node_id == cluster_state.local_node_id
        })
        .ok_or_else(|| sinomo_dfs::DfsError::Network {
            message: "DFS maintenance has no matching native peer projection".into(),
        })?;
    let peer_node_ids = peer_snapshot.peer_node_ids;
    let metadata_authority_generation = match metadata_authority_preflight {
        Some(preflight) => {
            daemon_dfs_require_retained_authority(&preflight.authority, preflight.generation)?;
            Arc::clone(&preflight.authority)
        }
        None => daemon_dfs_metadata_authority_generation_for_identity(
            cluster_paths,
            &cluster_state.cluster_id,
            &cluster_state.local_node_id,
            Some(runtime),
        )?,
    };
    let (authority_generation, storage_generation) =
        metadata_authority_generation.lifecycle_generations()?;
    if let Some(preflight) = metadata_authority_preflight {
        daemon_dfs_require_retained_authority(
            &metadata_authority_generation,
            preflight.generation,
        )?;
    }
    let signature = DaemonDfsMessageServiceSignature {
        cluster_id: cluster_state.cluster_id.clone(),
        local_node_id: cluster_state.local_node_id.clone(),
        metadata_authority_generation: authority_generation,
        metadata_storage_generation: storage_generation,
    };
    let cached = {
        let slot = daemon_dfs_message_service_cache().root(&data_dir.root())?;
        let mut cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
        let stale = cache.as_ref().is_some_and(|entry| {
            !entry.signature.shares_metadata_storage(&signature)
                || !Arc::ptr_eq(
                    &entry.metadata_authority_generation,
                    &metadata_authority_generation,
                )
        });
        let (retained_content_store, retained_metadata_backend, retained_namespace_locks) =
            if stale {
                let entry = cache.take().expect("stale cache entry exists");
                let same_owner = entry.signature.cluster_id == signature.cluster_id
                    && entry.signature.local_node_id == signature.local_node_id
                    && Arc::ptr_eq(
                        &entry.metadata_authority_generation,
                        &metadata_authority_generation,
                    );
                (
                    Some(entry.content_store),
                    same_owner
                        .then_some(entry.resident_metadata_backend)
                        .flatten(),
                    same_owner.then_some(entry.cross_shard_namespace_locks),
                )
            } else {
                (None, None, None)
            };
        if cache.is_none() {
            let content_store = match retained_content_store {
                Some(content_store) => content_store,
                None => open_daemon_native_content_store(data_dir)?,
            };
            let resident_metadata_backend =
                try_open_daemon_dfs_resident_metadata_backend_for_authority_generation(
                    data_dir,
                    &signature.local_node_id,
                    &metadata_authority_generation,
                    signature.metadata_authority_generation,
                    retained_metadata_backend,
                )?;
            cache.replace(DaemonDfsMessageServiceCacheEntry {
                signature: signature.clone(),
                metadata_authority_generation: Arc::clone(&metadata_authority_generation),
                peer_node_ids: peer_node_ids.clone(),
                content_store,
                resident_metadata_backend,
                resident_metadata_initialized: true,
                write_intent_maintenance_scan: Arc::new(Default::default()),
                maintenance_progress: Arc::new(Default::default()),
                // As in the global rollover: the same owner keeps its guards.
                cross_shard_namespace_locks: retained_namespace_locks.unwrap_or_default(),
                primary_service: None,
                exact_shard_services: BTreeMap::new(),
                exact_write_services: BTreeMap::new(),
                multi_shard_services: BTreeMap::new(),
                content_read_service: None,
            });
        }
        let entry = cache
            .as_mut()
            .expect("daemon DFS message cache entry inserted");
        // Exclusive maintenance admission has drained old exact leases. The
        // control-plane clients consume the new projection on their next read;
        // no physical metadata recovery is owned by a policy/proof delta.
        entry.signature = signature.clone();
        entry.peer_node_ids.clone_from(&peer_node_ids);
        if !entry.resident_metadata_initialized {
            entry.resident_metadata_backend =
                try_open_daemon_dfs_resident_metadata_backend_for_authority_generation(
                    data_dir,
                    &entry.signature.local_node_id,
                    &entry.metadata_authority_generation,
                    entry.signature.metadata_authority_generation,
                    entry.resident_metadata_backend.take(),
                )?;
            entry.resident_metadata_initialized = true;
        }
        rebind_daemon_dfs_resident_switched_shards(entry, None);
        // Extraction and rejected-take restoration share the cache lock. A
        // reader must never observe an empty slot while the old service remains
        // shared; only a successful exclusive take may expose that state.
        let cached = match entry.primary_service.take() {
            Some(handle) => match Arc::try_unwrap(handle) {
                Ok(handle) => Some(handle),
                Err(handle) => {
                    entry.primary_service = Some(handle);
                    return Err(sinomo_dfs::DfsError::Network {
                        message: "daemon DFS mutation lane remained referenced after exclusive maintenance admission".to_string(),
                    }.into());
                }
            },
            None => None,
        };
        (
            cached,
            entry.content_store.clone(),
            entry.resident_metadata_backend.clone(),
            entry.cross_shard_namespace_locks.clone(),
            Arc::clone(&entry.write_intent_maintenance_scan),
            Arc::clone(&entry.maintenance_progress),
        )
    };

    let (
        cached,
        content_store,
        resident_metadata_backend,
        cross_shard_namespace_locks,
        write_intent_maintenance_scan,
        maintenance_progress,
    ) = cached;
    let handle = match cached {
        Some(handle) => handle,
        None => Arc::try_unwrap(open_daemon_dfs_message_service_lane_with_content(
            data_dir,
            cluster_paths,
            &signature.local_node_id,
            peer_node_ids.clone(),
            runtime,
            content_store,
            Some(
                metadata_authority_generation
                    .load_complete_prefix_for_generation(signature.metadata_authority_generation)
                    .ok_or_else(|| {
                        daemon_dfs_stale_authority(
                            &metadata_authority_generation,
                            signature.metadata_authority_generation,
                        )
                    })?,
            ),
            resident_metadata_backend.map(DaemonDfsResidentMetadataScope::Global),
            cross_shard_namespace_locks,
        )?)
        .map_err(|_| sinomo_dfs::DfsError::Network {
            message: "newly constructed DFS mutation lane was unexpectedly shared".into(),
        })?,
    };
    let (lane, detached_send_runtime) = handle.into_parts();
    let mut lane = lane
        .into_inner()
        .map_err(|_| daemon_dfs_cache_lock_error())?;
    lane.refresh_peer_targets(peer_node_ids.clone());
    lane.service.write_intent_maintenance_scan = write_intent_maintenance_scan;
    lane.service.maintenance_progress = maintenance_progress;
    lane.service.maintenance_progress.bind_native_generation(
        signature.metadata_authority_generation,
        signature.metadata_storage_generation,
    )?;
    if let Some(scope) = lane.resident_metadata_scope.clone() {
        lane.attach_metadata_scope(&scope)?;
    }
    daemon_dfs_require_retained_authority(
        &metadata_authority_generation,
        signature.metadata_authority_generation,
    )?;
    Ok(DaemonDfsMaintenanceServiceLane {
        signature,
        metadata_authority_generation,
        peer_node_ids,
        lane,
        detached_send_runtime,
    })
}

/// Run `operation` on this node's resident Main maintenance service, which
/// holds every shard copy on the node, under the global exclusive admission,
/// DATA owner and publication provider an ordinary maintenance tick holds.
/// Only work that waits on no member runs here: takeover promises and their
/// settlement, the rebind at activation, member fence retirement and the
/// keeper's release of superseded pending adds. Write-set work that waits on a
/// member (joins, switch evidence, alignment) runs under its shard's exact
/// admission instead, because a peer's answer to it must not wait for this
/// node's global writer.
///
/// The authority preflight is warmed before the admission is taken: its wait
/// for the local authority's publication holds nothing another admission
/// needs. It has no deadline; the node's shutdown ends it. A publication that
/// moved between the warm and the admission releases the admission and warms
/// again, so each retry follows a new publication.
pub(crate) fn with_daemon_dfs_main_maintenance_service<R>(
    data_dir: &SinomoDataDir,
    runtime: &tokio::runtime::Handle,
    operation: impl FnOnce(&mut NetworkedDfsService<DfsNodeTransport>) -> R,
) -> Result<R, sinomo_dfs::DfsError> {
    let invalid = |detail: String| sinomo_dfs::DfsError::Metadata { message: detail };
    let cluster_paths = ClusterPaths::new(data_dir);
    let state = sinomo_core::cluster::read_cluster_state_without_kv(&cluster_paths)
        .map_err(|error| invalid(error.to_string()))?;
    let peer = read_daemon_dfs_message_peer_snapshot(&cluster_paths)?
        .ok_or_else(|| invalid("Main has no current peer snapshot".into()))?;
    let scheduler =
        daemon_dfs_mutation_scheduler(data_dir).map_err(|error| invalid(error.to_string()))?;
    let data_owner = require_daemon_dfs_data_owner_lock(&DfsRuntimePaths::new(data_dir))
        .map_err(|error| invalid(error.to_string()))?;
    let host = registered_dfs_runtime_host(data_dir)
        .map_err(|error| invalid(error.to_string()))?
        .ok_or_else(|| invalid("Main maintenance has no live runtime host".into()))?;
    let (owners, mut retained) = loop {
        let preflight = warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
            &cluster_paths,
            &peer,
            runtime,
            None,
            #[cfg(test)]
            None,
        );
        #[cfg(test)]
        let preflight = super::preflight_wait_test::observe(
            data_dir.root(),
            super::preflight_wait_test::Site::MainMaintenance,
            preflight,
        );
        let preflight = runtime.block_on(async {
            tokio::select! {
                biased;
                () = host.wait_for_shutdown() => {
                    Err(invalid("the node stopped while Main maintenance warmed".into()))
                }
                preflight = preflight => preflight,
            }
        })?;
        let admission = runtime
            .block_on(scheduler.admit(&DfsMessageExecutionScope::GlobalExclusive))
            .map_err(|error| invalid(error.to_string()))?;
        let owners = sinomo_dfs::publication_guard::DfsPublicationExecutionOwners::from_runtime(
            data_dir.root(),
            DfsMessageExecutionScope::GlobalExclusive,
            admission,
            Arc::clone(&data_owner),
        );
        match try_take_daemon_dfs_message_mutation_service_for_maintenance(
            data_dir,
            &cluster_paths,
            &state,
            runtime,
            Some(&preflight),
        ) {
            Ok(retained) => break (owners, retained),
            // The publication moved after the warm: the admission is
            // released, and the next warm waits for the newer publication.
            Err(DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(_)) => drop(owners),
            Err(error) => return Err(error.into_dfs_error()),
        }
    };
    let provider = sinomo_dfs::DfsPublicationExecutionProvider::from_execution_owners(
        &owners,
        Arc::clone(&retained.metadata_authority_generation),
        runtime.clone(),
    );
    let result = provider.map(|provider| {
        let execution = retained
            .lane
            .service
            .publication_execution
            .install(Arc::clone(&owners));
        let provider_scope = retained.lane.service.publication_provider.install(provider);
        let result = operation(&mut retained.lane.service);
        drop(provider_scope);
        drop(execution);
        result
    });
    restore_daemon_dfs_message_mutation_service_after_maintenance(
        data_dir,
        &cluster_paths,
        runtime,
        retained,
    )?;
    drop(owners);
    result.map_err(sinomo_dfs::DfsError::from)
}

/// A shard lane's routed-write service taken for one maintenance turn.
pub(super) struct DaemonDfsMaintenanceWriteService {
    pub(super) key: DaemonDfsMutationLaneKey,
    pub(super) lane: sinomo_dfs::DfsRuntimeMessageServiceLane,
    pub(super) detached_send_runtime: Arc<DaemonDfsDetachedSendRuntime>,
    signature: DaemonDfsMessageServiceSignature,
    metadata_authority_generation: Arc<DaemonDfsMetadataAuthorityGeneration>,
}

/// Take every shard lane's routed-write service that holds an unfinished
/// write. The caller holds the global admission, so no exact lease uses them;
/// one still referenced elsewhere is left in place for a later turn.
pub(super) fn take_daemon_dfs_unfinished_write_services(
    data_dir: &SinomoDataDir,
) -> Result<Vec<DaemonDfsMaintenanceWriteService>, sinomo_dfs::DfsError> {
    let Some(slot) = daemon_dfs_message_service_cache().existing_root(&data_dir.root())? else {
        return Ok(Vec::new());
    };
    let mut cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    let Some(entry) = cache.as_mut() else {
        return Ok(Vec::new());
    };
    let mut unfinished = Vec::new();
    for (key, handle) in &entry.exact_write_services {
        let lane = handle.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
        if lane.service.has_unfinished_routed_writes() {
            unfinished.push(key.clone());
        }
    }
    let mut taken = Vec::new();
    for key in unfinished {
        let handle = entry
            .exact_write_services
            .remove(&key)
            .expect("unfinished write service listed above");
        match Arc::try_unwrap(handle) {
            Ok(handle) => {
                let (lane, detached_send_runtime) = handle.into_parts();
                taken.push(DaemonDfsMaintenanceWriteService {
                    key,
                    lane: lane
                        .into_inner()
                        .map_err(|_| daemon_dfs_cache_lock_error())?,
                    detached_send_runtime,
                    signature: entry.signature.clone(),
                    metadata_authority_generation: Arc::clone(&entry.metadata_authority_generation),
                });
            }
            Err(handle) => {
                entry.exact_write_services.insert(key, handle);
            }
        }
    }
    Ok(taken)
}

/// The write intents every shard lane's write service still serves. The
/// caller holds the global admission, so no exact lease changes them.
pub(super) fn daemon_dfs_live_write_lane_intents(
    data_dir: &SinomoDataDir,
) -> Result<BTreeSet<String>, sinomo_dfs::DfsError> {
    let Some(slot) = daemon_dfs_message_service_cache().existing_root(&data_dir.root())? else {
        return Ok(BTreeSet::new());
    };
    let cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    let Some(entry) = cache.as_ref() else {
        return Ok(BTreeSet::new());
    };
    let mut intents = BTreeSet::new();
    for handle in entry.exact_write_services.values() {
        let lane = handle.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
        intents.extend(lane.service.unfinished_routed_write_intent_ids());
    }
    Ok(intents)
}

/// Return a write service taken for maintenance to its shard lane. A changed
/// owner or storage generation drops it: its writes then recover from their
/// replicated intent rows, as after a restart.
pub(super) fn restore_daemon_dfs_write_service_after_maintenance(
    data_dir: &SinomoDataDir,
    taken: DaemonDfsMaintenanceWriteService,
) -> Result<bool, sinomo_dfs::DfsError> {
    let Some(slot) = daemon_dfs_message_service_cache().existing_root(&data_dir.root())? else {
        return Ok(false);
    };
    let mut cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    let Some(entry) = cache.as_mut() else {
        return Ok(false);
    };
    if !entry.signature.shares_metadata_storage(&taken.signature)
        || !Arc::ptr_eq(
            &entry.metadata_authority_generation,
            &taken.metadata_authority_generation,
        )
        || entry.exact_write_services.contains_key(&taken.key)
    {
        return Ok(false);
    }
    entry.exact_write_services.insert(
        taken.key,
        Arc::new(DaemonDfsMessageServiceLaneHandle::new(
            taken.lane,
            taken.detached_send_runtime,
        )),
    );
    Ok(true)
}

pub(crate) fn restore_daemon_dfs_message_mutation_service_after_maintenance(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    runtime: &tokio::runtime::Handle,
    mut retained: DaemonDfsMaintenanceServiceLane,
) -> Result<bool, sinomo_dfs::DfsError> {
    let Some(peer_snapshot) = read_daemon_dfs_message_peer_snapshot(cluster_paths)? else {
        return Ok(false);
    };
    let metadata_authority_generation = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        &peer_snapshot.cluster_id,
        &peer_snapshot.local_node_id,
        Some(runtime),
    )?;
    let (authority_generation, storage_generation) =
        metadata_authority_generation.lifecycle_generations()?;
    let current_signature = DaemonDfsMessageServiceSignature {
        cluster_id: peer_snapshot.cluster_id,
        local_node_id: peer_snapshot.local_node_id,
        metadata_authority_generation: authority_generation,
        metadata_storage_generation: storage_generation,
    };
    if !current_signature.shares_metadata_storage(&retained.signature)
        || !Arc::ptr_eq(
            &metadata_authority_generation,
            &retained.metadata_authority_generation,
        )
    {
        return Ok(false);
    }
    if retained
        .lane
        .service
        .authoritative_write_frozen_shard_count()?
        != 0
    {
        return Ok(false);
    }
    retained
        .lane
        .refresh_peer_targets(peer_snapshot.peer_node_ids.clone());
    retained
        .peer_node_ids
        .clone_from(&peer_snapshot.peer_node_ids);
    if retained.lane.resident_metadata_scope.is_some() {
        retained.lane.service.release_resident_metadata_backend()?;
    }

    let Some(slot) = daemon_dfs_message_service_cache().existing_root(&data_dir.root())? else {
        return Ok(false);
    };
    let mut cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    let Some(entry) = cache.as_mut() else {
        return Ok(false);
    };
    if !entry.signature.shares_metadata_storage(&retained.signature)
        || !Arc::ptr_eq(
            &entry.metadata_authority_generation,
            &retained.metadata_authority_generation,
        )
        || entry.primary_service.is_some()
    {
        return Ok(false);
    }
    entry.signature = current_signature;
    entry.peer_node_ids.clone_from(&retained.peer_node_ids);
    entry.primary_service = Some(Arc::new(DaemonDfsMessageServiceLaneHandle::new(
        retained.lane,
        retained.detached_send_runtime,
    )));
    Ok(true)
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(crate) fn release_daemon_dfs_idle_allocator_pages(_data_dir: &SinomoDataDir) -> bool {
    unsafe extern "C" {
        fn malloc_trim(pad: usize) -> std::ffi::c_int;
    }

    // Broad maintenance temporarily materializes all locally configured
    // metadata shards. glibc's per-thread arenas otherwise retain those freed
    // pages indefinitely, leaving an idle daemon with the peak RSS of the last
    // maintenance pass.
    let trimmed = unsafe { malloc_trim(0) != 0 };
    #[cfg(test)]
    record_daemon_dfs_allocator_trim_completion(_data_dir);
    trimmed
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(crate) fn release_daemon_dfs_idle_allocator_pages(_data_dir: &SinomoDataDir) -> bool {
    #[cfg(test)]
    record_daemon_dfs_allocator_trim_completion(_data_dir);
    false
}

/// Release the process-global cached lane during main-daemon shutdown. Active
/// blocking handlers retain both their lane Arc and an explicit data-owner Arc,
/// so eviction drops only idle cache ownership and cannot shorten live work.
pub(crate) fn evict_daemon_dfs_message_service_cache_on_shutdown(
    paths: &DaemonPaths,
) -> Result<bool, DaemonError> {
    evict_daemon_dfs_message_service_cache(&SinomoDataDir::new(daemon_data_dir(paths)?))
}

pub(crate) fn daemon_dfs_mutation_scheduler(
    data_dir: &SinomoDataDir,
) -> Result<Arc<DaemonDfsMutationScheduler>, DaemonError> {
    DAEMON_DFS_MUTATION_SCHEDULERS
        .get_or_init(DfsMutationSchedulerRegistry::default)
        .scheduler(data_dir.root())
        .map_err(Into::into)
}

pub(crate) async fn admit_daemon_dfs_foreground_message(
    scheduler: &Arc<DaemonDfsMutationScheduler>,
    execution_scope: &DfsMessageExecutionScope,
) -> Result<DaemonDfsMutationAdmission, DaemonError> {
    admit_daemon_dfs_message(scheduler, execution_scope, true).await
}

pub(super) fn daemon_dfs_message_preempts_maintenance(
    message: &sinomo_dfs::DfsNetworkMessage,
    origin: sinomo_dfs::DfsRequestOrigin,
) -> bool {
    // What another node's maintenance sends on its own behalf never asks this
    // node's maintenance to give way. Placement polls and detached
    // post-commit notifications must not cancel the repairs they are waiting
    // for. CommitVersion is sent only after the write's commit boundary; no
    // foreground durability barrier awaits it. Scope, admission and all live
    // authority/content checks remain unchanged.
    if origin == sinomo_dfs::DfsRequestOrigin::Maintenance {
        return false;
    }
    match message {
        sinomo_dfs::DfsNetworkMessage::CommitVersion(_) => false,
        sinomo_dfs::DfsNetworkMessage::RepairReplica(command) => !command.background_repair,
        sinomo_dfs::DfsNetworkMessage::NamespaceRequest(command)
            if matches!(
                command.operation,
                sinomo_dfs::DfsNamespaceOperation::ReconcilePlacement { .. }
            ) =>
        {
            false
        }
        _ => true,
    }
}

pub(crate) async fn admit_daemon_dfs_message(
    scheduler: &Arc<DaemonDfsMutationScheduler>,
    execution_scope: &DfsMessageExecutionScope,
    preempt_maintenance: bool,
) -> Result<DaemonDfsMutationAdmission, DaemonError> {
    admit_daemon_dfs_message_as(scheduler, execution_scope, preempt_maintenance, false).await
}

/// Admit this node's answer to a peer's in-flight operation: a journal batch,
/// write-set probe or snapshot install. It passes a local global writer that
/// is only waiting, since the peer's operation may be what that writer waits
/// for, and still never runs while one holds the node.
pub(crate) async fn admit_daemon_dfs_peer_answer(
    scheduler: &Arc<DaemonDfsMutationScheduler>,
    execution_scope: &DfsMessageExecutionScope,
    preempt_maintenance: bool,
) -> Result<DaemonDfsMutationAdmission, DaemonError> {
    admit_daemon_dfs_message_as(scheduler, execution_scope, preempt_maintenance, true).await
}

/// Admit a namespace request that may touch several shards on the lanes of
/// `keys`, with the same foreground preemption of maintenance as one lane.
pub(crate) async fn admit_daemon_dfs_message_shards(
    scheduler: &Arc<DaemonDfsMutationScheduler>,
    keys: &[DaemonDfsMutationLaneKey],
    preempt_maintenance: bool,
) -> Result<DaemonDfsMutationAdmission, DaemonError> {
    if !preempt_maintenance {
        return scheduler.admit_shards(keys).await.map_err(Into::into);
    }
    scheduler.request_foreground_admission();
    let mut admission = std::pin::pin!(scheduler.admit_shards(keys));
    std::future::poll_fn(|cx| {
        let result = std::future::Future::poll(admission.as_mut(), cx);
        if result.is_pending() {
            scheduler.request_foreground_admission();
        }
        result
    })
    .await
    .map_err(Into::into)
}

/// Keep a several-lane admission only once every one of its shards is
/// resident in the current generation. Otherwise the global writer
/// initializes or rolls that generation only, and the lanes are taken again;
/// lanes still not current afterwards leave the request under the global
/// writer, whose service validates its stamps.
#[allow(clippy::too_many_arguments)]
async fn daemon_dfs_admit_current_multi_shard_lanes(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
    scheduler: &Arc<DaemonDfsMutationScheduler>,
    keys: &[DaemonDfsMutationLaneKey],
    preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
    preempt_maintenance: bool,
    data_owner_lock: &Arc<DaemonDataOwnerLock>,
    admission: DaemonDfsMutationAdmission,
) -> Result<DaemonDfsMutationAdmission, DaemonError> {
    // Each check and the roll keep the admission inside their worker, so a
    // cancelled RPC cannot release it while the cache is read or rolled.
    let run = |work: Box<dyn FnOnce() -> Result<bool, sinomo_dfs::DfsError> + Send>,
               admission: DaemonDfsMutationAdmission| {
        let owner = Arc::clone(data_owner_lock);
        async move {
            tokio::task::spawn_blocking(move || {
                let _owner = owner;
                (work(), admission)
            })
            .await
            .map_err(|source| DaemonError::Network {
                address: "DFS message".to_string(),
                detail: format!("DFS several-lane cache task failed: {source}"),
            })
        }
    };
    let current = |wait: bool| {
        let data_dir = data_dir.clone();
        let cluster_paths = cluster_paths.clone();
        let peer_snapshot = peer_snapshot.clone();
        let runtime = runtime.clone();
        let keys = keys.to_vec();
        Box::new(move || {
            for key in &keys {
                if daemon_dfs_message_cache_exact_admission_handle_with(
                    &data_dir,
                    &cluster_paths,
                    &peer_snapshot,
                    key,
                    &runtime,
                    wait,
                )?
                .is_none()
                {
                    return Ok(false);
                }
            }
            Ok(true)
        }) as Box<dyn FnOnce() -> Result<bool, sinomo_dfs::DfsError> + Send>
    };
    let (is_current, admission) = run(current(false), admission).await?;
    if is_current.unwrap_or(false) {
        return Ok(admission);
    }
    drop(admission);
    let admission = admit_daemon_dfs_message(
        scheduler,
        &DfsMessageExecutionScope::GlobalExclusive,
        preempt_maintenance,
    )
    .await?;
    let Some(preflight) = preflight.cloned() else {
        return Ok(admission);
    };
    let roll = {
        let data_dir = data_dir.clone();
        let cluster_paths = cluster_paths.clone();
        let peer_snapshot = peer_snapshot.clone();
        let runtime = runtime.clone();
        let kind = DaemonDfsMessageLaneKind::MutationShards(keys.to_vec());
        Box::new(move || {
            roll_daemon_dfs_resident_generation_for_exact_mutation(
                &data_dir,
                &cluster_paths,
                &peer_snapshot,
                &runtime,
                kind,
                &preflight,
            )
        }) as Box<dyn FnOnce() -> Result<bool, sinomo_dfs::DfsError> + Send>
    };
    let (rolled, admission) = run(roll, admission).await?;
    if !rolled? {
        return Ok(admission);
    }
    drop(admission);
    let admission = admit_daemon_dfs_message_shards(scheduler, keys, preempt_maintenance).await?;
    let (is_current, admission) = run(current(true), admission).await?;
    if is_current.unwrap_or(false) || admission.is_global() {
        return Ok(admission);
    }
    // The generation moved again between the roll and these lanes.
    drop(admission);
    admit_daemon_dfs_message(
        scheduler,
        &DfsMessageExecutionScope::GlobalExclusive,
        preempt_maintenance,
    )
    .await
}

/// The lanes a namespace request without exactly one shard stamp takes:
/// every shard of its filesystem this node is primary of, in canonical
/// order. Its footprint is not known before planning (a hardlink's canonical
/// inode or a job's frames may lie on another shard), but it can publish only
/// on shards this node is primary of, and it never takes a shard this node
/// only replicates. `None` keeps the global writer: a read, an exact request,
/// or a node primary of none of the filesystem's shards.
pub(crate) fn daemon_dfs_message_multi_shard_lanes(
    command: &DfsMessageCommand,
    execution_scope: &DfsMessageExecutionScope,
    preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
    local_node_id: &NodeId,
) -> Result<Option<Vec<DaemonDfsMutationLaneKey>>, sinomo_dfs::DfsError> {
    let sinomo_dfs::DfsNetworkMessage::NamespaceRequest(namespace) =
        &command.routed_message.message
    else {
        return Ok(None);
    };
    // An owner write keeps its write state on one shard's write service; one
    // without exactly one stamp is an unstamped write for the global writer.
    if !matches!(
        execution_scope,
        DfsMessageExecutionScope::GlobalExclusive | DfsMessageExecutionScope::NamespacePaths { .. }
    ) || dfs_message_is_read_only_request(command)
        || matches!(
            namespace.operation,
            sinomo_dfs::DfsNamespaceOperation::WriteFile { .. }
        )
    {
        return Ok(None);
    }
    let Some(preflight) = preflight else {
        return Ok(None);
    };
    let Some(topology) = preflight
        .authority
        .retained_complete_prefix_for_generation(preflight.generation)
    else {
        return Ok(None);
    };
    let mut keys =
        daemon_dfs_metadata_shards_from_authority_projection(&topology, &namespace.file_system_id)?
            .into_iter()
            .filter(|shard| shard.primary_node_id == *local_node_id)
            .map(|shard| DaemonDfsMutationLaneKey {
                file_system_id: shard.file_system_id,
                shard_id: DfsMetadataShardId::new(shard.shard_id),
            })
            .collect::<Vec<_>>();
    keys.sort();
    keys.dedup();
    Ok((!keys.is_empty()).then_some(keys))
}

async fn admit_daemon_dfs_message_as(
    scheduler: &Arc<DaemonDfsMutationScheduler>,
    execution_scope: &DfsMessageExecutionScope,
    preempt_maintenance: bool,
    answers_peer: bool,
) -> Result<DaemonDfsMutationAdmission, DaemonError> {
    let admit = || async {
        if answers_peer {
            scheduler.admit_answer(execution_scope).await
        } else {
            scheduler.admit(execution_scope).await
        }
    };
    if !preempt_maintenance || matches!(execution_scope, DfsMessageExecutionScope::ReadOnly) {
        return admit().await.map_err(Into::into);
    }
    scheduler.request_foreground_admission();
    let mut admission = std::pin::pin!(admit());
    std::future::poll_fn(|cx| {
        let result = std::future::Future::poll(admission.as_mut(), cx);
        if result.is_pending() {
            // A later maintenance turn can queue its global writer while this
            // request waits for its shard. Renew the existing notification
            // after each actual pending admission, including that transition
            // to the global read queue. No extra waiter or authority is retained.
            scheduler.request_foreground_admission();
        }
        result
    })
    .await
    .map_err(Into::into)
}

pub(crate) fn daemon_dfs_metadata_publish_lane_scheduler(
    data_dir: &SinomoDataDir,
    file_system_id: &DfsFileSystemId,
    shard_id: &DfsMetadataShardId,
) -> Result<Arc<sinomo_dfs::DfsMetadataPublishScheduler>, DaemonError> {
    daemon_dfs_keyed_metadata_scheduler(
        &DAEMON_DFS_METADATA_PUBLISH_SCHEDULERS,
        "DFS metadata publish scheduler",
        data_dir,
        file_system_id,
        shard_id,
    )
}

pub(crate) fn daemon_dfs_metadata_materialization_lane_scheduler(
    data_dir: &SinomoDataDir,
    file_system_id: &DfsFileSystemId,
    shard_id: &DfsMetadataShardId,
) -> Result<Arc<sinomo_dfs::DfsMetadataPublishScheduler>, DaemonError> {
    daemon_dfs_keyed_metadata_scheduler(
        &DAEMON_DFS_METADATA_MATERIALIZATION_SCHEDULERS,
        "DFS metadata materialization scheduler",
        data_dir,
        file_system_id,
        shard_id,
    )
}

pub(crate) fn daemon_dfs_allocator_cleanup_scheduler(
    data_dir: &SinomoDataDir,
) -> Result<Arc<sinomo_dfs::DfsMetadataPublishScheduler>, DaemonError> {
    DAEMON_DFS_ALLOCATOR_CLEANUP_SCHEDULERS
        .get_or_init(|| DfsMetadataSchedulerRegistry::new("DFS allocator cleanup scheduler"))
        .scheduler(data_dir.root())
        .map_err(Into::into)
}

pub(crate) fn daemon_dfs_keyed_metadata_scheduler(
    registry: &'static OnceLock<DfsMetadataSchedulerRegistry<DaemonDfsMetadataPublishLaneKey>>,
    label: &'static str,
    data_dir: &SinomoDataDir,
    file_system_id: &DfsFileSystemId,
    shard_id: &DfsMetadataShardId,
) -> Result<Arc<sinomo_dfs::DfsMetadataPublishScheduler>, DaemonError> {
    registry
        .get_or_init(|| DfsMetadataSchedulerRegistry::new(label))
        .scheduler(DaemonDfsMetadataPublishLaneKey::new(
            data_dir.root(),
            file_system_id.clone(),
            shard_id.clone(),
        ))
        .map_err(Into::into)
}

pub(crate) fn daemon_dfs_metadata_publish_discovery_scheduler(
    data_dir: &SinomoDataDir,
) -> Result<Arc<sinomo_dfs::DfsMetadataPublishScheduler>, DaemonError> {
    DAEMON_DFS_METADATA_PUBLISH_DISCOVERY_SCHEDULERS
        .get_or_init(|| {
            DfsMetadataSchedulerRegistry::new("DFS metadata publish discovery scheduler")
        })
        .scheduler(data_dir.root())
        .map_err(Into::into)
}

#[cfg(test)]
pub(crate) fn record_daemon_dfs_metadata_publish_discovery_attempt(
    data_root: &std::path::Path,
    success: bool,
) {
    if let Ok(mut attempts) = DAEMON_DFS_TEST_METADATA_PUBLISH_DISCOVERY_ATTEMPTS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
    {
        let counts = attempts.entry(data_root.to_path_buf()).or_default();
        counts.0 = counts.0.saturating_add(1);
        if success {
            counts.1 = counts.1.saturating_add(1);
        }
    }
}

#[cfg(test)]
pub(crate) fn daemon_dfs_metadata_publish_discovery_attempts(
    data_root: &std::path::Path,
) -> (usize, usize) {
    DAEMON_DFS_TEST_METADATA_PUBLISH_DISCOVERY_ATTEMPTS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .ok()
        .and_then(|attempts| attempts.get(data_root).copied())
        .unwrap_or_default()
}

#[cfg(test)]
pub(crate) fn daemon_dfs_metadata_publish_discovery_is_active(data_root: &std::path::Path) -> bool {
    DAEMON_DFS_METADATA_PUBLISH_DISCOVERY_SCHEDULERS
        .get()
        .is_some_and(|schedulers| schedulers.contains_live(&data_root.to_path_buf()))
}

#[cfg(test)]
pub(crate) fn record_daemon_dfs_metadata_publish_lane_request(
    data_dir: &SinomoDataDir,
    lane: &DaemonDfsMutationLaneKey,
) {
    if let Ok(mut requests) = DAEMON_DFS_TEST_METADATA_PUBLISH_LANE_REQUESTS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
    {
        let key = DaemonDfsMetadataPublishLaneKey {
            data_root: data_dir.root(),
            file_system_id: lane.file_system_id.clone(),
            shard_id: lane.shard_id.clone(),
        };
        let count = requests.entry(key).or_default();
        *count = count.saturating_add(1);
    }
}

#[cfg(test)]
pub(crate) fn daemon_dfs_metadata_publish_lane_request_count(
    data_dir: &SinomoDataDir,
    lane: &DaemonDfsMutationLaneKey,
) -> usize {
    let key = DaemonDfsMetadataPublishLaneKey {
        data_root: data_dir.root(),
        file_system_id: lane.file_system_id.clone(),
        shard_id: lane.shard_id.clone(),
    };
    DAEMON_DFS_TEST_METADATA_PUBLISH_LANE_REQUESTS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .ok()
        .and_then(|requests| requests.get(&key).copied())
        .unwrap_or_default()
}

#[cfg(test)]
pub(crate) fn record_daemon_dfs_repair_maintenance_edge_request(data_dir: &SinomoDataDir) {
    if let Ok(mut requests) = DAEMON_DFS_TEST_REPAIR_MAINTENANCE_EDGE_REQUESTS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
    {
        let count = requests.entry(data_dir.root()).or_default();
        *count = count.saturating_add(1);
    }
}

#[cfg(test)]
pub(crate) fn daemon_dfs_repair_maintenance_edge_request_count(data_dir: &SinomoDataDir) -> usize {
    DAEMON_DFS_TEST_REPAIR_MAINTENANCE_EDGE_REQUESTS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .ok()
        .and_then(|requests| requests.get(&data_dir.root()).copied())
        .unwrap_or_default()
}

#[cfg(test)]
pub(crate) fn install_daemon_dfs_message_committed_edge_test_hook(
    request_id: &str,
) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    DAEMON_DFS_TEST_MESSAGE_COMMITTED_EDGE_HOOKS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .expect("message committed-edge test-hook lock")
        .insert(
            request_id.to_string(),
            Arc::new(DaemonDfsMessageCommittedEdgeTestHook {
                started_tx,
                release_rx: Mutex::new(release_rx),
            }),
        );
    (started_rx, release_tx)
}

#[cfg(test)]
pub(crate) fn wait_at_daemon_dfs_message_committed_edge_test_hook(request_id: &str) {
    let hook = DAEMON_DFS_TEST_MESSAGE_COMMITTED_EDGE_HOOKS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .ok()
        .and_then(|mut hooks| hooks.remove(request_id));
    let Some(hook) = hook else {
        return;
    };
    let _ = hook.started_tx.send(());
    let _ = hook
        .release_rx
        .lock()
        .ok()
        .and_then(|release_rx| release_rx.recv_timeout(Duration::from_secs(5)).ok());
}

pub(crate) fn daemon_default_dfs_lifecycle_gate(
    data_dir: &std::path::Path,
) -> Result<Arc<tokio::sync::Mutex<()>>, DaemonError> {
    let key = data_dir.to_path_buf();
    let mut gates = DAEMON_DEFAULT_DFS_LIFECYCLE_GATES
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .map_err(|_| DaemonError::Network {
            address: "default DFS lifecycle".to_string(),
            detail: "default DFS lifecycle gate map is poisoned".to_string(),
        })?;
    if let Some(gate) = gates.get(&key).and_then(Weak::upgrade) {
        return Ok(gate);
    }
    let gate = Arc::new(tokio::sync::Mutex::new(()));
    gates.insert(key, Arc::downgrade(&gate));
    Ok(gate)
}

pub(crate) fn daemon_dfs_cache_lock_error() -> sinomo_dfs::DfsError {
    sinomo_dfs::DfsError::Network {
        message: "daemon DFS message service cache lock poisoned".to_string(),
    }
}

pub(crate) fn daemon_dfs_detached_send_runtime(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
) -> Result<Arc<DaemonDfsDetachedSendRuntime>, sinomo_dfs::DfsError> {
    let cluster_state = sinomo_core::cluster::read_cluster_state_without_kv(cluster_paths)
        .map_err(daemon_dfs_network_error)?;
    daemon_dfs_detached_send_runtime_for_identity(
        data_dir,
        &cluster_state.cluster_id,
        &cluster_state.local_node_id,
    )
}

pub(crate) fn daemon_dfs_detached_send_runtime_for_identity(
    data_dir: &SinomoDataDir,
    cluster_id: &sinomo_core::Id,
    local_node_id: &NodeId,
) -> Result<Arc<DaemonDfsDetachedSendRuntime>, sinomo_dfs::DfsError> {
    sinomo_dfs::dfs_detached_send_runtime_for_identity(&data_dir.root(), cluster_id, local_node_id)
}

pub(crate) fn daemon_dfs_network_error(
    source: sinomo_core::network::NetworkError,
) -> sinomo_dfs::DfsError {
    sinomo_dfs::DfsError::Network {
        message: source.to_string(),
    }
}

fn try_open_daemon_dfs_resident_metadata_backend_for_authority_generation(
    data_dir: &SinomoDataDir,
    local_node_id: &NodeId,
    authority_generation: &Arc<DaemonDfsMetadataAuthorityGeneration>,
    expected_generation: u64,
    retained_backend: Option<ResidentLocalShardedMetadataBackend>,
) -> Result<Option<ResidentLocalShardedMetadataBackend>, DaemonDfsAuthorityPreExecutionError> {
    let projection = authority_generation
        .load_complete_prefix_for_generation(expected_generation)
        .ok_or_else(|| daemon_dfs_stale_authority(authority_generation, expected_generation))?;
    try_open_daemon_dfs_resident_metadata_backend_from_authority_projection(
        data_dir,
        local_node_id,
        authority_generation,
        expected_generation,
        &projection,
        retained_backend,
    )
}

fn try_open_daemon_dfs_resident_metadata_backend_from_authority_projection(
    data_dir: &SinomoDataDir,
    local_node_id: &NodeId,
    authority_generation: &Arc<DaemonDfsMetadataAuthorityGeneration>,
    expected_generation: u64,
    projection: &sinomo_dfs::DfsAuthoritativePrefixProjection,
    retained_backend: Option<ResidentLocalShardedMetadataBackend>,
) -> Result<Option<ResidentLocalShardedMetadataBackend>, DaemonDfsAuthorityPreExecutionError> {
    daemon_dfs_require_retained_authority(authority_generation, expected_generation)?;
    let shards = daemon_dfs_metadata_shards_from_authority_projection(
        projection,
        &sinomo_dfs::sifs_file_system_id(),
    )?;
    if shards.is_empty() {
        return Ok(None);
    }
    let storage_catalog = sinomo_dfs::DfsMetadataNamespaceCatalog::capture(
        projection, &sinomo_dfs::sifs_file_system_id(),
    ).map_err(|error| sinomo_dfs::MetadataBackendError::Serde(error.to_string()))?;
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::BeforeResidentBackendOpen,
            None,
            None,
        )?;
    }
    // A node keeps only the shard copies it holds. Opening for a new shard
    // placement deletes every other copy, including copies left by an earlier
    // placement, before the slots open.
    let discarded = sinomo_dfs::metadata_shard_copies_to_discard(
        projection,
        local_node_id,
        &sinomo_dfs::sifs_file_system_id(),
    )?;
    let metadata_root = sinomo_dfs::default_dfs_metadata_shards_root(data_dir);
    let backend = match retained_backend {
        Some(previous) => previous.into_reconfigured_for_replica_repair_and_catalog(
            metadata_root,
            shards,
            local_node_id,
            &discarded,
            Some(storage_catalog.clone()),
        )?,
        None => {
            sinomo_dfs::discard_local_metadata_shard_copies(&metadata_root, &discarded)?;
            let selected = sinomo_dfs::runtime_host::publication_runtime_owner(&metadata_root)
                .map_err(|error| sinomo_dfs::MetadataBackendError::Rejected {
                    code: sinomo_dfs::DfsMetadataRejectionCode::Other, message: error.to_string(),
                })?
                .map(|owner| owner.selected_original_data_layout())
                .transpose().map_err(|error| sinomo_dfs::MetadataBackendError::Rejected {
                    code: sinomo_dfs::DfsMetadataRejectionCode::Other, message: error.to_string(),
                })?.flatten();
            sinomo_dfs::LocalShardedMetadataBackend::open_with_native_catalog(
                metadata_root, shards, local_node_id, selected, &storage_catalog,
            )?.into_resident()
        },
    };
    backend.initialize_bounded_status_snapshots()?;
    daemon_dfs_require_retained_authority(authority_generation, expected_generation)?;
    Ok(Some(backend))
}

pub(crate) fn daemon_dfs_metadata_authority_generations()
-> &'static sinomo_dfs::DfsMetadataAuthorityRuntimeRegistry<DaemonDfsMetadataAuthorityGenerationKey>
{
    DAEMON_DFS_METADATA_AUTHORITY_GENERATIONS.get_or_init(|| {
        sinomo_dfs::DfsMetadataAuthorityRuntimeRegistry::new(
            "daemon DFS metadata-authority generation registry",
        )
    })
}

#[cfg(test)]
pub(crate) fn daemon_dfs_metadata_authority_generation(
    cluster_paths: &ClusterPaths,
    runtime: &tokio::runtime::Handle,
) -> Result<Arc<DaemonDfsMetadataAuthorityGeneration>, sinomo_dfs::DfsError> {
    let cluster_state = sinomo_core::cluster::read_cluster_state_without_kv(cluster_paths)
        .map_err(daemon_dfs_network_error)?;
    let generation = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        &cluster_state.cluster_id,
        &cluster_state.local_node_id,
        Some(runtime),
    )?;
    let _ = generation.current_complete_prefix_revision();
    Ok(generation)
}

fn authority_generation_key(
    cluster_paths: &ClusterPaths,
    cluster_id: &sinomo_core::Id,
    local_node_id: &NodeId,
) -> DaemonDfsMetadataAuthorityGenerationKey {
    DaemonDfsMetadataAuthorityGenerationKey {
        cluster_root: cluster_paths.root.clone(),
        cluster_id: cluster_id.to_string(),
        local_node_id: local_node_id.to_string(),
    }
}

pub(crate) fn daemon_dfs_metadata_authority_generation_for_identity(
    cluster_paths: &ClusterPaths,
    cluster_id: &sinomo_core::Id,
    local_node_id: &NodeId,
    runtime: Option<&tokio::runtime::Handle>,
) -> Result<Arc<DaemonDfsMetadataAuthorityGeneration>, sinomo_dfs::DfsError> {
    let key = authority_generation_key(cluster_paths, cluster_id, local_node_id);
    let (generation, created) = daemon_dfs_metadata_authority_generations().runtime(key)?;
    if created {
        // Store lifecycle is tracked for this node, so a write-set shard
        // change that keeps its placement rebinds stores instead of reopening.
        generation.bind_local_node(local_node_id.clone());
    }
    if let Some(host) = daemon_dfs_metadata_authority_host(cluster_paths, runtime) {
        let _ = generation.attach_host(host);
    }
    if !created {
        return Ok(generation);
    }
    let observation_generation = Arc::downgrade(&generation);
    let observation_subscription =
        sinomo_core::cluster::subscribe_cluster_kv_committed_observations(
            cluster_paths,
            move |event| {
                // Derived checkpoints cannot grant or retire a native proof.
                // Canonical effects and their uncertain outcomes carry the
                // actual native applied index from the owning Raft scope.
                if event.applied_index.is_none() {
                    return;
                }
                let Some(generation) = observation_generation.upgrade() else {
                    return;
                };
                match &event.value {
                    sinomo_core::kv::KvCommittedObservationValue::Delta(delta) => {
                        #[cfg(any(test, feature = "test-support"))]
                        if crate::test_runtime::withhold_native_configuration_delta(
                            generation.as_ref(),
                            delta,
                        ) {
                            return;
                        }
                        let observation = generation.observe_delta_observation(delta);
                        if !observation.accepted {
                            if observation.proof_withdrawn {
                                tracing::warn!(
                                    target: "sinomo.dfs.metadata_authority",
                                    revision = delta.revision.0,
                                    "DFS metadata-authority committed delta withdrew exact admission; scheduling one bounded authoritative refresh"
                                );
                            }
                            generation.request_authoritative_refresh();
                        }
                    }
                    sinomo_core::kv::KvCommittedObservationValue::Snapshot(snapshot) => {
                        if event.kind == sinomo_core::kv::KvCommittedObservationKind::Replacement {
                            let observation = generation.observe_discontinuity(snapshot.revision);
                            if observation.proof_withdrawn {
                                tracing::warn!(
                                    target: "sinomo.dfs.metadata_authority",
                                    revision = snapshot.revision.0,
                                    "DFS metadata-authority canonical replacement withdrew exact admission; scheduling one bounded authoritative refresh"
                                );
                            }
                        }
                        generation.observe_snapshot(snapshot);
                    }
                    sinomo_core::kv::KvCommittedObservationValue::Discontinuity(cause) => {
                        let observation = generation
                            .observe_discontinuity_hint(event.applied_index.and(event.revision));
                        if observation.proof_withdrawn {
                            tracing::warn!(
                                target: "sinomo.dfs.metadata_authority",
                                revision = ?event.revision,
                                applied_index = ?event.applied_index,
                                discontinuity = ?cause,
                                "DFS metadata-authority canonical observation became unavailable; withdrawing exact admission and scheduling one bounded authoritative refresh"
                            );
                        }
                    }
                }
            },
        );
    if generation
        .attach_observation_subscription(observation_subscription)
        .is_err()
    {
        return Err(sinomo_dfs::DfsError::Network {
            message:
                "new DFS metadata-authority generation already had a committed observation subscription"
                    .to_string(),
        });
    }
    Ok(generation)
}

pub(crate) fn daemon_dfs_retained_metadata_authority_generation(
    detached_send_runtime: &DaemonDfsDetachedSendRuntime,
    cluster_paths: &ClusterPaths,
    cluster_id: &sinomo_core::Id,
    local_node_id: &NodeId,
    runtime: Option<&tokio::runtime::Handle>,
) -> Result<Arc<DaemonDfsMetadataAuthorityGeneration>, sinomo_dfs::DfsError> {
    if let Some(generation) = detached_send_runtime.metadata_authority_generation() {
        if let Some(host) = daemon_dfs_metadata_authority_host(cluster_paths, runtime) {
            let _ = generation.attach_host(host);
        }
        let _ = generation.current_complete_prefix_revision();
        return Ok(generation);
    }
    let generation = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        cluster_id,
        local_node_id,
        runtime,
    )?;
    Ok(detached_send_runtime.retain_metadata_authority_generation(generation))
}

pub(crate) fn daemon_dfs_perf_trace(args: std::fmt::Arguments<'_>) {
    tracing::trace!(target: "sinomo.dfs.perf", detail = %args, "daemon dfs perf");
}

pub(crate) fn daemon_dfs_perf_trace_with_traceparent(
    traceparent: Option<&str>,
    args: std::fmt::Arguments<'_>,
) {
    tracing::trace!(
        target: "sinomo.dfs.perf",
        traceparent = %traceparent.unwrap_or_default(),
        detail = %args,
        "daemon dfs perf"
    );
}

/// Read peer routing from the registered native owner's already-published
/// local membership projection. This reader supplies configuration DATA only;
/// publication independently obtains and validates its actual authority guard.
/// sinomo:kv-configuration: Consume the current native owner's local membership projection for peer routing without acquiring publication authority.
pub(crate) fn read_daemon_dfs_message_peer_snapshot(
    cluster_paths: &ClusterPaths,
) -> Result<Option<DaemonDfsMessagePeerSnapshot>, sinomo_dfs::DfsError> {
    let state =
        match sinomo_core::cluster::read_cluster_state_without_kv_cached_shared(cluster_paths) {
            Ok(state) => state,
            Err(sinomo_core::network::NetworkError::ClusterOrphan) => return Ok(None),
            Err(error) => return Err(sinomo_dfs::DfsError::from_network(error)),
        };
    let data_root = cluster_paths
        .root
        .parent()
        .ok_or_else(|| sinomo_dfs::DfsError::Metadata {
            message: "DFS peer projection has no owning data directory".into(),
        })?;
    let host = registered_dfs_runtime_host(&SinomoDataDir::new(data_root))
        .map_err(|error| sinomo_dfs::DfsError::Network {
            message: error.to_string(),
        })?
        .ok_or_else(|| sinomo_dfs::DfsError::Network {
            message: "DFS peer projection requires its registered native owner".into(),
        })?;
    if host.shutting_down.is_cancelled() {
        return Ok(None);
    }
    let (members, services) = read_native_dfs_peer_configuration(
        cluster_paths,
        &state,
        Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
    )?;
    if host.shutting_down.is_cancelled() {
        return Ok(None);
    }
    peer_snapshot_from_configuration_entries(&state, members, services).map(Some)
}

/// sinomo:kv-configuration: Borrow both routing scopes from the native owner's same applied projection; this grants no publication authority.
pub(super) fn read_native_dfs_peer_configuration(
    cluster_paths: &ClusterPaths,
    state: &sinomo_core::ClusterBootstrapState,
    deadline: impl Into<Option<Instant>>,
) -> Result<(Vec<sinomo_core::kv::KvEntry>, Vec<sinomo_core::kv::KvEntry>), sinomo_dfs::DfsError> {
    let _configuration = tracing::trace_span!(target: "sinomo.perf",
        "dfs.peer_snapshot.configuration", stage = "dfs.peer_snapshot.configuration")
    .entered();
    let wal_paths = cluster_paths
        .kv_paths()
        .raft_wal_paths(&state.local_node_id);
    let read = sinomo_core::kv::with_cluster_kv_resident_read_projection_when_idle(
        &wal_paths,
        &state.local_node_id,
        deadline.into(),
        |projection| {
            let _entries = tracing::trace_span!(target: "sinomo.perf",
                "dfs.peer_snapshot.read_entries", stage = "dfs.peer_snapshot.read_entries")
            .entered();
            let members = projection.read_index_prefix_limited_by_payload_bytes(
                "/cluster/members/",
                sinomo_core::kv::CLUSTER_KV_RANGE_PREFIX_MAX_ENTRIES,
                sinomo_core::kv::CLUSTER_KV_RANGE_PREFIX_MAX_PAYLOAD_BYTES,
            )?;
            let services = projection.read_index_prefix_limited_by_payload_bytes(
                sinomo_core::service::CLUSTER_SERVICES_KV_PREFIX,
                sinomo_core::kv::CLUSTER_KV_RANGE_PREFIX_MAX_ENTRIES,
                sinomo_core::kv::CLUSTER_KV_RANGE_PREFIX_MAX_PAYLOAD_BYTES,
            )?;
            Ok::<_, KvError>((members, services))
        },
    )
    .ok_or_else(|| KvError::Busy {
        path: wal_paths.root.display().to_string(),
    })??;
    read.value.map_err(Into::into)
}

/// The peer set last derived for one node identity, with the exact entries it
/// was derived from.
struct DerivedPeerSnapshot {
    members: Vec<sinomo_core::kv::KvEntry>,
    services: Vec<sinomo_core::kv::KvEntry>,
    snapshot: DaemonDfsMessagePeerSnapshot,
}

/// Node identities whose derived peer set is kept. A daemon has one; a test
/// process hosts several nodes.
const DERIVED_PEER_SNAPSHOT_IDENTITIES: usize = 16;

fn derived_peer_snapshots() -> &'static std::sync::Mutex<std::collections::VecDeque<DerivedPeerSnapshot>> {
    static DERIVED: OnceLock<std::sync::Mutex<std::collections::VecDeque<DerivedPeerSnapshot>>> = OnceLock::new();
    DERIVED.get_or_init(Default::default)
}

#[cfg(test)]
pub(super) fn evict_derived_peers_for_test(snapshot: &DaemonDfsMessagePeerSnapshot) {
    derived_peer_snapshots().lock().unwrap().retain(|entry| {
        entry.snapshot.cluster_id != snapshot.cluster_id
            || entry.snapshot.local_node_id != snapshot.local_node_id
    });
}

fn cached_peer_snapshot(
    state: &sinomo_core::ClusterBootstrapState,
    members: &[sinomo_core::kv::KvEntry],
    services: &[sinomo_core::kv::KvEntry],
) -> Option<DaemonDfsMessagePeerSnapshot> {
    derived_peer_snapshots()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .find(|entry| {
            entry.snapshot.cluster_id == state.cluster_id
                && entry.snapshot.local_node_id == state.local_node_id
                && entry.members == members
                && entry.services == services
        })
        .map(|entry| entry.snapshot.clone())
}

/// The peer set is a pure function of the node identity and these entries, so
/// every message that reads unchanged membership and discovery entries reuses
/// the set derived from them instead of decoding each record again. The
/// entries are compared in full: a changed, added or removed record derives a
/// new set.
pub(super) fn peer_snapshot_from_configuration_entries(
    state: &sinomo_core::ClusterBootstrapState,
    members: Vec<sinomo_core::kv::KvEntry>,
    services: Vec<sinomo_core::kv::KvEntry>,
) -> Result<DaemonDfsMessagePeerSnapshot, sinomo_dfs::DfsError> {
    let _derive = tracing::trace_span!(target: "sinomo.perf",
        "dfs.peer_snapshot.derive", stage = "dfs.peer_snapshot.derive")
    .entered();
    if let Some(snapshot) = cached_peer_snapshot(state, &members, &services) {
        return Ok(snapshot);
    }
    let snapshot = derive_peer_snapshot_from_configuration_entries(state, &members, &services)?;
    let mut derived = derived_peer_snapshots()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    derived.retain(|entry| {
        entry.snapshot.cluster_id != state.cluster_id
            || entry.snapshot.local_node_id != state.local_node_id
    });
    if derived.len() >= DERIVED_PEER_SNAPSHOT_IDENTITIES {
        derived.pop_front();
    }
    derived.push_back(DerivedPeerSnapshot {
        members,
        services,
        snapshot: snapshot.clone(),
    });
    Ok(snapshot)
}

fn derive_peer_snapshot_from_configuration_entries(
    state: &sinomo_core::ClusterBootstrapState,
    members: &[sinomo_core::kv::KvEntry],
    services: &[sinomo_core::kv::KvEntry],
) -> Result<DaemonDfsMessagePeerSnapshot, sinomo_dfs::DfsError> {
    let members = members
        .iter()
        .map(|entry| entry.decode::<sinomo_core::ClusterMemberRecord>())
        .collect::<Result<Vec<_>, _>>()?;
    let mut peers = crate::cluster_service::dfs_provider_node_ids_from_current_entries(
        state, &members, services,
    )?;
    if !peers.contains(&state.local_node_id) {
        peers.push(state.local_node_id.clone());
        peers.sort();
    }
    Ok(DaemonDfsMessagePeerSnapshot {
        cluster_id: state.cluster_id.clone(),
        local_node_id: state.local_node_id.clone(),
        peer_node_ids: peers,
    })
}

/// Replica ingest and replay select physical storage, never outbound peers.
/// Reuse the existing resident owner's identity and routing DATA on that path;
/// its caller still performs the current authority/context/storage checks.
/// A cold owner uses the ordinary native routing read before initialization.
pub(super) async fn read_daemon_dfs_replica_owner_snapshot_before(
    cluster_paths: &ClusterPaths,
    runtime: &tokio::runtime::Handle,
    deadline: impl Into<Option<tokio::time::Instant>>,
) -> Result<Option<DaemonDfsMessagePeerSnapshot>, sinomo_dfs::DfsError> {
    let deadline: Option<tokio::time::Instant> = deadline.into();
    let state =
        match sinomo_core::cluster::read_cluster_state_without_kv_cached_shared(cluster_paths) {
            Ok(state) => state,
            Err(sinomo_core::network::NetworkError::ClusterOrphan) => return Ok(None),
            Err(error) => return Err(sinomo_dfs::DfsError::from_network(error)),
        };
    if let Some(root) = cluster_paths.root.parent() {
        let data_dir = SinomoDataDir::new(root);
        let live_host = registered_dfs_runtime_host(&data_dir)
            .map_err(|error| sinomo_dfs::DfsError::Network {
                message: error.to_string(),
            })?
            .is_some_and(|host| !host.shutting_down.is_cancelled());
        if live_host
            && let Some(slot) =
                daemon_dfs_message_service_cache().existing_root(&data_dir.root())?
            && let Ok(cache) = slot.try_lock()
            && let Some(entry) = cache.as_ref()
            && entry.resident_metadata_initialized
            && entry.signature.cluster_id == state.cluster_id
            && entry.signature.local_node_id == state.local_node_id
            && deadline.is_none_or(|deadline| tokio::time::Instant::now() < deadline)
        {
            return Ok(Some(DaemonDfsMessagePeerSnapshot {
                cluster_id: entry.signature.cluster_id.clone(),
                local_node_id: entry.signature.local_node_id.clone(),
                peer_node_ids: entry.peer_node_ids.clone(),
            }));
        }
    }
    read_daemon_dfs_message_peer_snapshot_before(cluster_paths, runtime, deadline).await
}

#[derive(Clone, Copy)]
pub(super) enum IngressPeerRouting {
    Canonical,
    ContentStage,
    NamespaceWrite,
}

impl IngressPeerRouting {
    pub(super) fn for_message(message: &crate::DfsNetworkMessage) -> Self {
        match message {
            crate::DfsNetworkMessage::StageBlob(_) => Self::ContentStage,
            crate::DfsNetworkMessage::NamespaceRequest(request)
                if matches!(
                    request.operation,
                    crate::DfsNamespaceOperation::WriteFile { .. }
                ) =>
            {
                Self::NamespaceWrite
            }
            _ => Self::Canonical,
        }
    }

    /// The shared transport can send follow-up work. Reuse its bounded peers
    /// only when the current publication still covers the exact inputs.
    fn published_peers(
        self,
        paths: &ClusterPaths,
        state: &sinomo_core::ClusterBootstrapState,
    ) -> Result<Option<DaemonDfsMessagePeerSnapshot>, crate::DfsError> {
        let _span = match self {
            Self::Canonical => return Ok(None),
            Self::ContentStage => tracing::trace_span!(target: "sinomo.perf",
                "dfs.peer_snapshot.stage_published", stage = "dfs.peer_snapshot.stage_published"),
            Self::NamespaceWrite => tracing::trace_span!(target: "sinomo.perf",
                "dfs.peer_snapshot.namespace_write_published", stage = "dfs.peer_snapshot.namespace_write_published"),
        }.entered();
        // A concurrent service checkout or an evicted derived peer list
        // does not withdraw the host's exact configuration publication.
        let key = authority_generation_key(paths, &state.cluster_id, &state.local_node_id);
        let Some(authority) = daemon_dfs_metadata_authority_generations().existing(&key)? else {
            return Ok(None);
        };
        let Some(config) = authority.routing_configuration_at_resident_revision() else {
            return Ok(None);
        };
        let (Some(members), Some(services)) = (
            config.entries("/cluster/members/"),
            config.entries(sinomo_core::service::CLUSTER_SERVICES_KV_PREFIX),
        ) else {
            return Ok(None);
        };
        if let Some(snapshot) = cached_peer_snapshot(state, members, services) {
            return Ok(Some(snapshot));
        }
        // The complete configuration can be larger than a routing
        // projection. Preserve the resident reader's per-prefix limits.
        for scope in [members, services] {
            if scope.len() > sinomo_core::kv::CLUSTER_KV_RANGE_PREFIX_MAX_ENTRIES
                || scope.iter().fold(0usize, |bytes, entry| {
                    bytes
                        .saturating_add(entry.key.len())
                        .saturating_add(entry.value.len())
                }) > sinomo_core::kv::CLUSTER_KV_RANGE_PREFIX_MAX_PAYLOAD_BYTES
            {
                return Ok(None);
            }
        }
        peer_snapshot_from_configuration_entries(state, members.to_vec(), services.to_vec())
            .map(Some)
    }
}

/// Join only the actual native owner's routing projection before DFS admission.
/// Both bounded prefixes come from one resident borrow. They grant no publication
/// authority; the same retained authority preflight follows before admission.
/// sinomo:kv-configuration: Read bounded peer membership and service routing from one canonical resident projection without opening, replaying, or falling back to a snapshot.
pub(crate) async fn read_daemon_dfs_message_peer_snapshot_before(
    cluster_paths: &ClusterPaths,
    runtime: &tokio::runtime::Handle,
    deadline: impl Into<Option<tokio::time::Instant>>,
) -> Result<Option<DaemonDfsMessagePeerSnapshot>, sinomo_dfs::DfsError> {
    read_daemon_dfs_ingress_peers(
        cluster_paths,
        runtime,
        deadline.into(),
        IngressPeerRouting::Canonical,
    )
    .await
}

pub(super) async fn read_daemon_dfs_ingress_peers(
    cluster_paths: &ClusterPaths,
    runtime: &tokio::runtime::Handle,
    deadline: Option<tokio::time::Instant>,
    routing: IngressPeerRouting,
) -> Result<Option<DaemonDfsMessagePeerSnapshot>, sinomo_dfs::DfsError> {
    // No deadline means the read waits for the resident Raft node to be idle:
    // the caller's budget or departure is the only other end of this wait.
    let state =
        match sinomo_core::cluster::read_cluster_state_without_kv_cached_shared(cluster_paths) {
            Ok(state) => state,
            Err(sinomo_core::network::NetworkError::ClusterOrphan) => return Ok(None),
            Err(error) => return Err(sinomo_dfs::DfsError::from_network(error)),
        };
    let data_root = cluster_paths
        .root
        .parent()
        .ok_or_else(|| sinomo_dfs::DfsError::Metadata {
            message: "DFS peer projection has no owning data directory".into(),
        })?;
    let data_dir = SinomoDataDir::new(data_root);
    let host = registered_dfs_runtime_host(&data_dir)
        .map_err(|error| sinomo_dfs::DfsError::Network {
            message: error.to_string(),
        })?
        .ok_or_else(|| sinomo_dfs::DfsError::Network {
            message: "DFS peer projection requires its registered native owner".into(),
        })?;
    if host.shutting_down.is_cancelled() {
        return Ok(None);
    }
    let owner =
        require_daemon_dfs_data_owner_lock(&DaemonPaths::new(&data_dir)).map_err(|error| {
            sinomo_dfs::DfsError::Network {
                message: error.to_string(),
            }
        })?;
    let peer_paths = cluster_paths.clone();
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    let task_owner = Arc::clone(&host);
    // Register the SAME blocking task before awaiting. A canceled caller must
    // not detach native/data-owner custody from the component's ordinary drain.
    let lookup = sinomo_core::service::observed_blocking_task("dfs.peer_snapshot", move || {
        let result = (|| -> Result<Option<DaemonDfsMessagePeerSnapshot>, sinomo_dfs::DfsError> {
            let published = routing.published_peers(&peer_paths, &state)?;
            let snapshot = match published {
                Some(snapshot) => snapshot,
                None => {
                    let (members, services) = read_native_dfs_peer_configuration(
                        &peer_paths,
                        &state,
                        deadline.map(tokio::time::Instant::into_std),
                    )?;
                    peer_snapshot_from_configuration_entries(&state, members, services)?
                }
            };
            if host.shutting_down.is_cancelled()
                || !registered_dfs_runtime_host(&data_dir)
                    .map_err(|error| sinomo_dfs::DfsError::Network {
                        message: error.to_string(),
                    })?
                    .is_some_and(|current| Arc::ptr_eq(&current, &host))
            {
                return Ok(None);
            }
            if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
                return Err(KvError::Busy {
                    path: peer_paths
                        .kv_paths()
                        .raft_wal_paths(&state.local_node_id)
                        .root
                        .display()
                        .to_string(),
                }
                .into());
            }
            Ok(Some(snapshot))
        })();
        drop(owner);
        drop(host);
        let _ = result_tx.send(result);
    });
    let task = runtime.spawn_blocking(lookup);
    task_owner.own_task(task);
    result_rx
        .await
        .map_err(|error| sinomo_dfs::DfsError::Network {
            message: format!("DFS native peer projection task did not return: {error}"),
        })?
}

pub(crate) fn schedule_daemon_dfs_message_deferred_work(
    tokio_runtime: &tokio::runtime::Handle,
    cluster_paths: &ClusterPaths,
    runtime: Arc<DaemonDfsDetachedSendRuntime>,
    mut worker: DfsNodeDetachedSendWorker,
) {
    #[cfg(test)]
    if let Some(data_root) = cluster_paths.root.parent() {
        crate::test_runtime::observe_checkpointed_background_repairs(
            &SinomoDataDir::new(data_root),
            &worker,
        );
    }
    if let Some(data_root) = cluster_paths.root.parent() {
        let data_dir = SinomoDataDir::new(data_root);
        let paths = DaemonPaths::new(&data_dir);
        let response_runtime = tokio_runtime.clone();
        worker.set_background_response_handler(move |message, original| {
            let request_id = match &message.message {
                sinomo_dfs::DfsNetworkMessage::RepairReplicaResponse(response) => {
                    format!("dfs_background_repair_{}", response.request_id)
                }
                sinomo_dfs::DfsNetworkMessage::FetchBlobResponse(response) => {
                    format!("dfs_background_fetch_{}", response.request_id)
                }
                _ => {
                    return Err(sinomo_dfs::DfsError::Network {
                        message: "background dispatch received an unmatched response family".into(),
                    });
                }
            };
            let command = DfsMessageCommand {
                request_id,
                routed_message: message,
            };
            handle_daemon_dfs_message_on_runtime_with_background_response(
                &paths,
                command,
                &response_runtime,
                original,
            )
            .map(|_| ())
            .map_err(|error| sinomo_dfs::DfsError::Network {
                message: error.to_string(),
            })
        });
    }
    let paths = cluster_paths.clone();
    schedule_daemon_dfs_message_deferred_work_with_policy_and_owner(
        tokio_runtime,
        runtime,
        worker,
        move || {
            sinomo_core::cluster::read_cluster_state_without_kv(&paths)
                .map(|state| daemon_dfs_offline_node_ids(&paths, &state))
                // Missing local status cannot exclude a target. The actual
                // send still enforces its ordinary admission and deadline.
                .unwrap_or_default()
        },
        dfs_runtime_host_for_cluster_paths(cluster_paths).ok(),
    );
}

#[cfg(test)]
pub(crate) fn schedule_daemon_dfs_message_deferred_work_with_policy(
    tokio_runtime: &tokio::runtime::Handle,
    runtime: Arc<DaemonDfsDetachedSendRuntime>,
    worker: DfsNodeDetachedSendWorker,
    deferred_target_node_ids: BTreeSet<NodeId>,
) {
    schedule_daemon_dfs_message_deferred_work_with_policy_and_owner(
        tokio_runtime,
        runtime,
        worker,
        move || deferred_target_node_ids.clone(),
        None,
    );
}

fn schedule_daemon_dfs_message_deferred_work_with_policy_and_owner(
    tokio_runtime: &tokio::runtime::Handle,
    runtime: Arc<DaemonDfsDetachedSendRuntime>,
    worker: DfsNodeDetachedSendWorker,
    resolve_targets: impl Fn() -> BTreeSet<NodeId> + Send + Sync + 'static,
    task_owner: Option<Arc<DfsRuntimeHost>>,
) {
    runtime.schedule_deferred_work_owned(
        worker,
        resolve_targets,
        DAEMON_DFS_PROMOTION_RETRY_DELAY,
        task_owner.clone(),
        move |task| {
            let task = tokio_runtime.spawn(task);
            if let Some(owner) = task_owner.as_ref() {
                owner.own_task(task);
            }
        },
    );
}

#[cfg(test)]
pub(crate) fn open_daemon_dfs_message_service_lane(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    local_node_id: &sinomo_core::node::NodeId,
    peer_node_ids: Vec<NodeId>,
    runtime: &tokio::runtime::Handle,
) -> Result<Arc<DaemonDfsMessageServiceLaneHandle>, sinomo_dfs::DfsError> {
    let content = open_daemon_native_content_store(data_dir)?;
    open_daemon_dfs_message_service_lane_with_content(
        data_dir,
        cluster_paths,
        local_node_id,
        peer_node_ids,
        runtime,
        content,
        None,
        None,
        Default::default(),
    )
}

pub(crate) fn open_daemon_dfs_message_service_lane_with_content(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    local_node_id: &sinomo_core::node::NodeId,
    peer_node_ids: Vec<NodeId>,
    runtime: &tokio::runtime::Handle,
    content: sinomo_dfs::LocalContentStore,
    authoritative_prefix: Option<sinomo_dfs::DfsAuthoritativePrefixProjection>,
    resident_metadata_scope: Option<DaemonDfsResidentMetadataScope>,
    cross_shard_namespace_locks: DfsCrossShardNamespaceLockRegistry,
) -> Result<Arc<DaemonDfsMessageServiceLaneHandle>, sinomo_dfs::DfsError> {
    let metadata_backend = if resident_metadata_scope.is_none() {
        let metadata_root = sinomo_dfs::default_dfs_metadata_shards_root(data_dir);
        let selected = publication_runtime_owner(&metadata_root)
            .map_err(|error| sinomo_dfs::DfsError::Metadata {
                message: error.to_string(),
            })?
            .map(|owner| owner.selected_original_data_layout())
            .transpose()
            .map_err(|error| sinomo_dfs::DfsError::Metadata {
                message: error.to_string(),
            })?
            .flatten();
        Some(if let Some(layout) = selected {
            // An empty native projection must not create an ordinary root
            // beneath an explicitly selected physical layout. The existing
            // maintenance owner retries on its normal topology/wake path.
            // This context selects a reader, never an assignment or authority.
            let projection = authoritative_prefix.as_ref().ok_or_else(|| {
                sinomo_dfs::DfsError::Metadata {
                    message: "selected native metadata lane awaits certified topology".into(),
                }
            })?;
            let shards = daemon_dfs_metadata_shards_from_authority_projection(
                projection,
                &sinomo_dfs::sifs_file_system_id(),
            )?;
            if shards.is_empty() {
                return Err(sinomo_dfs::DfsError::Metadata {
                    message: "selected native metadata lane awaits certified topology".into(),
                });
            }
            Box::new(sinomo_dfs::LocalShardedMetadataBackend::new_with_replica_repair_and_layout(
                metadata_root, shards, local_node_id, layout,
            )?) as Box<dyn sinomo_dfs::DfsMetadataBackend>
        } else {
            crate::selected_fixture::SelectedOriginalFixtureIdentity::reject_default_root(
                &metadata_root,
            )?;
            sinomo_dfs::open_cluster_aware_dfs_metadata_backend(data_dir, cluster_paths)?
        })
    } else {
        None
    };
    #[cfg(test)]
    record_daemon_dfs_test_message_service_lane_open(data_dir);
    let detached_send_runtime = daemon_dfs_detached_send_runtime(data_dir, cluster_paths)?;
    let (peer_transport, async_peer_transport) =
        daemon_dfs_peer_transports_on_runtime(data_dir, runtime);
    let transport = DfsNodeTransport::new_with_peer_transports_for_nodes_and_detached_state(
        local_node_id.clone(),
        peer_node_ids.clone(),
        peer_transport,
        async_peer_transport,
        sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
        detached_send_runtime.detached_state(),
    );
    let service = with_daemon_dfs_control_plane_on_runtime(
        NetworkedDfsService::new(transport, content)
            .with_cross_shard_namespace_lock_registry(cross_shard_namespace_locks)
            .with_stage_wakes(data_dir.clone()),
        cluster_paths,
        Some(runtime),
    );
    let mut service = match resident_metadata_scope.as_ref() {
        Some(scope) => match scope {
            DaemonDfsResidentMetadataScope::ExactShard(shard) => {
                service.with_resident_metadata_shard_backend_lazy(shard.checkout()?)?
            }
            DaemonDfsResidentMetadataScope::Global(backend) => {
                service.with_resident_sharded_metadata_backend_lazy(backend.checkout_global()?)?
            }
            DaemonDfsResidentMetadataScope::Shards(backend, shard_ids) => service
                .with_resident_sharded_metadata_backend_lazy(backend.checkout_shards(shard_ids)?)?,
        },
        None => {
            // Mutation lanes retain the filesystem catalog and durable namespace
            // guards without hydrating the complete metadata projection.
            service.with_boxed_metadata_backend_lazy(
                metadata_backend.expect("owned mutation lane opened a metadata backend"),
            )?
        }
    };
    // Synchronous quorum/handoff loops cannot observe Tokio task abortion.
    // Link the real host's stop signal once when constructing this lane so
    // their existing cooperative checks release admission during shutdown.
    if let Some(host) =
        registered_dfs_runtime_host(data_dir).map_err(|error| sinomo_dfs::DfsError::Network {
            message: error.to_string(),
        })?
    {
        service.add_cancellation(host.shutting_down.clone());
    }
    if resident_metadata_scope.is_some() {
        service.release_resident_metadata_backend()?;
    }
    Ok(Arc::new(DaemonDfsMessageServiceLaneHandle::new(
        DaemonDfsMessageServiceLane {
            service,
            peer_node_ids,
            resident_metadata_scope,
            needs_global_hydration: false,
        },
        detached_send_runtime,
    )))
}

pub(crate) fn open_daemon_dfs_message_content_read_lane_with_content(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    local_node_id: &sinomo_core::node::NodeId,
    peer_node_ids: Vec<NodeId>,
    runtime: &tokio::runtime::Handle,
    content: sinomo_dfs::LocalContentStore,
) -> Result<Arc<DaemonDfsMessageServiceLaneHandle>, sinomo_dfs::DfsError> {
    let detached_send_runtime = daemon_dfs_detached_send_runtime(data_dir, cluster_paths)?;
    let (peer_transport, async_peer_transport) =
        daemon_dfs_peer_transports_on_runtime(data_dir, runtime);
    let transport = DfsNodeTransport::new_with_peer_transports_for_nodes_and_detached_state(
        local_node_id.clone(),
        peer_node_ids.clone(),
        peer_transport,
        async_peer_transport,
        sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
        detached_send_runtime.detached_state(),
    );
    Ok(Arc::new(DaemonDfsMessageServiceLaneHandle::new(
        DaemonDfsMessageServiceLane {
            service: NetworkedDfsService::new(transport, content),
            peer_node_ids,
            resident_metadata_scope: None,
            needs_global_hydration: false,
        },
        detached_send_runtime,
    )))
}

pub(crate) struct DaemonDfsCommitPromotionRecovery {
    pub(super) detached_runtime: Arc<DaemonDfsDetachedSendRuntime>,
    pub(super) worker: DfsNodeDetachedSendWorker,
    pub(super) scan_result: Result<(), sinomo_dfs::DfsError>,
}

/// Rebuild the process-local promotion outbox after process startup or a
/// metadata storage/assignment transition, then prepare the detached worker.
/// Configuration policies and proof publication do not create another scan.
///
/// This uses a dedicated service that shares only detached identity state with
/// cached message lanes. The finite metadata scan runs under lifecycle
/// maintenance, but promotion RPCs are handed to the process-wide detached
/// worker instead of being drained while the cluster maintenance lease is held.
/// An offline replica can therefore delay only its own convergence; it cannot
/// fence another node out of unrelated cluster maintenance. An empty committed
/// shard topology is transient bootstrap state, so it leaves recovery
/// incomplete for the next maintenance tick.
pub(crate) fn prepare_daemon_dfs_commit_promotion_recovery(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    runtime: &tokio::runtime::Handle,
) -> Result<DaemonDfsCommitPromotionRecovery, sinomo_dfs::DfsError> {
    let cluster_state = sinomo_core::cluster::read_cluster_state_without_kv(cluster_paths)
        .map_err(daemon_dfs_network_error)?;
    let detached_send_runtime = daemon_dfs_detached_send_runtime_for_identity(
        data_dir,
        &cluster_state.cluster_id,
        &cluster_state.local_node_id,
    )?;
    let file_system = sinomo_dfs::distributed_sifs(cluster_state.local_node_id.clone());
    let authority = daemon_dfs_retained_metadata_authority_generation(
        detached_send_runtime.as_ref(),
        cluster_paths,
        &cluster_state.cluster_id,
        &cluster_state.local_node_id,
        Some(runtime),
    )?;
    let (authority_generation, storage_generation) = authority.lifecycle_generations()?;
    let recovery_scan_required =
        detached_send_runtime.recovery_scan_generation() != storage_generation;
    let control_plane = daemon_dfs_control_plane_client_on_runtime(cluster_paths, Some(runtime))
        .ok_or_else(|| sinomo_dfs::DfsError::Network {
            message: "DFS promotion recovery has no registered configuration client".into(),
        })?;
    let peer_node_ids =
        registered_dfs_runtime_peer_node_ids(control_plane.as_ref(), &cluster_state).map_err(
            |error| sinomo_dfs::DfsError::Network {
                message: error.to_string(),
            },
        )?;
    let open_recovery_service = || {
        let content = open_daemon_native_content_store(data_dir)?;
        let (peer_transport, async_peer_transport) =
            daemon_dfs_peer_transports_on_runtime(data_dir, runtime);
        let transport = DfsNodeTransport::new_with_peer_transports_for_nodes_and_detached_state(
            cluster_state.local_node_id.clone(),
            peer_node_ids.clone(),
            peer_transport,
            async_peer_transport,
            sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
            detached_send_runtime.detached_state(),
        );
        Ok::<_, sinomo_dfs::DfsError>(NetworkedDfsService::new(transport, content))
    };

    // Create the lightweight worker before scanning. It shares the outbox, so
    // work reconstructed below is visible without retaining the metadata-heavy
    // recovery service or draining network calls inline.
    let mut recovery_service = open_recovery_service()?;
    let worker = recovery_service.prepare_message_deferred_work();

    let recovery_scan_started = Instant::now();
    let mut scan_deferred_for_empty_topology = false;
    let scan_result = if recovery_scan_required {
        (|| {
            if sinomo_dfs::cluster_dfs_metadata_shards(cluster_paths, &file_system.file_system_id)?
                .is_empty()
            {
                scan_deferred_for_empty_topology = true;
                return Ok(());
            }
            let metadata_backend =
                sinomo_dfs::open_cluster_aware_dfs_metadata_backend(data_dir, cluster_paths)?;
            with_daemon_dfs_control_plane_on_runtime(
                open_recovery_service()?,
                cluster_paths,
                Some(runtime),
            )
            .with_boxed_metadata_backend_for_commit_promotion_recovery(metadata_backend)
            .map(|_| {
                // The durable scan is complete even when one target remains
                // offline. Its exact send stays in the shared outbox.
                if authority.storage_generation() == storage_generation {
                    detached_send_runtime.record_recovery_scan_generation(storage_generation);
                }
            })
        })()
    } else {
        Ok(())
    };
    let recovery_scan_ms = recovery_scan_started.elapsed().as_millis();

    // Return the worker even when the scan failed: it may have queued valid
    // work before encountering a later corrupt/unavailable record, and retained
    // ready work must not depend on a successful fresh scan. The caller drops
    // its local lifecycle and execution guards before waking the scheduler.
    let pending = worker.has_pending()?;
    daemon_dfs_perf_trace(format_args!(
        "commit-promotion-recovery authority_generation={} storage_generation={} scanned={} scan_deferred_empty_topology={} scan_ms={} prepared_pending={}",
        authority_generation,
        storage_generation,
        recovery_scan_required && !scan_deferred_for_empty_topology,
        scan_deferred_for_empty_topology,
        recovery_scan_ms,
        pending
    ));
    Ok(DaemonDfsCommitPromotionRecovery {
        detached_runtime: detached_send_runtime,
        worker,
        scan_result,
    })
}

pub(crate) fn daemon_dfs_message_uses_content_read_lane(command: &DfsMessageCommand) -> bool {
    sinomo_dfs::dfs_runtime_message_uses_content_read_lane(command)
}

/// Admit work whose complete metadata state is owned by one shard runtime.
///
/// Replica application is backend-contained. A namespace request carrying one
/// exact authority stamp reads or owns its durable request ledger, prepare
/// state, and replay state in that same shard; cross-shard jobs retain the
/// global shell.
/// A stamped routed write keeps its coordinator, pending-write and receipt
/// state in its shard lane's service. The replies to its transfers carry no
/// shard; one that returns on its own executes on the lane whose live write it
/// answers (`existing_transfer_response_service_lane`).
pub(crate) fn daemon_dfs_message_supports_exact_service_lane(command: &DfsMessageCommand) -> bool {
    sinomo_dfs::dfs_runtime_message_supports_exact_service_lane(command)
}

/// Prove that an exact admission can borrow the already-installed resident
/// generation. This check deliberately never opens a backend. A missing cache,
/// a topology edge, or a stale shard stamp falls back to global admission so
/// generation rollover and structured authority validation happen only after
/// all exact leases have drained.
pub(crate) fn daemon_dfs_message_cache_exact_admission_handle(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    key: &DaemonDfsMutationLaneKey,
    runtime: &tokio::runtime::Handle,
) -> Result<Option<ResidentLocalMetadataShardHandle>, sinomo_dfs::DfsError> {
    daemon_dfs_message_cache_exact_admission_handle_with(
        data_dir,
        cluster_paths,
        peer_snapshot,
        key,
        runtime,
        false,
    )
}

/// [`daemon_dfs_message_cache_exact_admission_handle`] for a blocking worker
/// that has just rolled the generation: it waits for a busy cache instead of
/// reading the miss as a reason to keep the global service.
fn daemon_dfs_message_cache_exact_admission_handle_waiting(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    key: &DaemonDfsMutationLaneKey,
    runtime: &tokio::runtime::Handle,
) -> Result<Option<ResidentLocalMetadataShardHandle>, sinomo_dfs::DfsError> {
    daemon_dfs_message_cache_exact_admission_handle_with(
        data_dir,
        cluster_paths,
        peer_snapshot,
        key,
        runtime,
        true,
    )
}

fn daemon_dfs_message_cache_exact_admission_handle_with(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    key: &DaemonDfsMutationLaneKey,
    runtime: &tokio::runtime::Handle,
    wait_for_cache: bool,
) -> Result<Option<ResidentLocalMetadataShardHandle>, sinomo_dfs::DfsError> {
    let metadata_authority_generation = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        &peer_snapshot.cluster_id,
        &peer_snapshot.local_node_id,
        Some(runtime),
    )?;
    let (observed_generation, contains_shard) =
        metadata_authority_generation.shard_projection_state(&key.file_system_id, &key.shard_id);
    if !contains_shard {
        return Ok(None);
    }

    let cache_wait_started =
        tracing::enabled!(target: "sinomo.dfs.perf", tracing::Level::TRACE).then(Instant::now);
    let Some(slot) = daemon_dfs_message_service_cache().existing_root(&data_dir.root())? else {
        return Ok(None);
    };
    // Eligibility is a cache-only optimization, including on async RPC workers.
    // A generation opener can hold this mutex while awaiting native KV work.
    // Waiting here can occupy every mobile worker and prevent that work from
    // completing. A busy cache must use the existing global-admission path.
    let cache = if wait_for_cache {
        slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?
    } else {
        match slot.try_lock() {
            Ok(cache) => cache,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(_)) => {
                return Err(daemon_dfs_cache_lock_error());
            }
        }
    };
    if let Some(started) = cache_wait_started {
        daemon_dfs_perf_trace(format_args!(
            "dfs-admission-cache-lock eligibility=exact elapsed_us={} node={} data_root={}",
            started.elapsed().as_micros(),
            peer_snapshot.local_node_id,
            data_dir.root().display()
        ));
    }
    let Some(entry) = cache.as_ref() else {
        return Ok(None);
    };
    entry.exact_admission_handle(
        peer_snapshot,
        &metadata_authority_generation,
        observed_generation,
        key,
    )
}

pub(crate) fn daemon_dfs_message_cache_exact_admission_handle_for_replica_context(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    context: &sinomo_dfs::DfsMetadataReplicaShardContext,
    runtime: &tokio::runtime::Handle,
) -> Result<Option<ResidentLocalMetadataShardHandle>, sinomo_dfs::DfsError> {
    if context.local_node_id != peer_snapshot.local_node_id {
        return Ok(None);
    }
    let metadata_authority_generation = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        &peer_snapshot.cluster_id,
        &peer_snapshot.local_node_id,
        Some(runtime),
    )?;
    let ((observed_generation, storage_generation), context_matches) =
        metadata_authority_generation.replica_context_lifecycle_state(context)?;
    if !context_matches {
        return Ok(None);
    }

    let cache_wait_started =
        tracing::enabled!(target: "sinomo.dfs.perf", tracing::Level::TRACE).then(Instant::now);
    let Some(slot) = daemon_dfs_message_service_cache().existing_root(&data_dir.root())? else {
        return Ok(None);
    };
    let cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    if let Some(started) = cache_wait_started {
        daemon_dfs_perf_trace(format_args!(
            "dfs-admission-cache-lock eligibility=replica elapsed_us={} node={} data_root={}",
            started.elapsed().as_micros(),
            peer_snapshot.local_node_id,
            data_dir.root().display()
        ));
    }
    let Some(entry) = cache.as_ref() else {
        return Ok(None);
    };
    entry.replica_admission_handle(
        peer_snapshot,
        &metadata_authority_generation,
        &DaemonDfsMessageServiceSignature {
            cluster_id: peer_snapshot.cluster_id.clone(),
            local_node_id: peer_snapshot.local_node_id.clone(),
            metadata_authority_generation: observed_generation,
            metadata_storage_generation: storage_generation,
        },
        context,
    )
}

/// The cross-shard namespace guards shared by every served lane of this
/// node's current message cache entry, when that entry exists.
pub(crate) fn daemon_dfs_message_cache_cross_shard_namespace_locks(
    data_dir: &SinomoDataDir,
) -> Result<Option<DfsCrossShardNamespaceLockRegistry>, sinomo_dfs::DfsError> {
    let Some(slot) = daemon_dfs_message_service_cache().existing_root(&data_dir.root())? else {
        return Ok(None);
    };
    let cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    Ok(cache
        .as_ref()
        .map(|entry| entry.cross_shard_namespace_locks.clone()))
}

pub(crate) fn daemon_dfs_message_cache_exact_admission_is_current(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    key: &DaemonDfsMutationLaneKey,
    runtime: &tokio::runtime::Handle,
    #[cfg(test)] observed_command: Option<&DfsMessageCommand>,
) -> Result<bool, sinomo_dfs::DfsError> {
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::ExactLaneCacheAccess,
            observed_command,
            None,
        )?;
    }
    Ok(daemon_dfs_message_cache_exact_admission_handle(
        data_dir,
        cluster_paths,
        peer_snapshot,
        key,
        runtime,
    )?
    .is_some())
}

/// [`daemon_dfs_message_cache_exact_admission_is_current`] for a background
/// owner on a blocking worker. It waits for a busy cache: another request
/// holding the cache for its own lookup is not evidence that the generation
/// is stale.
pub(crate) fn daemon_dfs_message_cache_exact_admission_is_current_waiting(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    key: &DaemonDfsMutationLaneKey,
    runtime: &tokio::runtime::Handle,
) -> Result<bool, sinomo_dfs::DfsError> {
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::ExactLaneCacheAccess,
            None,
            None,
        )?;
    }
    Ok(daemon_dfs_message_cache_exact_admission_handle_waiting(
        data_dir,
        cluster_paths,
        peer_snapshot,
        key,
        runtime,
    )?
    .is_some())
}

/// Admit a stamped namespace lookup to an exact lane only when both its full
/// authority stamp and every routed path match the retained committed
/// topology, and the exact shard backend is already resident.
///
/// The warm requirement keeps the first read after daemon start on the global
/// compatibility service. That cold path may initialize the one resident
/// generation, but it must not create and hydrate a new exact-shard service
/// merely because an unvalidated wire stamp names a shard id.
pub(crate) fn daemon_dfs_message_cache_exact_namespace_read_admission_is_current(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    command: &sinomo_dfs::DfsNamespaceCommand,
    runtime: &tokio::runtime::Handle,
    #[cfg(test)] observed_command: Option<&DfsMessageCommand>,
) -> Result<bool, sinomo_dfs::DfsError> {
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::ExactLaneCacheAccess,
            observed_command,
            None,
        )?;
    }
    let [stamped] = command.authority_shards.as_slice() else {
        return Ok(false);
    };
    if stamped.primary_node_id != peer_snapshot.local_node_id {
        return Ok(false);
    }
    let metadata_authority_generation = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        &peer_snapshot.cluster_id,
        &peer_snapshot.local_node_id,
        Some(runtime),
    )?;
    let (observed_generation, stamp_matches) =
        metadata_authority_generation.namespace_read_stamp_state(command)?;
    if !stamp_matches {
        return Ok(false);
    }

    let cache_wait_started =
        tracing::enabled!(target: "sinomo.dfs.perf", tracing::Level::TRACE).then(Instant::now);
    let Some(slot) = daemon_dfs_message_service_cache().existing_root(&data_dir.root())? else {
        return Ok(false);
    };
    let cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    if let Some(started) = cache_wait_started {
        daemon_dfs_perf_trace(format_args!(
            "dfs-admission-cache-lock eligibility=namespace elapsed_us={} node={} data_root={}",
            started.elapsed().as_micros(),
            peer_snapshot.local_node_id,
            data_dir.root().display()
        ));
    }
    let Some(entry) = cache.as_ref() else {
        return Ok(false);
    };
    entry.exact_namespace_read_admission_is_current(
        peer_snapshot,
        &metadata_authority_generation,
        observed_generation,
        command,
    )
}

#[cfg(test)]
pub(crate) fn daemon_dfs_cached_resident_metadata_shard_handle(
    data_dir: &SinomoDataDir,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    file_system_id: &DfsFileSystemId,
    shard_id: &DfsMetadataShardId,
    cluster_paths: &ClusterPaths,
    runtime: &tokio::runtime::Handle,
) -> Result<ResidentLocalMetadataShardHandle, sinomo_dfs::DfsError> {
    let key = DaemonDfsMutationLaneKey {
        file_system_id: file_system_id.clone(),
        shard_id: shard_id.clone(),
    };
    // The blocking fixture already holds global admission. Do not
    // interpret concurrent use of the cache mutex as a generation change.
    let handle = daemon_dfs_message_cache_exact_admission_handle_waiting(
        data_dir,
        cluster_paths,
        peer_snapshot,
        &key,
        runtime,
    )?
    .ok_or_else(|| sinomo_dfs::DfsError::Metadata {
        message: format!(
            "resident DFS metadata generation is not current for filesystem {file_system_id} shard {}",
            shard_id.0
        ),
    })?;
    Ok(handle)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum DaemonDfsMessageLaneKind {
    MutationGlobal,
    MutationExact(DaemonDfsMutationLaneKey),
    /// The shard lane's routed-write service, admitted on the same lane.
    MutationExactWrite(DaemonDfsMutationLaneKey),
    /// A several-lane admission's service, leased exactly those shards.
    MutationShards(Vec<DaemonDfsMutationLaneKey>),
    ContentRead,
}

fn try_daemon_dfs_global_message_lane(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    runtime: &tokio::runtime::Handle,
    entry: &mut DaemonDfsMessageServiceCacheEntry,
) -> Result<Arc<DaemonDfsMessageServiceLaneHandle>, DaemonDfsAuthorityPreExecutionError> {
    if let Some(lane) = entry.primary_service.as_ref() {
        return Ok(Arc::clone(lane));
    }
    let resident_scope = entry
        .resident_metadata_backend
        .clone()
        .map(DaemonDfsResidentMetadataScope::Global);
    let lane = open_daemon_dfs_message_service_lane_with_content(
        data_dir,
        cluster_paths,
        &entry.signature.local_node_id,
        entry.peer_node_ids.clone(),
        runtime,
        entry.content_store.clone(),
        Some(
            entry
                .metadata_authority_generation
                .load_complete_prefix_for_generation(entry.signature.metadata_authority_generation)
                .ok_or_else(|| {
                    daemon_dfs_stale_authority(
                        &entry.metadata_authority_generation,
                        entry.signature.metadata_authority_generation,
                    )
                })?,
        ),
        resident_scope,
        entry.cross_shard_namespace_locks.clone(),
    )?;
    entry.primary_service = Some(Arc::clone(&lane));
    Ok(lane)
}

pub(crate) fn daemon_dfs_message_cache_entry<'a>(
    cache: &'a mut Option<DaemonDfsMessageServiceCacheEntry>,
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
    allow_generation_rollover: bool,
) -> Result<&'a mut DaemonDfsMessageServiceCacheEntry, sinomo_dfs::DfsError> {
    let cache_key = data_dir.root();
    let peer_node_ids = &peer_snapshot.peer_node_ids;
    let metadata_authority_generation = match cache.as_ref() {
        Some(entry)
            if entry.signature.cluster_id == peer_snapshot.cluster_id
                && entry.signature.local_node_id == peer_snapshot.local_node_id =>
        {
            Arc::clone(&entry.metadata_authority_generation)
        }
        _ => daemon_dfs_metadata_authority_generation_for_identity(
            cluster_paths,
            &peer_snapshot.cluster_id,
            &peer_snapshot.local_node_id,
            Some(runtime),
        )?,
    };
    let (authority_generation, storage_generation) =
        metadata_authority_generation.lifecycle_generations()?;
    let signature = DaemonDfsMessageServiceSignature {
        cluster_id: peer_snapshot.cluster_id.clone(),
        local_node_id: peer_snapshot.local_node_id.clone(),
        metadata_authority_generation: authority_generation,
        metadata_storage_generation: storage_generation,
    };
    let generation_changed = cache
        .as_ref()
        .is_some_and(|entry| entry.signature != signature);
    let storage_changed = cache
        .as_ref()
        .is_some_and(|entry| !entry.signature.shares_metadata_storage(&signature));
    if cache.as_ref().is_none() || (storage_changed && allow_generation_rollover) {
        // Release the superseded backend-bearing lanes before opening their
        // replacement, while retaining the one process-local content store.
        let (content_store, retained_metadata_backend, retained_namespace_locks) =
            match cache.take() {
                Some(entry) => {
                    let same_owner = entry.signature.cluster_id == signature.cluster_id
                        && entry.signature.local_node_id == signature.local_node_id
                        && Arc::ptr_eq(
                            &entry.metadata_authority_generation,
                            &metadata_authority_generation,
                        );
                    (
                        entry.content_store,
                        same_owner
                            .then_some(entry.resident_metadata_backend)
                            .flatten(),
                        same_owner.then_some(entry.cross_shard_namespace_locks),
                    )
                }
                None => (open_daemon_native_content_store(data_dir)?, None, None),
            };
        tracing::info!(
            data_root = %cache_key.display(),
            metadata_authority_generation = signature.metadata_authority_generation,
            peer_count = peer_node_ids.len(),
            "opened bounded daemon DFS message service cache generation"
        );
        cache.replace(DaemonDfsMessageServiceCacheEntry {
            signature,
            metadata_authority_generation,
            peer_node_ids: peer_node_ids.clone(),
            content_store,
            // This predecessor is unusable until the current retained cut
            // rebuilds its router and validates every unchanged shard slot.
            resident_metadata_backend: retained_metadata_backend,
            resident_metadata_initialized: false,
            write_intent_maintenance_scan: Arc::new(Default::default()),
            maintenance_progress: Arc::new(Default::default()),
            // The same owner keeps its guards: the next global hydration
            // replaces those of every shard it reads, and a shard whose copy
            // is closed keeps the guards replica ingest installed for it.
            cross_shard_namespace_locks: retained_namespace_locks.unwrap_or_default(),
            primary_service: None,
            exact_shard_services: BTreeMap::new(),
            exact_write_services: BTreeMap::new(),
            multi_shard_services: BTreeMap::new(),
            content_read_service: None,
        });
    } else if generation_changed && allow_generation_rollover {
        // Global admission fences the old authority generation. Keep the same
        // resident stores, repair ownership and service lanes for configuration
        // and proof updates; their control-plane clients consume exact deltas.
        cache.as_mut().expect("existing cache entry").signature = signature;
    } else if generation_changed {
        // An authority observer may advance while an exact-shard operation is
        // already admitted on the prior generation. Never open a replacement
        // beside that live capability. The next globally admitted command (or
        // maintenance pass) performs the rollover after every exact lease has
        // drained.
        tracing::debug!(
            data_root = %cache_key.display(),
            observed_generation = signature.metadata_authority_generation,
            retained_generation = cache.as_ref()
                .map(|entry| entry.signature.metadata_authority_generation)
                .unwrap_or_default(),
            "deferred daemon DFS resident generation rollover until global admission"
        );
    }

    let entry = cache
        .as_mut()
        .expect("daemon DFS message cache entry inserted");
    entry.peer_node_ids.clone_from(peer_node_ids);
    if allow_generation_rollover {
        rebind_daemon_dfs_resident_switched_shards(entry, None);
    }
    Ok(entry)
}

/// Bring the resident router up to the current publication for shards on the
/// write-set protocol whose configuration changed without a storage change
/// (a takeover, rotation handoff, recruit or removal that keeps this node's
/// placement): their stores are rebound in place instead of reopened.
///
/// With `only` unset the caller holds the global admission, so no exact lease
/// is live. With `only` set the caller holds that lane, the one lease that may
/// use its shard's slot, and only that filesystem's shard is rebound; every
/// other shard's router entry and slot are left to their own lanes. A slot
/// still in use is left for a later access. Returns false when there is no
/// resident publication to rebind from, a selected slot was left behind or the
/// rebind failed.
fn rebind_daemon_dfs_resident_switched_shards(
    entry: &DaemonDfsMessageServiceCacheEntry,
    only: Option<&DaemonDfsMutationLaneKey>,
) -> bool {
    if !entry.resident_metadata_initialized {
        return false;
    }
    let Some(resident) = entry.resident_metadata_backend.as_ref() else {
        return false;
    };
    let snapshot = entry.metadata_authority_generation.configuration_snapshot();
    let Some(entries) =
        snapshot.entries(crate::metadata_authority_runtime::DFS_METADATA_AUTHORITY_PREFIX)
    else {
        return false;
    };
    let active = daemon_dfs_switched_shards_to_rebind(entries, only);
    match resident.rebind_switched_shards(&active) {
        Ok(0) => true,
        Ok(deferred) => {
            tracing::debug!(
                target: "sinomo.dfs",
                deferred,
                "resident write-set shards left for a later rebind"
            );
            false
        }
        Err(error) => {
            tracing::warn!(
                target: "sinomo.dfs",
                %error,
                "resident write-set shard rebind failed"
            );
            false
        }
    }
}

/// The shards on the write-set protocol in `entries` (a publication's
/// metadata-authority entries), each with the handoff its proof key says
/// completed. With `only` set, just the shard of that lane: shard ids repeat
/// across filesystems, so both the filesystem and the shard must match.
pub(super) fn daemon_dfs_switched_shards_to_rebind(
    entries: &[sinomo_core::kv::KvEntry],
    only: Option<&DaemonDfsMutationLaneKey>,
) -> Vec<(sinomo_dfs::DfsMetadataShardConfig, Option<String>)> {
    let value = |key: &str| {
        entries
            .binary_search_by(|entry| entry.key.as_str().cmp(key))
            .ok()
            .map(|index| &entries[index])
    };
    let mut active = Vec::new();
    for (file_system_id, shards) in
        crate::metadata_authority_projection::metadata_shard_index_from_authority_entries(entries)
    {
        let (Ok(shards), Ok(file_system_id)) =
            (shards, file_system_id.parse::<crate::DfsFileSystemId>())
        else {
            continue;
        };
        for shard in shards {
            if only.is_some_and(|only| {
                only.file_system_id != file_system_id || only.shard_id.0 != shard.shard_id
            }) {
                continue;
            }
            let write_set = value(&crate::metadata_shard_write_set_key(
                &file_system_id,
                &shard.shard_id,
            ));
            if crate::metadata_shard_write_set_state(
                &shard,
                write_set.map(|entry| entry.value.as_slice()),
            )
            .switched()
            .is_none()
            {
                continue;
            }
            let completed_handoff_id = value(&crate::metadata_shard_membership_handoff_proof_key(
                &file_system_id,
                &shard.shard_id,
            ))
            .and_then(|entry| {
                entry
                    .decode::<crate::DfsMetadataShardMembershipHandoffProof>()
                    .ok()
            })
            .map(|proof| proof.handoff_id);
            active.push((shard, completed_handoff_id));
        }
    }
    active
}

/// Bring `context`'s shard up to the current publication in place for a
/// peer's answer that holds the shard's exact lane, without the global fence.
///
/// A takeover, rotation handoff, recruit or removal that keeps this node's
/// placement leaves the storage lifecycle unchanged, so the resident store
/// stays; only the router's copy of that one shard's configuration is behind.
/// Waiting for a global writer to rebind it would queue the answer behind
/// local exact work, which may itself be waiting on the peer this answer
/// serves. Generation rollover, a storage change and the first resident open
/// keep the global path: this returns false for each of them.
pub(crate) fn rebind_daemon_dfs_resident_shard_for_answer(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    context: &sinomo_dfs::DfsMetadataReplicaShardContext,
    runtime: &tokio::runtime::Handle,
) -> Result<bool, sinomo_dfs::DfsError> {
    if context.local_node_id != peer_snapshot.local_node_id {
        return Ok(false);
    }
    let metadata_authority_generation = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        &peer_snapshot.cluster_id,
        &peer_snapshot.local_node_id,
        Some(runtime),
    )?;
    let ((observed_generation, storage_generation), context_matches) =
        metadata_authority_generation.replica_context_lifecycle_state(context)?;
    if !context_matches {
        return Ok(false);
    }
    let Some(slot) = daemon_dfs_message_service_cache().existing_root(&data_dir.root())? else {
        return Ok(false);
    };
    let cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    let Some(entry) = cache.as_ref() else {
        return Ok(false);
    };
    let current_signature = DaemonDfsMessageServiceSignature {
        cluster_id: peer_snapshot.cluster_id.clone(),
        local_node_id: peer_snapshot.local_node_id.clone(),
        metadata_authority_generation: observed_generation,
        metadata_storage_generation: storage_generation,
    };
    if !Arc::ptr_eq(
        &entry.metadata_authority_generation,
        &metadata_authority_generation,
    ) || !entry.signature.shares_metadata_storage(&current_signature)
    {
        return Ok(false);
    }
    Ok(rebind_daemon_dfs_resident_switched_shards(
        entry,
        Some(&DaemonDfsMutationLaneKey {
            file_system_id: context.shard.file_system_id.clone(),
            shard_id: DfsMetadataShardId::new(context.shard.shard_id.clone()),
        }),
    ))
}

/// Complete or join the metadata-authority refresh before an async owner
/// hands work to synchronous lane/cache code. The generation is revalidated
/// after the await, so callers never mistake a proof for a topology
/// generation which advanced while the request was in flight.
///
/// The wait ends with the authority's publication, not at a deadline: its
/// owners are maintenance turns, which run for no caller, and the turn's
/// shutdown ends it. The authority's refresh owner re-sends a failed
/// refresh until one lands.
pub(crate) async fn warm_daemon_dfs_metadata_authority_for_identity_async(
    cluster_paths: &ClusterPaths,
    cluster_id: &sinomo_core::Id,
    local_node_id: &NodeId,
    runtime: &tokio::runtime::Handle,
) -> Result<DaemonDfsMetadataAuthorityPreflight, sinomo_dfs::DfsError> {
    let authority_generation = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        cluster_id,
        local_node_id,
        Some(runtime),
    )?;
    warm_daemon_dfs_metadata_authority_before_deadline(authority_generation, None).await
}

/// The caller owns one projection budget across native reads, generation
/// replans and reactive owner handoffs. Shared readiness remains deadline-free.
pub(crate) async fn warm_daemon_dfs_metadata_authority_before_deadline(
    authority_generation: Arc<DaemonDfsMetadataAuthorityGeneration>,
    deadline: impl Into<Option<tokio::time::Instant>>,
) -> Result<DaemonDfsMetadataAuthorityPreflight, sinomo_dfs::DfsError> {
    warm_daemon_dfs_metadata_projection_before_deadline(authority_generation, deadline, true).await
}

async fn warm_daemon_dfs_metadata_projection_before_deadline(
    authority_generation: Arc<DaemonDfsMetadataAuthorityGeneration>,
    deadline: impl Into<Option<tokio::time::Instant>>,
    require_write_configuration: bool,
) -> Result<DaemonDfsMetadataAuthorityPreflight, sinomo_dfs::DfsError> {
    let deadline: Option<tokio::time::Instant> = deadline.into();
    let timeout_authority = Arc::clone(&authority_generation);
    let expected_generation = authority_generation.generation();
    let warm = async move {
        for replan in 0..=2 {
            let expected_generation = authority_generation.generation();
            let proof = authority_generation
                .ensure_complete_prefix_for_generation_async(expected_generation)
                .await;
            if proof.is_some() && require_write_configuration {
                // The shared refresh publishes its filesystem prefix before the
                // complete configuration bundle. Join that same owner before
                // handing a supposedly ready service to synchronous execution.
                // This await retains the caller's original deadline and replan cap.
                authority_generation
                    .ensure_write_configuration_ready_async()
                    .await?;
            }
            if proof.is_some() && authority_generation.generation() == expected_generation {
                return Ok(DaemonDfsMetadataAuthorityPreflight {
                    authority: authority_generation,
                    generation: expected_generation,
                });
            }
            if authority_generation.generation() == expected_generation || replan == 2 {
                return Err(
                    daemon_dfs_stale_authority(&authority_generation, expected_generation)
                        .into_dfs_error(),
                );
            }
            // Only a superseded expected generation replans here. An unavailable
            // current proof remains an error; the existing refresh owner owns I/O.
        }
        unreachable!("bounded authority preflight always returns")
    };
    // Without a deadline the warm waits for the projection's own publication
    // or failure; the caller's departure drops this future.
    let Some(deadline) = deadline else {
        return warm.await;
    };
    tokio::time::timeout_at(deadline, warm).await.map_err(|_| {
        let current_generation = timeout_authority.generation();
        let current_ready = timeout_authority.retained_complete_prefix_revision_for_generation(current_generation).is_some();
        sinomo_dfs::DfsError::Network {
                message: format!("DFS metadata authority preflight projection deadline elapsed (expected_generation={expected_generation} current_generation={current_generation} current_ready={current_ready})"),
        }
    })?
}

/// Replica ingestion consumes the exact current filesystem/shard proof, not
/// placement-provider configuration used to author new writes. Its existing
/// physical-store/context checks remain mandatory. Cold initialization still
/// uses the general retained-authority check and full preflight on typed retry.
pub(super) async fn warm_daemon_dfs_replica_authority_for_peer_snapshot_before(
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
    deadline: impl Into<Option<tokio::time::Instant>>,
) -> Result<DaemonDfsMetadataAuthorityPreflight, sinomo_dfs::DfsError> {
    let authority = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        &peer_snapshot.cluster_id,
        &peer_snapshot.local_node_id,
        Some(runtime),
    )?;
    warm_daemon_dfs_metadata_projection_before_deadline(authority, deadline, false).await
}

pub(crate) async fn warm_daemon_dfs_metadata_authority_for_peer_snapshot_async(
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
) -> Result<DaemonDfsMetadataAuthorityPreflight, sinomo_dfs::DfsError> {
    warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
        cluster_paths,
        peer_snapshot,
        runtime,
        tokio::time::Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
        #[cfg(test)]
        None,
    )
    .await
}

pub(crate) async fn warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
    deadline: impl Into<Option<tokio::time::Instant>>,
    #[cfg(test)] observed_command: Option<&DfsMessageCommand>,
) -> Result<DaemonDfsMetadataAuthorityPreflight, sinomo_dfs::DfsError> {
    let authority = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        &peer_snapshot.cluster_id,
        &peer_snapshot.local_node_id,
        Some(runtime),
    )?;
    #[cfg(test)]
    let _ = observed_command;
    warm_daemon_dfs_metadata_authority_before_deadline(authority, deadline).await
}

/// Open the default-DFS lifecycle backend from an already completed authority
/// preflight. This function is intentionally synchronous and retained-only: it
/// may run while global DFS admission is held, so it must never initiate
/// network I/O or enter an owner-runtime bridge.
pub(super) fn try_daemon_dfs_resident_metadata_backend_after_preflight(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    preflight: &DaemonDfsMetadataAuthorityPreflight,
    runtime: &tokio::runtime::Handle,
) -> Result<Option<ResidentLocalShardedMetadataBackend>, DaemonDfsAuthorityPreExecutionError> {
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::BeforeResidentPreflight,
            None,
            Some(preflight),
        )?;
    }
    let expected_generation = preflight.generation;
    daemon_dfs_require_retained_authority(&preflight.authority, expected_generation)?;

    let operation = if crate::service_trace::dfs_perf_trace_enabled() {
        data_dir.root().display().to_string()
    } else {
        String::new()
    };
    let mut timing = crate::service_trace::DfsPhaseTimer::new(&operation);
    timing.mark("resident-cache-wait-started");
    let slot = daemon_dfs_message_service_cache().root(&data_dir.root())?;
    let (signature, retained_backend) = {
        let mut cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
        timing.mark("resident-cache-acquired");
        let entry = daemon_dfs_message_cache_entry(
            &mut cache,
            data_dir,
            cluster_paths,
            peer_snapshot,
            runtime,
            true,
        )?;
        if entry.signature.metadata_authority_generation != expected_generation
            || preflight.authority.generation() != expected_generation
            || !Arc::ptr_eq(&entry.metadata_authority_generation, &preflight.authority)
        {
            return Err(daemon_dfs_stale_authority(
                &preflight.authority,
                expected_generation,
            ));
        }
        if entry.resident_metadata_initialized {
            daemon_dfs_require_retained_authority(&preflight.authority, expected_generation)?;
            return Ok(entry.resident_metadata_backend.clone());
        }
        (
            entry.signature.clone(),
            entry.resident_metadata_backend.clone(),
        )
    };
    timing.mark("resident-cache-released");
    // The caller owns the existing global initialization admission. Keep the
    // predecessor published while opening/reconfiguring its SAME owner; no
    // root-cache mutex is held across physical opens or their writer waits.
    let projection = preflight
        .authority
        .retained_complete_prefix_for_generation(expected_generation)
        .ok_or_else(|| daemon_dfs_stale_authority(&preflight.authority, expected_generation))?;
    timing.mark("resident-backend-open-started");
    let prepared = try_open_daemon_dfs_resident_metadata_backend_from_authority_projection(
        data_dir,
        &signature.local_node_id,
        &preflight.authority,
        expected_generation,
        &projection,
        retained_backend,
    )?;
    timing.mark("resident-backend-open-completed");
    daemon_dfs_require_retained_authority(&preflight.authority, expected_generation)?;
    let mut cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    let entry = cache
        .as_mut()
        .ok_or_else(|| daemon_dfs_stale_authority(&preflight.authority, expected_generation))?;
    if entry.signature != signature
        || entry.resident_metadata_initialized
        || !Arc::ptr_eq(&entry.metadata_authority_generation, &preflight.authority)
    {
        return Err(daemon_dfs_stale_authority(
            &preflight.authority,
            expected_generation,
        ));
    }
    entry.resident_metadata_backend = prepared;
    entry.resident_metadata_initialized = true;
    Ok(entry.resident_metadata_backend.clone())
}

/// Only retained-proof rejection before service execution carries this type.
/// Backend, codec and storage failures remain terminal even if authority also
/// changes while the failing operation runs.
#[derive(Debug)]
pub(super) enum DaemonDfsAuthorityPreExecutionError {
    AuthorityPreflightStale(DaemonDfsAuthorityPreflightStale),
    Failed(sinomo_dfs::DfsError),
}

#[derive(Clone, Copy, Debug)]
pub(super) struct DaemonDfsAuthorityPreflightStale {
    pub(super) expected_generation: u64,
    pub(super) current_generation: u64,
    pub(super) current_ready: bool,
}

impl From<sinomo_dfs::DfsError> for DaemonDfsAuthorityPreExecutionError {
    fn from(error: sinomo_dfs::DfsError) -> Self {
        Self::Failed(error)
    }
}

impl From<sinomo_dfs::MetadataBackendError> for DaemonDfsAuthorityPreExecutionError {
    fn from(error: sinomo_dfs::MetadataBackendError) -> Self {
        Self::Failed(error.into())
    }
}

impl From<sinomo_dfs::ContentStoreError> for DaemonDfsAuthorityPreExecutionError {
    fn from(error: sinomo_dfs::ContentStoreError) -> Self {
        Self::Failed(error.into())
    }
}

impl DaemonDfsAuthorityPreExecutionError {
    pub(super) fn into_dfs_error(self) -> sinomo_dfs::DfsError {
        match self {
            Self::AuthorityPreflightStale(stale) => stale.into_dfs_error(),
            Self::Failed(error) => error,
        }
    }
}

impl DaemonDfsAuthorityPreflightStale {
    pub(super) fn into_dfs_error(self) -> sinomo_dfs::DfsError {
        sinomo_dfs::DfsError::Network {
            message: format!(
                "DFS metadata authority advanced after async preflight of generation {} (current_generation={} current_ready={})",
                self.expected_generation, self.current_generation, self.current_ready,
            ),
        }
    }
}

pub(super) fn daemon_dfs_record_authority_replan(
    data_dir: &SinomoDataDir,
    owner: &'static str,
    replan: usize,
    stale: DaemonDfsAuthorityPreflightStale,
) -> Result<(), sinomo_dfs::DfsError> {
    tracing::trace!(target: "sinomo.dfs.perf", owner, replan, maximum = 2,
        data_root = %data_dir.root().display(),
        expected_generation = stale.expected_generation,
        current_generation = stale.current_generation, current_ready = stale.current_ready,
        "DFS authority preexecution replan");
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::BeforeAuthorityRefresh { owner, replan },
            None,
            None,
        )?;
    }
    Ok(())
}

pub(super) fn daemon_dfs_stale_authority(
    authority: &Arc<DaemonDfsMetadataAuthorityGeneration>,
    expected_generation: u64,
) -> DaemonDfsAuthorityPreExecutionError {
    let current_generation = authority.generation();
    DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(DaemonDfsAuthorityPreflightStale {
        expected_generation,
        current_generation,
        current_ready: authority
            .retained_complete_prefix_revision_for_generation(current_generation)
            .is_some()
            && matches!(
                authority.write_configuration_readiness(),
                Ok(crate::DfsWriteConfigurationReadiness::Ready(_))
            ),
    })
}

pub(super) fn daemon_dfs_require_retained_authority(
    authority: &Arc<DaemonDfsMetadataAuthorityGeneration>,
    expected_generation: u64,
) -> Result<(), DaemonDfsAuthorityPreExecutionError> {
    if authority
        .retained_complete_prefix_revision_for_generation(expected_generation)
        .is_none()
    {
        return Err(daemon_dfs_stale_authority(authority, expected_generation));
    }
    // A shared refresh publishes the filesystem prefix before its complete
    // configuration. The last preeffect fence must reject that partial cut,
    // even when an ordinary revision catch-up leaves authority generation equal.
    match authority
        .write_configuration_readiness()
        .map_err(DaemonDfsAuthorityPreExecutionError::Failed)?
    {
        crate::DfsWriteConfigurationReadiness::Pending => {
            Err(daemon_dfs_stale_authority(authority, expected_generation))
        }
        crate::DfsWriteConfigurationReadiness::Ready(_) => authority
            .retained_complete_prefix_revision_for_generation(expected_generation)
            .map(|_| ())
            .ok_or_else(|| daemon_dfs_stale_authority(authority, expected_generation)),
    }
}

// Read-only observation of the actual fence, never an admission capability.
#[cfg(test)]
pub(crate) fn test_retained_authority_admission_is_ready(
    authority: &Arc<DaemonDfsMetadataAuthorityGeneration>,
    generation: u64,
) -> bool {
    daemon_dfs_require_retained_authority(authority, generation).is_ok()
}

impl DaemonDfsMetadataAuthorityPreflight {
    pub(super) fn for_admission(&self, admission: &DaemonDfsMutationAdmission) -> Self {
        let generation = self.authority.generation();
        if self.admits_retained_generation(&self.authority, generation, admission.is_global()) {
            Self {
                authority: Arc::clone(&self.authority),
                generation,
            }
        } else {
            self.clone()
        }
    }

    pub(super) fn admits_retained_generation(
        &self,
        authority: &Arc<DaemonDfsMetadataAuthorityGeneration>,
        generation: u64,
        allow_generation_rollover: bool,
    ) -> bool {
        // Global admission drains the prior exact leases and may select a
        // successor that became ready while this request waited. Consume only
        // its retained proof here: cache/lane selection must not perform I/O.
        Arc::ptr_eq(authority, &self.authority)
            && authority.generation() == generation
            && (allow_generation_rollover || generation == self.generation)
            && daemon_dfs_require_retained_authority(authority, generation).is_ok()
    }
}

/// This outcome exists only before any command is handed to its service lane.
/// It must never classify arbitrary errors returned after command execution.
enum DaemonDfsMessageLaneSelection {
    Ready(Arc<DaemonDfsMessageServiceLaneHandle>, Duration),
    /// A reply that returned on its own is owned by this shard lane's write
    /// service; it may run there under that lane rather than the global writer.
    OwnedByWriteLane(
        Arc<DaemonDfsMessageServiceLaneHandle>,
        Duration,
        DaemonDfsMutationLaneKey,
    ),
    AuthorityPreflightStale(DaemonDfsAuthorityPreflightStale),
}

pub(crate) fn daemon_dfs_message_lane(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
    kind: DaemonDfsMessageLaneKind,
    allow_generation_rollover: bool,
    metadata_authority_preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
) -> Result<(Arc<DaemonDfsMessageServiceLaneHandle>, Duration), sinomo_dfs::DfsError> {
    match select_daemon_dfs_message_lane(
        data_dir,
        cluster_paths,
        peer_snapshot,
        runtime,
        kind,
        allow_generation_rollover,
        metadata_authority_preflight,
        None,
        #[cfg(test)]
        None,
    )? {
        DaemonDfsMessageLaneSelection::Ready(lane, wait)
        | DaemonDfsMessageLaneSelection::OwnedByWriteLane(lane, wait, _) => Ok((lane, wait)),
        DaemonDfsMessageLaneSelection::AuthorityPreflightStale(stale) => {
            Err(stale.into_dfs_error())
        }
    }
}

#[cfg(test)]
pub(super) fn daemon_dfs_message_lane_with_typed_preflight_for_test(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
    kind: DaemonDfsMessageLaneKind,
    allow_generation_rollover: bool,
    metadata_authority_preflight: &DaemonDfsMetadataAuthorityPreflight,
) -> Result<Arc<DaemonDfsMessageServiceLaneHandle>, DaemonDfsAuthorityPreExecutionError> {
    match try_select_daemon_dfs_message_lane(
        data_dir,
        cluster_paths,
        peer_snapshot,
        runtime,
        kind,
        allow_generation_rollover,
        Some(metadata_authority_preflight),
        None,
        None,
    )? {
        DaemonDfsMessageLaneSelection::Ready(lane, _)
        | DaemonDfsMessageLaneSelection::OwnedByWriteLane(lane, _, _) => Ok(lane),
        DaemonDfsMessageLaneSelection::AuthorityPreflightStale(stale) => {
            Err(DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale))
        }
    }
}

fn select_daemon_dfs_message_lane(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
    kind: DaemonDfsMessageLaneKind,
    allow_generation_rollover: bool,
    metadata_authority_preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
    response_command: Option<&DfsMessageCommand>,
    #[cfg(test)] observed_command: Option<&DfsMessageCommand>,
) -> Result<DaemonDfsMessageLaneSelection, sinomo_dfs::DfsError> {
    match try_select_daemon_dfs_message_lane(
        data_dir,
        cluster_paths,
        peer_snapshot,
        runtime,
        kind,
        allow_generation_rollover,
        metadata_authority_preflight,
        response_command,
        #[cfg(test)]
        observed_command,
    ) {
        Ok(selection) => Ok(selection),
        Err(DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale)) => Ok(
            DaemonDfsMessageLaneSelection::AuthorityPreflightStale(stale),
        ),
        Err(DaemonDfsAuthorityPreExecutionError::Failed(error)) => Err(error),
    }
}

/// The shard-lane service an exact command runs on: a routed write uses the
/// lane's write service, every other exact command its namespace service.
pub(crate) fn daemon_dfs_exact_lane_kind(
    command: &DfsMessageCommand,
    key: DaemonDfsMutationLaneKey,
) -> DaemonDfsMessageLaneKind {
    if matches!(
        &command.routed_message.message,
        sinomo_dfs::DfsNetworkMessage::DistributedWriteRequest(_)
            | sinomo_dfs::DfsNetworkMessage::ExclusiveCreateRequest(_)
            | sinomo_dfs::DfsNetworkMessage::RetainedWriteRequest(_)
            | sinomo_dfs::DfsNetworkMessage::NamespaceRequest(sinomo_dfs::DfsNamespaceCommand {
                operation: sinomo_dfs::DfsNamespaceOperation::WriteFile { .. },
                ..
            })
    ) || crate::runtime_message::dfs_runtime_message_is_transfer_response(command)
    {
        DaemonDfsMessageLaneKind::MutationExactWrite(key)
    } else {
        DaemonDfsMessageLaneKind::MutationExact(key)
    }
}

/// Initialize or roll the resident generation for an exact mutation whose
/// lane missed the cache, without executing it. The caller holds the global
/// admission for this roll only. Returns whether the mutation's lane is
/// current afterwards; a stale preflight or stamp is not.
fn roll_daemon_dfs_resident_generation_for_exact_mutation(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
    kind: DaemonDfsMessageLaneKind,
    preflight: &DaemonDfsMetadataAuthorityPreflight,
) -> Result<bool, sinomo_dfs::DfsError> {
    let keys = match kind.clone() {
        DaemonDfsMessageLaneKind::MutationExact(key)
        | DaemonDfsMessageLaneKind::MutationExactWrite(key) => vec![key],
        DaemonDfsMessageLaneKind::MutationShards(keys) => keys,
        _ => return Ok(false),
    };
    match select_daemon_dfs_message_lane(
        data_dir,
        cluster_paths,
        peer_snapshot,
        runtime,
        kind,
        true,
        Some(preflight),
        None,
        #[cfg(test)]
        None,
    )? {
        DaemonDfsMessageLaneSelection::Ready(..)
        | DaemonDfsMessageLaneSelection::OwnedByWriteLane(..) => {}
        DaemonDfsMessageLaneSelection::AuthorityPreflightStale(_) => return Ok(false),
    }
    for key in &keys {
        if daemon_dfs_message_cache_exact_admission_handle_waiting(
            data_dir,
            cluster_paths,
            peer_snapshot,
            key,
            runtime,
        )?
        .is_none()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn try_select_daemon_dfs_message_lane(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
    kind: DaemonDfsMessageLaneKind,
    allow_generation_rollover: bool,
    metadata_authority_preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
    response_command: Option<&DfsMessageCommand>,
    #[cfg(test)] observed_command: Option<&DfsMessageCommand>,
) -> Result<DaemonDfsMessageLaneSelection, DaemonDfsAuthorityPreExecutionError> {
    let cache_lock_wait_started = Instant::now();
    let slot = daemon_dfs_message_service_cache().root(&data_dir.root())?;
    let mut cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    let cache_lock_wait = cache_lock_wait_started.elapsed();
    let entry = daemon_dfs_message_cache_entry(
        &mut cache,
        data_dir,
        cluster_paths,
        peer_snapshot,
        runtime,
        allow_generation_rollover,
    )?;
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::BeforePreflightFence,
            observed_command,
            metadata_authority_preflight,
        )?;
    }
    if let Some(preflight) = metadata_authority_preflight
        && !preflight.admits_retained_generation(
            &entry.metadata_authority_generation,
            entry.signature.metadata_authority_generation,
            allow_generation_rollover,
        )
    {
        return Err(daemon_dfs_stale_authority(
            &preflight.authority,
            preflight.generation,
        ));
    }
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::AfterPreflightFence,
            observed_command,
            metadata_authority_preflight,
        )?;
    }
    if matches!(
        &kind,
        DaemonDfsMessageLaneKind::MutationExact(_)
            | DaemonDfsMessageLaneKind::MutationExactWrite(_)
            | DaemonDfsMessageLaneKind::MutationShards(_)
            | DaemonDfsMessageLaneKind::MutationGlobal
    ) && !entry.resident_metadata_initialized
    {
        entry.resident_metadata_backend =
            try_open_daemon_dfs_resident_metadata_backend_for_authority_generation(
                data_dir,
                &entry.signature.local_node_id,
                &entry.metadata_authority_generation,
                entry.signature.metadata_authority_generation,
                entry.resident_metadata_backend.take(),
            )?;
        entry.resident_metadata_initialized = true;
    }
    if matches!(&kind, DaemonDfsMessageLaneKind::MutationGlobal)
        && let Some(command) = response_command
        && crate::runtime_message::dfs_runtime_message_is_transfer_response(command)
    {
        let mut candidates = Vec::new();
        let write_lanes = entry
            .exact_write_services
            .iter()
            .map(|(key, lane)| (key.clone(), Arc::clone(lane)))
            .collect::<Vec<_>>();
        if let Some(resident) = entry.resident_metadata_backend.as_ref() {
            for (key, lane) in entry
                .exact_write_services
                .iter()
                .chain(&entry.exact_shard_services)
            {
                let config = resident.shard_config(&key.shard_id)?;
                if config.file_system_id != key.file_system_id {
                    return Err(sinomo_dfs::DfsError::Metadata {
                        message: "cached transfer owner has a different filesystem scope".into(),
                    }
                    .into());
                }
                candidates.push((config, Arc::clone(lane)));
            }
        }
        let authority = Arc::clone(&entry.metadata_authority_generation);
        let generation = entry.signature.metadata_authority_generation;
        drop(cache);
        let owner =
            crate::runtime_message::existing_transfer_response_service_lane(&candidates, command)?;
        daemon_dfs_require_retained_authority(&authority, generation)?;
        if let Some(owner) = owner {
            if let Some((key, _)) = write_lanes
                .iter()
                .find(|(_, lane)| Arc::ptr_eq(lane, &owner))
            {
                return Ok(DaemonDfsMessageLaneSelection::OwnedByWriteLane(
                    owner,
                    cache_lock_wait,
                    key.clone(),
                ));
            }
            return Ok(DaemonDfsMessageLaneSelection::Ready(owner, cache_lock_wait));
        }
        // Unmatched/restarted responses keep the existing conservative global
        // recovery path. No missing transfer state is turned into NotSent.
        return try_select_daemon_dfs_message_lane(
            data_dir,
            cluster_paths,
            peer_snapshot,
            runtime,
            kind,
            allow_generation_rollover,
            metadata_authority_preflight,
            None,
            #[cfg(test)]
            observed_command,
        );
    }
    let lane_kind = kind.clone();
    let lane = match kind {
        DaemonDfsMessageLaneKind::MutationExact(key)
        | DaemonDfsMessageLaneKind::MutationExactWrite(key)
            if entry.resident_metadata_backend.is_some() =>
        {
            let write_service =
                matches!(&lane_kind, DaemonDfsMessageLaneKind::MutationExactWrite(_));
            let services = if write_service {
                &entry.exact_write_services
            } else {
                &entry.exact_shard_services
            };
            if let Some(lane) = services.get(&key) {
                Arc::clone(lane)
            } else {
                let resident = entry
                    .resident_metadata_backend
                    .as_ref()
                    .expect("exact resident lane checked above");
                let shard = match resident.scope_shard(&key.file_system_id, &key.shard_id) {
                    Ok(shard) => shard,
                    Err(error) if allow_generation_rollover => {
                        tracing::debug!(
                            file_system_id = %key.file_system_id,
                            shard_id = %key.shard_id.0,
                            reason = %error,
                            "falling back to globally admitted DFS service validation for a stale exact-shard stamp"
                        );
                        let lane = try_daemon_dfs_global_message_lane(
                            data_dir,
                            cluster_paths,
                            runtime,
                            entry,
                        )?;
                        daemon_dfs_require_retained_authority(
                            &entry.metadata_authority_generation,
                            entry.signature.metadata_authority_generation,
                        )?;
                        return Ok(DaemonDfsMessageLaneSelection::Ready(lane, cache_lock_wait));
                    }
                    Err(error) => return Err(error.into()),
                };
                let lane = open_daemon_dfs_message_service_lane_with_content(
                    data_dir,
                    cluster_paths,
                    &entry.signature.local_node_id,
                    entry.peer_node_ids.clone(),
                    runtime,
                    entry.content_store.clone(),
                    Some(
                        entry
                            .metadata_authority_generation
                            .load_complete_prefix_for_generation(
                                entry.signature.metadata_authority_generation,
                            )
                            .ok_or_else(|| {
                                daemon_dfs_stale_authority(
                                    &entry.metadata_authority_generation,
                                    entry.signature.metadata_authority_generation,
                                )
                            })?,
                    ),
                    Some(DaemonDfsResidentMetadataScope::ExactShard(shard)),
                    entry.cross_shard_namespace_locks.clone(),
                )?;
                if write_service {
                    entry.exact_write_services.insert(key, Arc::clone(&lane));
                } else {
                    entry.exact_shard_services.insert(key, Arc::clone(&lane));
                }
                lane
            }
        }
        DaemonDfsMessageLaneKind::MutationShards(keys)
            if entry.resident_metadata_backend.is_some() =>
        {
            if let Some(lane) = entry.multi_shard_services.get(&keys) {
                Arc::clone(lane)
            } else {
                let resident = entry
                    .resident_metadata_backend
                    .clone()
                    .expect("several-shard resident lane checked above");
                let shard_ids = keys
                    .iter()
                    .map(|key| key.shard_id.clone())
                    .collect::<std::collections::BTreeSet<_>>();
                let lane = open_daemon_dfs_message_service_lane_with_content(
                    data_dir,
                    cluster_paths,
                    &entry.signature.local_node_id,
                    entry.peer_node_ids.clone(),
                    runtime,
                    entry.content_store.clone(),
                    Some(
                        entry
                            .metadata_authority_generation
                            .load_complete_prefix_for_generation(
                                entry.signature.metadata_authority_generation,
                            )
                            .ok_or_else(|| {
                                daemon_dfs_stale_authority(
                                    &entry.metadata_authority_generation,
                                    entry.signature.metadata_authority_generation,
                                )
                            })?,
                    ),
                    Some(DaemonDfsResidentMetadataScope::Shards(resident, shard_ids)),
                    entry.cross_shard_namespace_locks.clone(),
                )?;
                entry.multi_shard_services.insert(keys, Arc::clone(&lane));
                lane
            }
        }
        DaemonDfsMessageLaneKind::MutationExact(_)
        | DaemonDfsMessageLaneKind::MutationExactWrite(_)
        | DaemonDfsMessageLaneKind::MutationShards(_)
        | DaemonDfsMessageLaneKind::MutationGlobal => {
            try_daemon_dfs_global_message_lane(data_dir, cluster_paths, runtime, entry)?
        }
        DaemonDfsMessageLaneKind::ContentRead => {
            if let Some(lane) = entry.content_read_service.as_ref() {
                Arc::clone(lane)
            } else {
                let lane = open_daemon_dfs_message_content_read_lane_with_content(
                    data_dir,
                    cluster_paths,
                    &entry.signature.local_node_id,
                    entry.peer_node_ids.clone(),
                    runtime,
                    entry.content_store.clone(),
                )?;
                entry.content_read_service = Some(Arc::clone(&lane));
                lane
            }
        }
    };
    if !matches!(lane_kind, DaemonDfsMessageLaneKind::ContentRead) {
        daemon_dfs_require_retained_authority(
            &entry.metadata_authority_generation,
            entry.signature.metadata_authority_generation,
        )?;
    }
    tracing::trace!(
        data_root = %data_dir.root().display(),
        lane = ?lane_kind,
        "selected bounded daemon DFS service lane"
    );
    Ok(DaemonDfsMessageLaneSelection::Ready(lane, cache_lock_wait))
}

pub(crate) fn daemon_dfs_message_content_store(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    runtime: &tokio::runtime::Handle,
    #[cfg(test)] observed_command: Option<&DfsMessageCommand>,
) -> Result<sinomo_dfs::LocalContentStore, sinomo_dfs::DfsError> {
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::ContentStoreCacheAccess,
            observed_command,
            None,
        )?;
    }
    let slot = daemon_dfs_message_service_cache().root(&data_dir.root())?;
    let mut cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
    let entry = daemon_dfs_message_cache_entry(
        &mut cache,
        data_dir,
        cluster_paths,
        peer_snapshot,
        runtime,
        false,
    )?;
    Ok(entry.content_store.clone())
}

/// Pre-execution replans retain the unexecuted command and quarantine capability.
/// A prepared write continuation instead retains its exact native digest and
/// unknown result; it can only resume recovery after a committed write-set change.
pub(super) enum DaemonDfsMessageDispatchAttempt {
    Complete(Option<DaemonDfsMessageCommandProcessResult>),
    RemoteNamespacePhase(
        DfsMessageCommand,
        Box<crate::source_adoption::RemoteNamespacePhase>,
    ),
    AuthorityPreflightStale(Box<DaemonDfsUnexecutedMessage>),
    /// The initial exact inline write found no open, certified cut.
    /// Nothing has been bound and no content has been received.
    PrepareInlineWrite(
        Box<(
            DfsMessageCommand,
            Option<DaemonDfsMetadataAuthorityPreflight>,
        )>,
    ),
    ExchangeInline(
        Box<(
            DfsMessageCommand,
            Box<StoredContent>,
            Option<DaemonDfsMetadataAuthorityPreflight>,
        )>,
    ),
    PrepareContent(
        Box<(
            DfsMessageCommand,
            Box<crate::inline_preparation::ContentWork>,
            Option<DaemonDfsMetadataAuthorityPreflight>,
        )>,
    ),
    WaitForContent(
        Box<(
            DfsMessageCommand,
            Option<sinomo_dfs::ContentStoreQuarantinedBlob>,
            crate::inline_preparation::InlineWait,
        )>,
    ),
    /// An unexecuted reply owned by a shard lane's write service.
    ReadmitOnWriteLane(Box<DaemonDfsUnexecutedReply>),
    WriteSetPending {
        command: Box<DfsMessageCommand>,
        prepared: crate::runtime_message::DfsPreparedWriteContinuation,
        write_set: crate::DfsMetadataShardWriteSet,
        result: Result<Box<DaemonDfsMessageCommandProcessResult>, crate::DfsError>,
    },
}

pub(super) struct DaemonDfsUnexecutedReply {
    command: DfsMessageCommand,
    preingested_blob: Option<sinomo_dfs::ContentStoreQuarantinedBlob>,
    key: DaemonDfsMutationLaneKey,
}

// Only the rare retry path allocates this owned payload. Healthy dispatch does
// not enlarge its return value to hold another complete wire command.
pub(super) struct DaemonDfsUnexecutedMessage {
    stale: DaemonDfsAuthorityPreflightStale,
    command: DfsMessageCommand,
    preingested_blob: Option<sinomo_dfs::ContentStoreQuarantinedBlob>,
}

#[tracing::instrument(target = "sinomo.perf", level = "trace", skip_all,
    fields(stage = "dfs.content.fetch_authorization", view = tracing::field::Empty))]
pub(super) fn prepare_daemon_dfs_verified_blob_fetch(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer: &DaemonDfsMessagePeerSnapshot,
    command: &DfsMessageCommand,
    preflight: &DaemonDfsMetadataAuthorityPreflight,
    runtime: &tokio::runtime::Handle,
) -> Result<Option<crate::service_fetch_transfer::VerifiedDfsBlobFetch>, sinomo_dfs::DfsError> {
    let sinomo_dfs::DfsNetworkMessage::FetchBlob(fetch) = &command.routed_message.message else {
        return Ok(None);
    };
    if command.routed_message.target_node_id != peer.local_node_id {
        return Ok(None);
    }
    let Some(stamped) = fetch.authority_shard.as_ref() else {
        return Ok(None);
    };
    let Some(topology) = preflight
        .authority
        .retained_complete_prefix_for_generation(preflight.generation)
    else {
        return Ok(None);
    };
    let shards =
        daemon_dfs_metadata_shards_from_authority_projection(&topology, &stamped.file_system_id)?;
    if !shards.contains(stamped)
        || (stamped.primary_node_id != peer.local_node_id
            && !stamped.replica_node_ids.contains(&peer.local_node_id))
    {
        return Ok(None);
    }
    let lane = match select_daemon_dfs_message_lane(
        data_dir,
        cluster_paths,
        peer,
        runtime,
        DaemonDfsMessageLaneKind::ContentRead,
        false,
        Some(preflight),
        None,
        #[cfg(test)]
        None,
    )? {
        DaemonDfsMessageLaneSelection::Ready(lane, _)
        | DaemonDfsMessageLaneSelection::OwnedByWriteLane(lane, _, _) => lane,
        DaemonDfsMessageLaneSelection::AuthorityPreflightStale(_) => return Ok(None),
    };
    let key = DaemonDfsMutationLaneKey {
        file_system_id: stamped.file_system_id.clone(),
        shard_id: sinomo_dfs::DfsMetadataShardId(stamped.shard_id.clone()),
    };
    let resident = daemon_dfs_message_cache_exact_admission_handle(
        data_dir,
        cluster_paths,
        peer,
        &key,
        runtime,
    )?
    .map(|handle| handle.try_checkout_open())
    .transpose()?
    .flatten();
    tracing::Span::current().record(
        "view",
        if resident.is_some() {
            "resident"
        } else {
            "inspection"
        },
    );
    // A maintenance owner may have checked out the shard. Preserve the guarded
    // inspection path in that case; a content read must not wait for the owner
    // whose progress can itself require this fetch.
    let verified = match crate::local_state::with_current_owned_dfs_shard_inspection(
        data_dir,
        &sinomo_dfs::DfsMetadataShardId(stamped.shard_id.clone()),
        resident.as_ref(),
        |backend| {
            let Ok(lane) = lane.try_lock() else {
                return Ok(None);
            };
            lane.service.verify_immutable_blob_fetch(
                backend,
                &command.routed_message.source_node_id,
                fetch,
                stamped,
                &shards,
            )
        },
    ) {
        Ok(verified) => verified.flatten(),
        Err(_) => return Ok(None), // Uncertified observational state stays global.
    };
    if preflight
        .authority
        .retained_complete_prefix_revision_for_generation(preflight.generation)
        .is_none()
    {
        return Ok(None);
    }
    Ok(verified)
}

#[cfg(test)]
pub(super) fn attempt_daemon_dfs_message_command_on_runtime(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    command: DfsMessageCommand,
    preingested_blob: Option<sinomo_dfs::ContentStoreQuarantinedBlob>,
    verified_fetch: Option<crate::service_fetch_transfer::VerifiedDfsBlobFetch>,
    execution_scope: &DfsMessageExecutionScope,
    allow_exact_service_lane: bool,
    allow_generation_rollover: bool,
    metadata_authority_preflight: Option<DaemonDfsMetadataAuthorityPreflight>,
    peer_snapshot_elapsed: Duration,
    mutation_admission: &mut Option<DaemonDfsMutationAdmission>,
    runtime: &tokio::runtime::Handle,
    traceparent: Option<String>,
) -> Result<DaemonDfsMessageDispatchAttempt, sinomo_dfs::DfsError> {
    attempt_daemon_dfs_message_command_with_remote_phase(
        data_dir,
        cluster_paths,
        peer_snapshot,
        command,
        preingested_blob,
        verified_fetch,
        execution_scope,
        allow_exact_service_lane,
        allow_generation_rollover,
        metadata_authority_preflight,
        peer_snapshot_elapsed,
        mutation_admission,
        runtime,
        traceparent,
        None,
        None,
        None,
        None,
        false,
        false,
        None,
        false,
        &mut None,
    )
}

fn attempt_daemon_dfs_message_command_with_remote_phase(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    command: DfsMessageCommand,
    preingested_blob: Option<sinomo_dfs::ContentStoreQuarantinedBlob>,
    verified_fetch: Option<crate::service_fetch_transfer::VerifiedDfsBlobFetch>,
    execution_scope: &DfsMessageExecutionScope,
    allow_exact_service_lane: bool,
    allow_generation_rollover: bool,
    metadata_authority_preflight: Option<DaemonDfsMetadataAuthorityPreflight>,
    peer_snapshot_elapsed: Duration,
    mutation_admission: &mut Option<DaemonDfsMutationAdmission>,
    runtime: &tokio::runtime::Handle,
    traceparent: Option<String>,
    completed_phase: Option<crate::source_adoption::CompletedRemoteNamespacePhase>,
    stage_shard: Option<ResidentLocalMetadataShardHandle>,
    prepared_write: Option<crate::DfsPreparedOperationDigest>,
    placement: Option<crate::placement::PlacementAdmission>,
    retain_write: bool,
    readmit_owned_replies: bool,
    served: Option<&sinomo_dfs::DfsServedRequestScope>,
    try_inline_genesis: bool,
    stored: &mut Option<InlineWrite>,
) -> Result<DaemonDfsMessageDispatchAttempt, sinomo_dfs::DfsError> {
    // One message's execution reads the prepared body it publishes many times:
    // admission, preparation, the authority round and the commit each validate
    // the record. The body is immutable, so it is hashed once for all of them.
    let _prepared_payload_validation =
        crate::metadata_records::PreparedPayloadValidationScope::enter();
    let trace_started = Instant::now();
    match check_daemon_dfs_genesis_before_effects(
        data_dir,
        peer_snapshot,
        &command,
        metadata_authority_preflight.as_ref(),
        try_inline_genesis,
    ) {
        Ok(true) => {}
        Ok(false) => {
            return Ok(DaemonDfsMessageDispatchAttempt::PrepareInlineWrite(
                Box::new((command, metadata_authority_preflight)),
            ));
        }
        Err(DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale)) => {
            return Ok(DaemonDfsMessageDispatchAttempt::AuthorityPreflightStale(
                Box::new(DaemonDfsUnexecutedMessage {
                    stale,
                    command,
                    preingested_blob,
                }),
            ));
        }
        Err(DaemonDfsAuthorityPreExecutionError::Failed(error)) => return Err(error),
    }
    // Daemon startup owns data-directory initialization. Repeating its six
    // create_dir_all calls here turns every routed DFS message into layout I/O.
    let is_read_only = verified_fetch.is_some() || dfs_message_is_read_only_request(&command);
    let use_content_read_lane =
        verified_fetch.is_some() || daemon_dfs_message_uses_content_read_lane(&command);
    let request_id = command.request_id.clone();
    let source_node_id = command.routed_message.source_node_id.clone();
    let target_node_id = command.routed_message.target_node_id.clone();
    let frame_id = command.routed_message.frame_id;
    let message_id = command.routed_message.message_id;
    let message_kind = daemon_dfs_message_kind(&command.routed_message.message);
    daemon_dfs_perf_trace(format_args!(
        "dfs-message-dispatch-start request={} kind={} source={} target={} frame_id={} message_id={} read_lane={} content_lane={}",
        request_id,
        message_kind,
        source_node_id,
        target_node_id,
        frame_id,
        message_id,
        is_read_only,
        use_content_read_lane
    ));
    let peer_snapshot_ms = peer_snapshot_elapsed.as_millis();
    if command.routed_message.target_node_id != peer_snapshot.local_node_id {
        return Err(sinomo_dfs::DfsError::Network {
            message: format!(
                "dfs message target {} does not match local node {}",
                command.routed_message.target_node_id, peer_snapshot.local_node_id
            ),
        });
    }
    let peer_node_ids = peer_snapshot.peer_node_ids.clone();
    let cache_select_started = Instant::now();
    let lane_kind = if use_content_read_lane {
        DaemonDfsMessageLaneKind::ContentRead
    } else if let Some(keys) = mutation_admission
        .as_ref()
        .and_then(|admission| admission.exact_shards())
    {
        DaemonDfsMessageLaneKind::MutationShards(keys.to_vec())
    } else if allow_exact_service_lane
        && let Some(key) = DaemonDfsMutationLaneKey::from_scope(execution_scope)
    {
        daemon_dfs_exact_lane_kind(&command, key)
    } else {
        DaemonDfsMessageLaneKind::MutationGlobal
    };
    let selection = select_daemon_dfs_message_lane(
        data_dir,
        cluster_paths,
        peer_snapshot,
        runtime,
        lane_kind,
        allow_generation_rollover,
        metadata_authority_preflight.as_ref(),
        mutation_admission
            .as_ref()
            .filter(|admission| admission.is_global())
            .map(|_| &command),
        #[cfg(test)]
        Some(&command),
    )?;
    let (service_lane_handle, cache_lock_wait) = match selection {
        DaemonDfsMessageLaneSelection::Ready(lane, wait) => (lane, wait),
        // A reply that completes a write's W commits it and waits on its
        // members. Run it under its owner's shard lane, not this global
        // writer, which would close this node to their own operations'
        // answers while it waits.
        DaemonDfsMessageLaneSelection::OwnedByWriteLane(_, _, key) if readmit_owned_replies => {
            return Ok(DaemonDfsMessageDispatchAttempt::ReadmitOnWriteLane(
                Box::new(DaemonDfsUnexecutedReply {
                    command,
                    preingested_blob,
                    key,
                }),
            ));
        }
        DaemonDfsMessageLaneSelection::OwnedByWriteLane(lane, wait, _) => (lane, wait),
        DaemonDfsMessageLaneSelection::AuthorityPreflightStale(stale) => {
            return Ok(DaemonDfsMessageDispatchAttempt::AuthorityPreflightStale(
                Box::new(DaemonDfsUnexecutedMessage {
                    stale,
                    command,
                    preingested_blob,
                }),
            ));
        }
    };
    let cache_select = cache_select_started.elapsed();

    #[cfg(any(test, feature = "test-support"))]
    let execution_test_hook = daemon_dfs_pre_dispatch_test_hook(data_dir);
    #[cfg(any(test, feature = "test-support"))]
    let observed_command = execution_test_hook.as_ref().map(|_| command.clone());
    #[cfg(test)]
    struct CreatePrepareTestHookCleanup;
    #[cfg(test)]
    impl Drop for CreatePrepareTestHookCleanup {
        fn drop(&mut self) {
            crate::service_commit::BEFORE_CREATE_PREPARE.with(|hook| {
                hook.borrow_mut().take();
            });
            crate::publication_guard::AFTER_PREPARED_AUTHORIZATION.with(|hook| {
                hook.borrow_mut().take();
            });
            crate::inline_preparation::AFTER_INLINE_FANOUT.with(|hook| {
                hook.borrow_mut().take();
            });
            crate::inline_preparation::AFTER_GROUP_SYNC.with(|hook| {
                hook.borrow_mut().take();
            });
        }
    }
    // A fixture may arm the existing one-shot on this actual Main worker.
    // Clear it on the SAME worker on every return and unwind, including errors.
    #[cfg(test)]
    let _create_prepare_cleanup = execution_test_hook
        .as_ref()
        .map(|_| CreatePrepareTestHookCleanup);
    #[cfg(any(test, feature = "test-support"))]
    if let Some(hook) = execution_test_hook.as_ref() {
        let before_execute = || hook(
            DaemonDfsPreDispatchTestPoint::BeforeExecute { admission_held: mutation_admission.is_some() },
            observed_command.as_ref(), metadata_authority_preflight.as_ref(),
        );
        before_execute()?;
    }
    if verified_fetch.is_some() {
        let preflight = metadata_authority_preflight.as_ref().ok_or_else(|| {
            sinomo_dfs::DfsError::Metadata {
                message: "immutable fetch lost its retained authority preflight".to_string(),
            }
        })?;
        match daemon_dfs_require_retained_authority(&preflight.authority, preflight.generation) {
            Ok(()) => {}
            Err(DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale)) => {
                return Ok(DaemonDfsMessageDispatchAttempt::AuthorityPreflightStale(
                    Box::new(DaemonDfsUnexecutedMessage {
                        stale,
                        command,
                        preingested_blob,
                    }),
                ));
            }
            Err(DaemonDfsAuthorityPreExecutionError::Failed(error)) => return Err(error),
        }
    }
    // The same retained projection selects both the ordinary continuation
    // and eligibility for the independent write window. A handoff or a
    // shard on the all-member protocol retains its ordinary execution.
    let write_set = metadata_authority_preflight
        .as_ref()
        .filter(|_| retain_write)
        .and_then(|preflight| write_continuation::candidate(&preflight.authority, &command));
    // A queued claim, durable binding or exchange keeps the original
    // request across normal execution admission. None can grant authority.
    let slot = if matches!(stored, Some(InlineWrite::Reserved(_))) {
        let Some(InlineWrite::Reserved(slot)) = stored.take() else {
            unreachable!()
        };
        Some(slot)
    } else {
        None
    };
    let mut inline = if let Some(stored) = stored.take() {
        stored
    } else if served.is_some()
        && completed_phase.is_none()
        && prepared_write.is_none()
        && let Some(admission) = mutation_admission.as_ref()
    {
        let scheduler = admission.scheduler();
        let lane = DaemonDfsMutationLaneKey::from_scope(execution_scope)
            .filter(|lane| allow_exact_service_lane && admission.is_exact() && preingested_blob.is_none()
                && matches!(&command.routed_message.message, crate::DfsNetworkMessage::NamespaceRequest(ns)
                    if matches!(ns.authority_shards.as_slice(), [shard]
                        if shard.file_system_id == lane.file_system_id && shard.shard_id == lane.shard_id.0
                            && shard.primary_node_id == peer_snapshot.local_node_id)));
        match scheduler.begin_inline_preparation(&command, lane, write_set.is_some(), slot) {
            Ok(inline) => inline,
            Err(wait) => {
                #[cfg(test)]
                if let Some(hook) = execution_test_hook.as_ref() {
                    hook(
                        DaemonDfsPreDispatchTestPoint::InlineWriteClaimPending,
                        Some(&command),
                        metadata_authority_preflight.as_ref(),
                    )?;
                }
                return Ok(DaemonDfsMessageDispatchAttempt::WaitForContent(Box::new((
                    command,
                    preingested_blob,
                    wait,
                ))));
            }
        }
    } else {
        InlineWrite::Off
    };
    let mut publication_scope = match daemon_dfs_data_owner_lock(&DaemonPaths::new(data_dir))
        .map_err(|error| sinomo_dfs::DfsError::Metadata {
            message: error.to_string(),
        })? {
        Some(owner)
            if mutation_admission
                .as_ref()
                .is_some_and(|admission| admission.is_mutation()) =>
        {
            Some(
                crate::publication_guard::DfsPublicationExecutionScope::enter(
                    data_dir.root(),
                    execution_scope.clone(),
                    mutation_admission,
                    owner,
                )?,
            )
        }
        _ => None,
    };
    let publication_provider = publication_scope
        .as_ref()
        .map(|scope| {
            let authority = metadata_authority_preflight
                .as_ref()
                .map(|preflight| Arc::clone(&preflight.authority))
                .or_else(|| {
                    service_lane_handle
                        .detached_send_runtime()
                        .metadata_authority_generation()
                })
                .ok_or_else(|| sinomo_dfs::DfsError::Metadata {
                    message: "admitted publication has no actual retained runtime authority".into(),
                })?;
            crate::DfsPublicationExecutionProvider::from_execution_owners(
                &scope.owners(),
                authority,
                runtime.clone(),
            )
            .map_err(sinomo_dfs::DfsError::from)
        })
        .transpose()?;
    let write_attempt = write_set.map(|write_set| (command.clone(), write_set));
    let original = (matches!(inline, InlineWrite::Candidate(_))
        || matches!(&inline, InlineWrite::Stored(s) if s.concurrent()))
    .then(|| command.clone());
    let execution = crate::runtime_message::execute_runtime_message_command_with_verified_fetch(
        &service_lane_handle,
        peer_node_ids,
        command,
        preingested_blob,
        execution_scope,
        verified_fetch,
        publication_scope
            .as_ref()
            .map(crate::publication_guard::DfsPublicationExecutionScope::owners),
        publication_provider,
        completed_phase,
        placement,
        stage_shard,
        prepared_write,
        write_attempt.as_ref().map(|(command, _)| command),
        served,
        &mut inline,
    );
    if let Some(scope) = publication_scope.take() {
        scope.finish()?;
    }
    drop(publication_scope);
    let sinomo_dfs::DfsRuntimeMessageExecution {
        prepared_write,
        reservation_wait,
        remote_namespace_phase,
        process_report,
        committed_work,
        replica_materialization_shard,
        deferred_work,
        exact_projection_release_error,
        resident_backend_release_error,
        lane_lock_wait,
        backend_checkout,
        process,
    } = execution?;
    #[cfg(test)]
    if let Some(hook) = execution_test_hook.as_ref() {
        hook(
            DaemonDfsPreDispatchTestPoint::AfterReport {
                committed_work: process_report.committed_work,
                succeeded: process_report.outcome.is_ok(),
            },
            observed_command.as_ref(),
            metadata_authority_preflight.as_ref(),
        )?;
    }
    if let Some((command, phase)) = remote_namespace_phase {
        if let Some(error) = resident_backend_release_error {
            return Err(error);
        }
        return Ok(DaemonDfsMessageDispatchAttempt::RemoteNamespacePhase(
            command, phase,
        ));
    }
    match replica_materialization_shard {
        Ok(Some(shard)) => match daemon_dfs_data_owner_lock(&DaemonPaths::new(data_dir)) {
            Ok(Some(data_owner_lock)) => match mutation_admission
                .take()
                .filter(|admission| admission.is_mutation())
            {
                Some(admission) => {
                    schedule_daemon_dfs_replica_materialization_on_runtime(
                        data_dir.clone(),
                        runtime,
                        shard,
                        data_owner_lock,
                        admission,
                    );
                }
                None => tracing::warn!(
                    "durable DFS replica ingest could not transfer its mutation admission to asynchronous materialization"
                ),
            },
            Ok(None) => tracing::warn!(
                "durable DFS replica ingest could not retain the daemon data-owner lock for asynchronous materialization"
            ),
            Err(error) => tracing::warn!(
                "durable DFS replica ingest could not schedule asynchronous materialization: {error}"
            ),
        },
        Ok(None) => {}
        Err(error) => tracing::warn!(
            "durable DFS replica ingest could not resolve its resident materialization shard: {error}"
        ),
    }
    let (outbound_message_count, event_count) = process_report
        .outcome
        .as_ref()
        .map(|result| (result.response.outbound_messages.len(), result.events.len()))
        .unwrap_or_default();
    daemon_dfs_perf_trace(format_args!(
        "dfs-message-dispatch request={} read_lane={} peer_snapshot_ms={} cache_select_ms={} cache_select_us={} cache_lock_wait_ms={} cache_lock_wait_us={} lane_lock_wait_ms={} lane_lock_wait_us={} backend_checkout_ms={} backend_checkout_us={} process_ms={} process_us={} process_ok={} outbound_messages={} events={} total_ms={}",
        request_id,
        is_read_only,
        peer_snapshot_ms,
        cache_select.as_millis(),
        cache_select.as_micros(),
        cache_lock_wait.as_millis(),
        cache_lock_wait.as_micros(),
        lane_lock_wait.as_millis(),
        lane_lock_wait.as_micros(),
        backend_checkout.as_millis(),
        backend_checkout.as_micros(),
        process.as_millis(),
        process.as_micros(),
        process_report.outcome.is_ok(),
        outbound_message_count,
        event_count,
        trace_started.elapsed().as_millis()
    ));
    #[cfg(test)]
    wait_at_daemon_dfs_message_committed_edge_test_hook(&request_id);
    let retained_events = process_report
        .outcome
        .as_ref()
        .map(|result| result.events.as_slice())
        .unwrap_or_default();
    for event in retained_events {
        if let sinomo_dfs::NetworkedDfsServiceEvent::BlobFetchRejected {
            intent_id,
            object_id,
            source_node_id,
            reason,
        } = event
        {
            crate::catchup_diagnostics::blob_fetch_rejected(
                &peer_snapshot.local_node_id,
                source_node_id,
                intent_id,
                object_id,
                reason,
            );
        }
    }
    let committed_edges = emit_daemon_dfs_committed_edges(
        data_dir,
        cluster_paths,
        execution_scope,
        runtime,
        traceparent,
        committed_work,
        retained_events,
    );
    // Schedule detached convergence before returning across the cancellable
    // async JoinHandle boundary. A disconnected RPC drops its JoinHandle while
    // this blocking task keeps running, so deferring this wake to the caller
    // could leave restored promotion work idle until unrelated later traffic.
    let deferred_work_error = match deferred_work {
        Ok(Some((detached_runtime, worker))) => {
            schedule_daemon_dfs_message_deferred_work(
                runtime,
                cluster_paths,
                detached_runtime,
                worker,
            );
            None
        }
        Ok(None) => None,
        Err(error) => Some(error),
    };
    if let Some((command, wait)) = reservation_wait {
        if let Some(error) = deferred_work_error
            .or(resident_backend_release_error)
            .or(exact_projection_release_error)
        {
            return Err(error);
        }
        #[cfg(test)]
        if let Some(hook) = execution_test_hook.as_ref() {
            hook(
                DaemonDfsPreDispatchTestPoint::InlineWriteClaimPending,
                Some(&command),
                metadata_authority_preflight.as_ref(),
            )?;
        }
        return Ok(DaemonDfsMessageDispatchAttempt::WaitForContent(Box::new((
            command, None, wait,
        ))));
    }
    if matches!(&inline, InlineWrite::Exchanging(work) if work.exchange.waiting()) {
        let InlineWrite::Exchanging(work) = inline else {
            unreachable!()
        };
        if let Some(error) = deferred_work_error
            .or(resident_backend_release_error)
            .or(exact_projection_release_error)
        {
            return Err(error);
        }
        served
            .expect("served inline exchange")
            .mark_durable_prepare();
        return Ok(DaemonDfsMessageDispatchAttempt::ExchangeInline(Box::new((
            original.expect("inline exchange retains its command"),
            work,
            metadata_authority_preflight,
        ))));
    }
    if let InlineWrite::Store(work) = inline {
        if let Some(error) = deferred_work_error
            .or(resident_backend_release_error)
            .or(exact_projection_release_error)
        {
            return Err(error);
        }
        let command = original.expect("only an admitted inline write can offer content");
        return Ok(DaemonDfsMessageDispatchAttempt::PrepareContent(Box::new((
            command,
            work,
            metadata_authority_preflight,
        ))));
    }
    if let (Err(error), Some(prepared), Some((command, write_set))) =
        (&process_report.outcome, &prepared_write, &write_attempt)
        && deferred_work_error.is_none()
        && exact_projection_release_error.is_none()
        && resident_backend_release_error.is_none()
    {
        return Ok(DaemonDfsMessageDispatchAttempt::WriteSetPending {
            command: Box::new(command.clone()),
            prepared: prepared.clone(),
            write_set: write_set.clone(),
            result: Err(error.clone()),
        });
    }
    let DfsMessageProcessResult {
        response,
        attachment,
        events: _,
    } = process_report.outcome?;
    if let Some(error) = deferred_work_error {
        return Err(error);
    }
    if let Some(error) = exact_projection_release_error {
        return Err(error);
    }
    if let Some(error) = resident_backend_release_error {
        return Err(error);
    }
    #[cfg(test)]
    if let Some(hook) = execution_test_hook {
        hook(
            DaemonDfsPreDispatchTestPoint::AfterExecute,
            observed_command.as_ref(),
            metadata_authority_preflight.as_ref(),
        )?;
        // Borrow actual receiver-produced DATA only. This test observer cannot
        // construct an owned native return or alter its transport provenance.
        #[cfg(test)]
        hook(
            DaemonDfsPreDispatchTestPoint::AfterMessageResponse {
                response: &response,
            },
            observed_command.as_ref(),
            metadata_authority_preflight.as_ref(),
        )?;
    }
    let result = DaemonDfsMessageCommandProcessResult {
        response,
        attachment,
        committed_edges,
    };
    if let (Some(prepared), Some((command, write_set))) = (prepared_write, write_attempt) {
        return Ok(DaemonDfsMessageDispatchAttempt::WriteSetPending {
            command: Box::new(command),
            prepared,
            write_set,
            result: Ok(Box::new(result)),
        });
    }
    Ok(DaemonDfsMessageDispatchAttempt::Complete(Some(result)))
}

/// Emit retained work produced by a durably processed DFS mutation scope.
///
/// Served-message and maintenance paths invoke this only after releasing their
/// backend-bearing generation, but before unwrapping the operation outcome. A
/// caller can abandon an outer `JoinHandle`, or later work can fail after a
/// durable mutation; transferring a caller-retained receipt here guarantees
/// committed work cannot depend on unrelated traffic.
pub(crate) struct DaemonDfsCommittedEffectsHost<'a> {
    pub(super) data_dir: &'a SinomoDataDir,
    pub(super) cluster_paths: &'a ClusterPaths,
    pub(super) execution_scope: &'a DfsMessageExecutionScope,
    pub(super) runtime: &'a tokio::runtime::Handle,
    pub(super) traceparent: Option<String>,
}

impl sinomo_dfs::DfsCommittedEffectsHost for DaemonDfsCommittedEffectsHost<'_> {
    fn record_replica_progress(&self) -> bool {
        let advanced =
            sinomo_dfs::invalidate_default_cluster_dfs_materialization_for_replica_progress(
                self.data_dir,
            );
        if advanced {
            notify_daemon_default_dfs_reconciliation_replica_progress(self.cluster_paths);
        }
        advanced
    }

    fn wake_maintenance(&self, repair: bool, _namespace: bool) {
        if repair {
            tracing::trace!(target: "sinomo.dfs.perf", stage = "dfs.repair.executor.wake",
                data_root = %self.data_dir.root().display(), source = "committed_effects",
                "repair executor wake");
            #[cfg(test)]
            record_daemon_dfs_repair_maintenance_edge_request(self.data_dir);
        }
        notify_daemon_dfs_maintenance_work(self.data_dir);
    }

    fn publish_metadata(&self) {
        schedule_daemon_dfs_metadata_publish_for_data_dir_on_runtime(
            self.data_dir.clone(),
            self.cluster_paths.clone(),
            self.runtime,
            self.traceparent.clone(),
            DaemonDfsMutationLaneKey::from_scope(self.execution_scope),
        );
    }

    fn semantic_changes(&self) {
        if let Ok(host) = dfs_runtime_host(self.data_dir)
            && let Some(events) = host.event_client.clone()
            && let Ok(state) = sinomo_core::cluster::read_cluster_state_without_kv_cached_shared(
                self.cluster_paths,
            )
        {
            let origin = state.local_node_id.clone();
            let task = self.runtime.spawn(async move {
                publish_dfs_namespace_change(&events, origin, "metadata-committed", Vec::new())
                    .await;
            });
            host.own_task(task);
        }
    }

    fn storage_environment_changed(&self) {
        notify_daemon_dfs_storage_environment_dirty(self.data_dir);
    }
}

pub(crate) fn emit_daemon_dfs_committed_edges(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    execution_scope: &DfsMessageExecutionScope,
    runtime: &tokio::runtime::Handle,
    traceparent: Option<String>,
    committed_work: DfsMessageCommittedWork,
    events: &[sinomo_dfs::NetworkedDfsServiceEvent],
) -> DaemonDfsMessageCommittedEdges {
    sinomo_dfs::emit_runtime_committed_effects(
        &DaemonDfsCommittedEffectsHost {
            data_dir,
            cluster_paths,
            execution_scope,
            runtime,
            traceparent,
        },
        &committed_work,
        events,
    )
}

/// Borrowed diagnostics only; disabled tracing does not read clocks or allocate.
pub(super) struct DaemonDfsAdmissionTrace<'a> {
    pub(super) label: &'static str,
    pub(super) request: &'a str,
    pub(super) kind: &'a str,
    pub(super) attempt: usize,
    pub(super) scope: &'a DfsMessageExecutionScope,
    pub(super) traceparent: Option<&'a str>,
    pub(super) enabled: bool,
}

impl DaemonDfsAdmissionTrace<'_> {
    pub(super) fn start(&self) -> Option<Instant> {
        (self.enabled || tracing::enabled!(target: "sinomo.perf", tracing::Level::TRACE))
            .then(Instant::now)
    }

    fn scope_labels(&self) -> (&str, &str, &str) {
        match self.scope {
            DfsMessageExecutionScope::ReadOnly => ("read-only", "-", "-"),
            DfsMessageExecutionScope::ExactShard {
                file_system_id,
                shard_id,
            } => ("exact", file_system_id.as_str(), shard_id.0.as_str()),
            DfsMessageExecutionScope::NamespacePaths { file_system_id, .. } => {
                ("namespace-global", file_system_id.as_str(), "-")
            }
            DfsMessageExecutionScope::GlobalExclusive => ("global", "-", "-"),
        }
    }

    pub(super) fn span(&self, phase: &'static str) -> tracing::Span {
        if tracing::enabled!(target: "sinomo.perf", tracing::Level::TRACE) {
            let (command_scope, fs, shard) = self.scope_labels();
            return tracing::trace_span!(target: "sinomo.perf", "dfs.admission",
                stage = "dfs.admission", phase, request = self.request, kind = self.kind,
                attempt = self.attempt, traceparent = self.traceparent.unwrap_or_default(),
                command_scope, fs, shard);
        }
        self.log_span(phase)
    }

    fn log_span(&self, phase: &'static str) -> tracing::Span {
        if !self.enabled {
            return tracing::Span::none();
        }
        let (command_scope, fs, shard) = self.scope_labels();
        tracing::trace_span!(
            target: "sinomo.dfs.perf",
            "dfs-admission-request",
            request = self.request,
            kind = self.kind,
            attempt = self.attempt,
            phase,
            traceparent = self.traceparent.unwrap_or_default(),
            command_scope, fs, shard,
        )
    }

    pub(super) fn record(
        &self,
        phase: &'static str,
        outcome: &str,
        started: Option<Instant>,
        admission: Option<&DaemonDfsMutationAdmission>,
    ) {
        let Some(started) = started else { return };
        let elapsed_us = started.elapsed().as_micros();
        let admitted_scope = match admission {
            Some(admission) if admission.is_global() => "global",
            Some(admission) if admission.is_exact() => "exact",
            Some(_) => "read-only",
            None => "none",
        };
        let (command_scope, fs, shard) = self.scope_labels();
        self.log_span(phase).in_scope(|| {
            daemon_dfs_perf_trace_with_traceparent(self.traceparent, format_args!(
                "{} request={} kind={} attempt={} phase={} outcome={} command_scope={} fs={} shard={} admitted_scope={} elapsed_us={}",
                self.label, self.request, self.kind, self.attempt, phase, outcome,
                command_scope, fs, shard, admitted_scope, elapsed_us,
            ));
        });
    }

    pub(super) fn ready(&self, admission: &DaemonDfsMutationAdmission) {
        if !self.enabled {
            return;
        }
        let admitted_scope = if admission.is_global() {
            "global"
        } else if admission.is_exact() {
            "exact"
        } else {
            "read-only"
        };
        let (command_scope, fs, shard) = self.scope_labels();
        self.log_span("ready").in_scope(|| {
            daemon_dfs_perf_trace_with_traceparent(
                self.traceparent,
                format_args!(
                    "{}-ready request={} kind={} attempt={} command_scope={} fs={} shard={} admitted_scope={}",
                    self.label, self.request, self.kind, self.attempt, command_scope, fs, shard, admitted_scope,
                ),
            );
        });
    }
}

#[cfg(test)]
pub(crate) async fn handle_daemon_dfs_message_async(
    paths: &DaemonPaths,
    command: DfsMessageCommand,
    attachment: Option<DfsInboundAttachment>,
    traceparent: Option<String>,
    runtime: &tokio::runtime::Handle,
) -> Result<DfsDataPlaneResponse, DaemonError> {
    // Direct test callers have no service envelope. Production obtains this
    // length from the already-encoded transport value and never re-encodes it.
    let encoded_value_bytes = crate::dfs_message_rpc_request(&command)?.body.len();
    handle_daemon_dfs_message_with_encoded_size_async(
        paths,
        command,
        attachment,
        traceparent,
        u64::try_from(encoded_value_bytes).ok(),
        None,
        sinomo_dfs::DfsRequestOrigin::Foreground,
        runtime,
    )
    .await
}

/// Dispatch the existing owned phase after service/admission release. The
/// registered host joins its actual blocking child even when its caller leaves.
///
/// A read made with the request's lanes released is the request's own: when
/// `requester` leaves, the read's call ends with it.
pub(super) async fn dispatch_daemon_dfs_remote_namespace_phase(
    data_dir: &SinomoDataDir,
    phase: Box<crate::source_adoption::RemoteNamespacePhase>,
    requester: Option<sinomo_dfs::DfsCancellationFlag>,
    runtime: &tokio::runtime::Handle,
) -> Result<Box<crate::source_adoption::CompletedRemoteNamespacePhase>, DaemonError> {
    let task_owner = registered_dfs_runtime_host(data_dir)?.ok_or_else(|| DaemonError::Parse {
        detail: "native source phase has no registered runtime task owner".into(),
    })?;
    let data_owner = require_daemon_dfs_data_owner_lock(&DaemonPaths::new(data_dir))?;
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    let read_requester = requester.filter(|_| {
        matches!(
            *phase,
            crate::source_adoption::RemoteNamespacePhase::ReadAtPrimary(_)
        )
    });
    let task = runtime.spawn_blocking(move || {
        let _requester = crate::node_transport::DfsSendCancellationScope::enter(read_requester);
        let result = phase.dispatch().map(Box::new);
        drop(data_owner);
        let _ = result_tx.send(result);
    });
    task_owner.own_task(task);
    result_rx
        .await
        .map_err(|error| DaemonError::Network {
            address: "native source phase".into(),
            detail: format!("owned source phase ended without a result: {error}"),
        })?
        .map_err(Into::into)
}

/// Resolve only the incoming mutation's affected local scopes from the retained
/// configuration. No wire stamp, missing genesis or preparation is authority.
fn daemon_dfs_genesis_ingress_scopes(
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    command: &DfsMessageCommand,
    preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
) -> Result<Vec<sinomo_dfs::DfsMetadataShardConfig>, DaemonDfsAuthorityPreExecutionError> {
    use sinomo_dfs::{DfsNamespaceOperation as Op, DfsNetworkMessage as Message};
    let (file_system_id, paths) = match &command.routed_message.message {
        Message::DistributedWriteRequest(write)
        | Message::ExclusiveCreateRequest(write)
        | Message::RetainedWriteRequest(write) => {
            let object =
                write
                    .object_metadata
                    .as_ref()
                    .ok_or_else(|| sinomo_dfs::DfsError::Metadata {
                        message: "routed mutation has no object path for current genesis scope"
                            .into(),
                    })?;
            if object.file_system_id != write.request.file_system_id
                || object.object_id != write.request.object_id
            {
                return Err(sinomo_dfs::DfsError::Metadata {
                    message: "routed mutation object differs from its actual request scope".into(),
                }.into());
            }
            (&write.request.file_system_id, vec![object.path.as_str()])
        }
        Message::NamespaceRequest(namespace)
            if !matches!(
                &namespace.operation,
                Op::MetadataQuery { .. }
                    | Op::PollNamespaceChanges { .. }
                    | Op::LookupPath { .. }
                    | Op::LookupPaths { .. }
                    | Op::FileSync { .. }
                    | Op::DirectorySync { .. }
                    | Op::AbortPendingWrite { .. }
                    | Op::ResumeNamespaceJobBounded { .. }
                    | Op::AdoptObjectAtPath { .. }
                    | Op::FinalizeObjectFamilyAdoption { .. }
                    | Op::VerifyObjectFamilyAdoption { .. }
                    | Op::AdoptHardlinkAlias { .. }
                    | Op::InstallHardlinkTargetFence { .. }
                    | Op::ParentCountParticipant { .. }
                    | Op::ReleaseDirectoryMoveDestination { .. }
                    | Op::CommitHardlinkTargetFence { .. }
            ) =>
        {
            (
                &namespace.file_system_id,
                namespace.operation.involved_paths(),
            )
        }
        // Reads, history, replies, existing custody/recovery and the genesis
        // owner's commit/sync are not new mutation admission through this gate.
        _ => return Ok(Vec::new()),
    };
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    let unavailable = |message: &str| sinomo_dfs::DfsError::Metadata {
        message: format!("native mutation genesis observation unavailable: {message}"),
    };
    let preflight = preflight.ok_or_else(|| unavailable("no retained authority preflight"))?;
    daemon_dfs_require_retained_authority(&preflight.authority, preflight.generation)?;
    let projection = preflight
        .authority
        .retained_complete_prefix_for_generation(preflight.generation)
        .ok_or_else(|| unavailable("no complete retained configuration"))?;
    let shards = daemon_dfs_metadata_shards_from_authority_projection(&projection, file_system_id)?;
    let normalized = sinomo_dfs::NetworkedDfsService::<sinomo_dfs::DfsNodeTransport>::normalized_namespace_paths(
        paths, true, "native genesis mutation admission",
    )?;
    let affected = sinomo_dfs::NetworkedDfsService::<sinomo_dfs::DfsNodeTransport>::namespace_shards_for_normalized_paths_from_snapshot(
        file_system_id, &shards, normalized.iter().map(String::as_str),
    )?.into_iter().filter(|shard| shard.primary_node_id == peer_snapshot.local_node_id).collect::<Vec<_>>();
    Ok(affected)
}

fn reject_known_native_genesis_record(
    current: &sinomo_dfs::DfsMetadataShardConfig,
    record: Option<sinomo_dfs::DfsPreparedOperationRecord>,
) -> Result<(), sinomo_dfs::DfsError> {
    let Some(record) = record else {
        // Existing P0/legacy scopes need not have this native record. Absence
        // supplies no new readiness certificate; every later guard remains.
        return Ok(());
    };
    record.validate()?;
    let id = crate::default_cluster::genesis::genesis_operation_id(current);
    if record.digest.file_system_id != current.file_system_id
        || record.digest.shard_id.0 != current.shard_id
        || record.digest.operation_id != id
        || record.digest.owner_epoch != 1
    {
        return Err(sinomo_dfs::DfsError::Metadata {
            message: "native mutation genesis observation unavailable: retained genesis record has a foreign original scope".into(),
        });
    }
    if record.status == sinomo_dfs::DfsPreparedOperationStatus::Prepared {
        return Err(sinomo_dfs::DfsError::Metadata {
            message: format!(
                "native metadata genesis {id} remains prepared; mutation deferred before content or request binding"
            ),
        });
    }
    Ok(())
}

/// Final nonopening check immediately before effects. Only an inline write
/// that has not yet prepared storage may return false to request preparation.
/// Unknown state never authorizes work, and this guard never recovers storage.
fn check_daemon_dfs_genesis_before_effects(
    data_dir: &SinomoDataDir,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    command: &DfsMessageCommand,
    preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
    try_inline_genesis: bool,
) -> Result<bool, DaemonDfsAuthorityPreExecutionError> {
    let affected = daemon_dfs_genesis_ingress_scopes(peer_snapshot, command, preflight)?;
    if try_inline_genesis
        && !matches!(&command.routed_message.message,
            crate::DfsNetworkMessage::NamespaceRequest(namespace)
                if affected == namespace.authority_shards)
    {
        return Ok(false);
    }
    if affected.is_empty() {
        return Ok(true);
    }
    let unavailable = |message: &str| sinomo_dfs::DfsError::Metadata {
        message: format!("native mutation genesis observation unavailable: {message}"),
    };
    let preflight = preflight.ok_or_else(|| unavailable("no retained authority preflight"))?;
    // This is required work on the blocking message worker. Use the same short
    // serialized cache lookup as ordinary lane selection, without opening a
    // missing owner. Opportunistic try-locks remain for bounded status only.
    let slot = daemon_dfs_message_service_cache()
        .existing_root(&data_dir.root())?
        .ok_or_else(|| unavailable("no resident metadata owner"))?;
    let cache = slot
        .lock()
        .map_err(|_| unavailable("resident generation lock is poisoned"))?;
    let entry = cache
        .as_ref()
        .ok_or_else(|| unavailable("resident generation is not published"))?;
    if entry.signature.local_node_id != peer_snapshot.local_node_id
        || entry.signature.cluster_id != peer_snapshot.cluster_id
        || !Arc::ptr_eq(&entry.metadata_authority_generation, &preflight.authority)
    {
        return Err(unavailable(
            "resident scope belongs to another native authority owner",
        ).into());
    }
    if try_inline_genesis
        && (!entry.resident_metadata_initialized
            || entry.signature.metadata_authority_generation != preflight.generation)
    {
        return Ok(false);
    }
    let resident = entry
        .resident_metadata_backend
        .clone()
        .ok_or_else(|| unavailable("native initialization has not supplied resident metadata"))?;
    drop(cache);
    for current in affected {
        let shard = sinomo_dfs::DfsMetadataShardId::new(&current.shard_id);
        if resident.shard_config(&shard)? != current {
            return Err(unavailable(
                "resident shard differs from the retained current assignment",
            ).into());
        }
        let handle = resident.scope_shard(&current.file_system_id, &shard)?;
        let id = crate::default_cluster::genesis::genesis_operation_id(&current);
        if try_inline_genesis {
            #[cfg(test)]
            if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(data_dir) {
                hook(
                    DaemonDfsPreDispatchTestPoint::BeforeInlineGenesisCheck,
                    Some(command),
                    Some(preflight),
                )?;
            }
            let Some(record) = handle.try_read_open_genesis_for_ingress(&current, &id)? else {
                return Ok(false);
            };
            reject_known_native_genesis_record(&current, record)?;
            continue;
        }
        let record = handle
            .read_prepared_operation_record_without_open(&id)?
            .ok_or_else(|| unavailable("affected resident shard is busy or unopened"))?;
        reject_known_native_genesis_record(&current, record)?;
    }
    daemon_dfs_require_retained_authority(&preflight.authority, preflight.generation)?;
    Ok(true)
}

/// Prepare only the existing strict resident owners, before the request owns
/// content or a mutation lane. Storage replay cannot logically finish genesis.
#[allow(clippy::too_many_arguments)]
async fn prepare_daemon_dfs_genesis_ingress(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    peer_snapshot: &DaemonDfsMessagePeerSnapshot,
    command: &DfsMessageCommand,
    origin: sinomo_dfs::DfsRequestOrigin,
    preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
    runtime: &tokio::runtime::Handle,
    data_owner: &Arc<DaemonDataOwnerLock>,
) -> Result<(), DaemonDfsAuthorityPreExecutionError> {
    let affected = daemon_dfs_genesis_ingress_scopes(peer_snapshot, command, preflight)?;
    if affected.is_empty() {
        return Ok(());
    }
    let preflight = preflight.expect("affected scopes require retained preflight");
    let task_owner = registered_dfs_runtime_host(data_dir)
        .map_err(|error| sinomo_dfs::DfsError::Metadata {
            message: error.to_string(),
        })?
        .ok_or_else(|| sinomo_dfs::DfsError::Metadata {
            message: "genesis ingress preparation has no native task owner".into(),
        })?;
    let lookup_data = data_dir.clone();
    let lookup_preflight = preflight.clone();
    let lookup_peer = peer_snapshot.clone();
    let lookup_owner = Arc::clone(data_owner);
    let (send, receive) = tokio::sync::oneshot::channel();
    task_owner.own_task(runtime.spawn_blocking(move || {
        let _owner = lookup_owner;
        let result = (|| -> Result<_, sinomo_dfs::DfsError> {
            let Some(slot) =
                daemon_dfs_message_service_cache().existing_root(&lookup_data.root())?
            else {
                return Ok(None);
            };
            let cache = slot.lock().map_err(|_| daemon_dfs_cache_lock_error())?;
            let resident = cache
                .as_ref()
                .filter(|entry| {
                    entry.resident_metadata_initialized
                        && entry.signature.local_node_id == lookup_peer.local_node_id
                        && entry.signature.cluster_id == lookup_peer.cluster_id
                        && entry.signature.metadata_authority_generation
                            == lookup_preflight.generation
                        && Arc::ptr_eq(
                            &entry.metadata_authority_generation,
                            &lookup_preflight.authority,
                        )
                })
                .and_then(|entry| entry.resident_metadata_backend.clone());
            Ok(resident)
        })();
        let _ = send.send(result);
    }));
    let resident = receive
        .await
        .map_err(|error| sinomo_dfs::DfsError::Metadata {
            message: format!("genesis ingress resident lookup ended without a result: {error}"),
        })??;
    let resident = if let Some(resident) = resident {
        resident
    } else {
        // Only generation preparation uses the existing global owner. It is
        // released by the worker before any scoped lease wait below.
        let scheduler = daemon_dfs_mutation_scheduler(data_dir).map_err(|error| {
            sinomo_dfs::DfsError::Metadata {
                message: error.to_string(),
            }
        })?;
        let admission = admit_daemon_dfs_message(
            &scheduler,
            &DfsMessageExecutionScope::GlobalExclusive,
            origin != sinomo_dfs::DfsRequestOrigin::Maintenance,
        )
        .await
        .map_err(|error| sinomo_dfs::DfsError::Metadata {
            message: error.to_string(),
        })?;
        let cold_data = data_dir.clone();
        let cold_paths = cluster_paths.clone();
        let cold_peer = peer_snapshot.clone();
        let cold_preflight = preflight.for_admission(&admission);
        let cold_runtime = runtime.clone();
        let cold_owner = Arc::clone(data_owner);
        let (send, receive) = tokio::sync::oneshot::channel();
        task_owner.own_task(runtime.spawn_blocking(move || {
            let _owner = cold_owner;
            let result = try_daemon_dfs_resident_metadata_backend_after_preflight(
                &cold_data,
                &cold_paths,
                &cold_peer,
                &cold_preflight,
                &cold_runtime,
            );
            drop(admission);
            let _ = send.send(result);
        }));
        receive
            .await
            .map_err(|error| sinomo_dfs::DfsError::Metadata {
                message: format!(
                    "genesis ingress strict owner preparation ended without a result: {error}"
                ),
            })??
            .ok_or_else(|| sinomo_dfs::DfsError::Metadata {
                message: "genesis ingress strict owner remains unavailable".into(),
            })?
    };
    for current in &affected {
        let shard = sinomo_dfs::DfsMetadataShardId::new(&current.shard_id);
        if resident.shard_config(&shard)? != *current {
            return Err(sinomo_dfs::DfsError::Metadata {
                message: "genesis ingress resident assignment changed before preparation".into(),
            }.into());
        }
        let handle = resident.scope_shard(&current.file_system_id, &shard)?;
        loop {
            daemon_dfs_require_retained_authority(&preflight.authority, preflight.generation)?;
            let worker_handle = handle.clone();
            let expected = (*current).clone();
            let id = crate::default_cluster::genesis::genesis_operation_id(current);
            let worker_owner = Arc::clone(data_owner);
            let (send, receive) = tokio::sync::oneshot::channel();
            task_owner.own_task(runtime.spawn_blocking(move || {
                let _owner = worker_owner;
                let result = worker_handle.try_prepare_genesis_record_for_ingress(&expected, &id);
                let _ = send.send(result);
            }));
            let prepared = receive
                .await
                .map_err(|error| sinomo_dfs::DfsError::Metadata {
                    message: format!(
                        "genesis ingress scoped storage preparation ended without a result: {error}"
                    ),
                })??;
            if let Some(record) = prepared {
                reject_known_native_genesis_record(current, record)?;
                break;
            }
            // No root-cache mutex, shard lease or mutation admission survives
            // this existing async owner wait. Caller cancellation stops waiting.
            if daemon_dfs_message_preempts_maintenance(&command.routed_message.message, origin) {
                let scheduler = daemon_dfs_mutation_scheduler(data_dir).map_err(|error| {
                    sinomo_dfs::DfsError::Metadata {
                        message: error.to_string(),
                    }
                })?;
                scheduler.request_foreground_admission();
            }
            handle.wait_until_checkout_available().await?;
        }
    }
    // Each read was certified before releasing its owning lease. Re-resolve
    // the retained assignment after all preparation, without mistaking a new
    // concurrent lease for an absent genesis or a changed published topology.
    if daemon_dfs_genesis_ingress_scopes(peer_snapshot, command, Some(preflight))? != affected {
        return Err(sinomo_dfs::DfsError::Metadata {
            message: "native genesis affected assignment changed during storage preparation".into(),
        }.into());
    }
    for current in affected {
        if resident.shard_config(&sinomo_dfs::DfsMetadataShardId::new(&current.shard_id))?
            != current
        {
            return Err(sinomo_dfs::DfsError::Metadata {
                message: "native genesis resident assignment changed during storage preparation"
                    .into(),
            }.into());
        }
    }
    daemon_dfs_require_retained_authority(&preflight.authority, preflight.generation)
}

/// Hear a hint from one of this node's own requesters against the shard
/// record this node's Main published. A publication that is not ready hears
/// nothing: the requester posts the hint again with its next attempt.
/// sinomo:kv-configuration: Read the shard record this node already published, to hear a primary-verification hint only about that record.
fn hear_daemon_dfs_primary_verification_hint(
    cluster_paths: &ClusterPaths,
    cluster_id: &sinomo_core::Id,
    local_node_id: &NodeId,
    source_node_id: &NodeId,
    request: &sinomo_dfs::DfsPrimaryVerificationRequest,
    runtime: &tokio::runtime::Handle,
) {
    let Ok(authority) = daemon_dfs_metadata_authority_generation_for_identity(
        cluster_paths,
        cluster_id,
        local_node_id,
        Some(runtime),
    ) else {
        return;
    };
    let projected = authority
        .configuration_snapshot()
        .metadata_shards(&request.file_system_id)
        .ok()
        .flatten()
        .and_then(|shards| {
            shards
                .into_iter()
                .find(|shard| shard.shard_id == request.shard_id)
        });
    crate::service_record_follow::hear_primary_verification_hint(
        local_node_id,
        source_node_id,
        request,
        projected.as_ref(),
    );
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle_daemon_dfs_message_with_encoded_size_async(
    paths: &DaemonPaths,
    command: DfsMessageCommand,
    attachment: Option<DfsInboundAttachment>,
    traceparent: Option<String>,
    encoded_value_bytes: Option<u64>,
    budget: Option<Duration>,
    origin: sinomo_dfs::DfsRequestOrigin,
    runtime: &tokio::runtime::Handle,
) -> Result<DfsDataPlaneResponse, DaemonError> {
    // The requester's budget is measured from here, and this future's drop is
    // its departure. Both reach the blocking mutation through `served`.
    let (served, _departure) = sinomo_dfs::DfsServedRequestScope::at_arrival(budget);
    let refusal = ClosedShardStorageRefusal::for_command(&command);
    let storage = requester_storage_revision(&command);
    let stamps = requester_shard_stamps(&command);
    if storage.is_some() || !stamps.is_empty() {
        // A budget that ends first leaves the request to run as it would
        // have: what it finds is its answer.
        let _ = served
            .until_budget(await_daemon_dfs_projection_for_requester(
                paths, storage, &stamps, runtime,
            ))
            .await;
    }
    let result = served
        .until_budget(handle_served_daemon_dfs_message(
            paths,
            command,
            attachment,
            traceparent,
            encoded_value_bytes,
            &served,
            origin,
            runtime,
        ))
        .await
        .unwrap_or_else(|sinomo_dfs::DfsRequestBudgetEnded| {
            if served.grouped_prepare_started() {
                return Err(sinomo_dfs::DfsError::NetworkDelivery {
                    message: "DFS write budget ended during a grouped preparation".into(),
                    delivery_state: sinomo_core::network::NetworkDeliveryState::PossiblyApplied,
                }
                .into());
            }
            Err(sinomo_dfs::DfsError::Cancelled {
                operation: "DFS request: its requester's budget ended before it ran",
            }
            .into())
        });
    match (result, refusal) {
        (Err(error), Some(_))
            if served.grouped_prepare_started()
                && closed_shard_storage_cause_of(&error).is_some() =>
        {
            Err(crate::DfsError::NetworkDelivery {
                message: format!("storage closed after accepting a grouped write: {error}"),
                delivery_state: sinomo_core::network::NetworkDeliveryState::PossiblyApplied,
            }
            .into())
        }
        (Err(error), Some(refusal)) => match closed_shard_storage_cause_of(&error) {
            Some(cause) => Ok(refusal.reply(cause, error.to_string())),
            None => Err(error),
        },
        (result, _) => result,
    }
}

/// The storage-record revision a request's sender saw for the shards it
/// depends on, with those shards: carried by the namespace requests and the
/// content writes a closed shard refuses.
fn requester_storage_revision(
    command: &DfsMessageCommand,
) -> Option<(
    sinomo_core::kv::KvRevision,
    Vec<crate::DfsMetadataShardConfig>,
)> {
    match &command.routed_message.message {
        crate::DfsNetworkMessage::NamespaceRequest(request) => request
            .storage_revision
            .map(|revision| (revision, request.authority_shards.clone())),
        crate::DfsNetworkMessage::DistributedWriteRequest(write)
        | crate::DfsNetworkMessage::ExclusiveCreateRequest(write)
        | crate::DfsNetworkMessage::RetainedWriteRequest(write) => write
            .storage_revision
            .map(|revision| (revision, write.authority_shard.iter().cloned().collect())),
        _ => None,
    }
}

/// The shard records a request's sender stamped it with: the exact records
/// it routed by, which the receiver validates against its own.
fn requester_shard_stamps(command: &DfsMessageCommand) -> Vec<crate::DfsMetadataShardConfig> {
    use crate::DfsNetworkMessage as Message;
    match &command.routed_message.message {
        // A job phase's sender, and a job source read's, also stamps the
        // job's coordinator shard.
        Message::NamespaceRequest(request) => request
            .authority_shards
            .iter()
            .chain(request.coordinator_shard.as_ref())
            .cloned()
            .collect(),
        Message::StableNamespaceReconciliationRequest(request) => request
            .authority_shards
            .iter()
            .chain([&request.dispatch_authority_shard])
            .cloned()
            .collect(),
        Message::DistributedWriteRequest(write)
        | Message::ExclusiveCreateRequest(write)
        | Message::RetainedWriteRequest(write) => write.authority_shard.iter().cloned().collect(),
        Message::StableWriteReconciliationRequest(request) => {
            vec![request.authority_shard.clone()]
        }
        Message::StageBlob(stage)
        | Message::StageRetainedBlob(stage)
        | Message::RepairRetainedBlob(stage) => stage.authority_shard.iter().cloned().collect(),
        Message::StagePatch(stage) => stage.authority_shard.iter().cloned().collect(),
        Message::CommitVersion(commit) => commit.authority_shard.iter().cloned().collect(),
        Message::RepairReplica(repair) => repair.authority_shard.iter().cloned().collect(),
        Message::FetchBlob(fetch) => fetch.authority_shard.iter().cloned().collect(),
        _ => Vec::new(),
    }
}

/// Wait while this node's configuration projection is behind what the
/// request's sender saw: it holds, for one of `storage`'s shards, a closed
/// storage record older than the storage-record revision the sender saw, or
/// it holds one of the `stamps` shards at an older epoch than the stamped
/// record. The sender saw only committed records, so its view is a lower
/// bound on this node's, as for a requester that follows its shard's record:
/// this node waits on its own projection, whose publication is a local event,
/// and never on the sender. A node whose projection is not behind answers as
/// it is, as does a node with no projection to wait on; a stamp behind this
/// node's record, or another record at the same epoch, is refused as before.
/// The caller bounds the wait by the request's budget and runs it before the
/// request takes admission.
async fn await_daemon_dfs_projection_for_requester(
    paths: &DaemonPaths,
    storage: Option<(
        sinomo_core::kv::KvRevision,
        Vec<crate::DfsMetadataShardConfig>,
    )>,
    stamps: &[crate::DfsMetadataShardConfig],
    runtime: &tokio::runtime::Handle,
) {
    let Ok(data_dir) = daemon_data_dir(paths) else {
        return;
    };
    let cluster_paths = ClusterPaths::new(&SinomoDataDir::new(data_dir));
    let Ok(state) =
        sinomo_core::cluster::read_cluster_state_without_kv_cached_shared(&cluster_paths)
    else {
        return;
    };
    let Ok(authority) = daemon_dfs_metadata_authority_generation_for_identity(
        &cluster_paths,
        &state.cluster_id,
        &state.local_node_id,
        Some(runtime),
    ) else {
        return;
    };
    // Behind for a shard whose record here is closed and older than the
    // revision the sender saw: the sender has seen a later record.
    let storage_behind = |snapshot: &sinomo_dfs::DfsConfigurationSnapshot| {
        storage.as_ref().is_some_and(|(revision, shards)| {
            shards.iter().any(|shard| {
                let key = crate::metadata_shard_storage_key(&shard.file_system_id, &shard.shard_id);
                let entry = snapshot.entry(&key).flatten();
                let active = entry.is_some_and(|entry| {
                    entry
                        .decode::<crate::DfsMetadataShardStorage>()
                        .is_ok_and(|record| record.is_active())
                });
                !active && entry.is_none_or(|entry| entry.modify_revision < *revision)
            })
        })
    };
    // Behind for a shard whose record here is at an older epoch than the
    // stamped one.
    let epoch_behind = |snapshot: &sinomo_dfs::DfsConfigurationSnapshot| {
        stamps
            .iter()
            .any(|stamp| snapshot.holds_older_epoch_of(stamp))
    };
    await_dfs_projection_reaching(
        &authority,
        &state.local_node_id,
        storage_behind,
        epoch_behind,
    )
    .await;
}

/// Wait while `authority`'s publication is behind what a request's sender
/// saw: `storage_behind` or `epoch_behind` holds for it. Each publication
/// is one event; a publication that no longer exists ends the wait. Used
/// by every receiver that waits for its own projection to reach a sender's
/// stamp (see [`await_daemon_dfs_projection_for_requester`]); its caller
/// bounds the wait by the request's budget or departure.
pub(crate) async fn await_dfs_projection_reaching(
    authority: &DaemonDfsMetadataAuthorityGeneration,
    local_node_id: &NodeId,
    storage_behind: impl Fn(&sinomo_dfs::DfsConfigurationSnapshot) -> bool,
    epoch_behind: impl Fn(&sinomo_dfs::DfsConfigurationSnapshot) -> bool,
) {
    let mut published = authority.subscribe_configuration_snapshot();
    loop {
        let (storage, epoch) = {
            let snapshot = published.borrow_and_update();
            (storage_behind(&snapshot), epoch_behind(&snapshot))
        };
        if !storage && !epoch {
            return;
        }
        #[cfg(test)]
        if epoch {
            crate::service_routed_namespace::stamp_ahead_test::note_wait(local_node_id);
        }
        #[cfg(not(test))]
        let _ = local_node_id;
        if published.changed().await.is_err() {
            return;
        }
    }
}

/// Why `error` is a closed shard's refusal to serve, if it is one.
pub(super) fn closed_shard_storage_cause_of(
    error: &DaemonError,
) -> Option<crate::DfsShardStorageClosedCause> {
    match error {
        DaemonError::StoragePreparationPending { .. } => {
            Some(crate::DfsShardStorageClosedCause::Preparation)
        }
        error => crate::error::closed_shard_storage_cause_in(&error.to_string()),
    }
}

/// The typed answer to a request whose shard has its storage closed for
/// preparation or conversion. The shard refused before the request took any
/// effect, so the requester receives a definite refusal, not a failed call
/// whose effect it cannot know.
struct ClosedShardStorageRefusal {
    rpc_request_id: String,
    source_node_id: NodeId,
    target_node_id: NodeId,
    frame_id: u64,
    message_id: u64,
    request: ClosedShardStorageRequest,
}

enum ClosedShardStorageRequest {
    Namespace {
        request_id: String,
    },
    Write {
        request_id: String,
        object_id: crate::DfsObjectId,
    },
}

impl ClosedShardStorageRefusal {
    fn for_command(command: &DfsMessageCommand) -> Option<Self> {
        let request = match &command.routed_message.message {
            crate::DfsNetworkMessage::NamespaceRequest(request) => {
                ClosedShardStorageRequest::Namespace {
                    request_id: request.request_id.clone(),
                }
            }
            crate::DfsNetworkMessage::DistributedWriteRequest(write)
            | crate::DfsNetworkMessage::ExclusiveCreateRequest(write)
            | crate::DfsNetworkMessage::RetainedWriteRequest(write) => {
                ClosedShardStorageRequest::Write {
                    request_id: write.request_id.clone(),
                    object_id: write.request.object_id.clone(),
                }
            }
            _ => return None,
        };
        Some(Self {
            rpc_request_id: command.request_id.clone(),
            source_node_id: command.routed_message.target_node_id.clone(),
            target_node_id: command.routed_message.source_node_id.clone(),
            frame_id: command.routed_message.frame_id,
            message_id: command.routed_message.message_id,
            request,
        })
    }

    fn reply(
        self,
        cause: crate::DfsShardStorageClosedCause,
        detail: String,
    ) -> DfsDataPlaneResponse {
        let message = match self.request {
            ClosedShardStorageRequest::Namespace { request_id } => {
                crate::DfsNetworkMessage::NamespaceResponse(crate::DfsNamespaceResponse {
                    answer_entries: Vec::new(),
                    request_id,
                    committed_work: Default::default(),
                    result: crate::DfsNamespaceResult::Rejected {
                        reason: detail.clone(),
                        posix_error: Some(crate::DfsNamespacePosixError::ShardStorageClosed {
                            cause,
                            detail,
                        }),
                        current_primary_node_id: None,
                    },
                    synced_path_object: None,
                    synced_path_objects: Vec::new(),
                    metadata_journal_batches: Vec::new(),
                    metadata_journal_has_more: false,
                    posix_coordination_result: None,
                })
            }
            ClosedShardStorageRequest::Write {
                request_id,
                object_id,
            } => crate::DfsNetworkMessage::DistributedWriteResponse(
                crate::DfsDistributedWriteResponse {
                    committed_object: None,
                    request_id,
                    object_id,
                    result: crate::DfsDistributedWriteResult::ShardStorageClosed { cause, detail },
                    metadata_journal_batches: Vec::new(),
                },
            ),
        };
        DfsDataPlaneResponse::value(crate::DfsMessageResponse {
            request_id: self.rpc_request_id,
            outbound_messages: vec![crate::DfsRoutedMessage {
                source_node_id: self.source_node_id,
                target_node_id: self.target_node_id,
                frame_id: self.frame_id,
                message_id: self.message_id,
                message,
            }],
        })
    }
}

/// The continuation of a prepared write waits for its shard's publication. The
/// requester's budget ends that wait with the outcome the write already has.
async fn served_write_continuation(
    served: &sinomo_dfs::DfsServedRequestScope,
    wait: impl Future<Output = bool>,
) -> bool {
    match served.tokio_deadline() {
        Some(deadline) => tokio::time::timeout_at(deadline, wait)
            .await
            .unwrap_or(false),
        None => wait.await,
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_served_daemon_dfs_message(
    paths: &DaemonPaths,
    mut command: DfsMessageCommand,
    mut attachment: Option<DfsInboundAttachment>,
    traceparent: Option<String>,
    encoded_value_bytes: Option<u64>,
    served: &sinomo_dfs::DfsServedRequestScope,
    origin: sinomo_dfs::DfsRequestOrigin,
    runtime: &tokio::runtime::Handle,
) -> Result<DfsDataPlaneResponse, DaemonError> {
    let data_owner_lock = require_daemon_dfs_data_owner_lock(paths)?;
    let trace_started = Instant::now();
    let data_dir = daemon_data_dir(paths)?;
    let data_dir = SinomoDataDir::new(data_dir);
    let cluster_paths = ClusterPaths::new(&data_dir);
    // Only authenticated ingress calls this path. Delivery transfers opaque
    // response custody to the exact waiting transport; that service retains
    // source, object and current-authority validation. Do not acquire resident
    // mutation admission or invoke a browser callback while handing it off.
    if attachment.is_none()
        && let sinomo_dfs::DfsNetworkMessage::DistributedWriteResponse(response) =
            &command.routed_message.message
    {
        let local =
            sinomo_core::cluster::read_cluster_state_without_kv_cached_shared(&cluster_paths)?;
        if command.routed_message.target_node_id != local.local_node_id {
            return Err(DaemonError::Network {
                address: "DFS message".into(),
                detail: "DFS response target differs from the actual local identity".into(),
            });
        }
        let registered =
            registered_dfs_runtime_host(&data_dir)?.ok_or_else(|| DaemonError::Parse {
                detail: "DFS response delivery requires its actual registered runtime".into(),
            })?;
        let encoded_bytes = encoded_value_bytes
            .and_then(|bytes| usize::try_from(bytes).ok())
            .unwrap_or(usize::MAX);
        let custody = registered
            .response_delivery
            .deliver_with_size(&command.routed_message, encoded_bytes)?;
        if custody != crate::response_delivery::DfsResponseCustody::Unowned {
            tracing::trace!(
                target: "sinomo.perf",
                stage = "dfs.response.delivery",
                request_id = %response.request_id,
                object_id = %response.object_id,
                rpc_request_id = %command.request_id,
                source_node_id = %command.routed_message.source_node_id,
                encoded_bytes,
                ?custody,
                "DFS response custody transferred to registered requester"
            );
        }
        // No attached owner takes it: its registered owner is not attached,
        // and Main keeps it for the owner that registers the request again,
        // or no owner registered it, as for a requester outside Main. The
        // announcement names the request, and a requester that holds it runs
        // the call again: it takes a kept answer when it registers, and
        // otherwise sends the write again under its id. An answer no owner
        // registered goes on to Main's own service as before.
        if custody != crate::response_delivery::DfsResponseCustody::Delivered
            && let Some(events) = registered.event_client.as_ref()
        {
            crate::runtime_host::publish_dfs_write_answer_unclaimed(
                events,
                &local.local_node_id,
                &command.routed_message.source_node_id,
                &response.request_id,
                &response.object_id,
            )
            .await;
        }
        if custody != crate::response_delivery::DfsResponseCustody::Unowned {
            return Ok(DfsDataPlaneResponse::value(crate::DfsMessageResponse {
                request_id: command.request_id,
                outbound_messages: Vec::new(),
            }));
        }
    }
    // A requester's hint that it could not reach a shard's primary reads this
    // node's published record and leaves one flag for the keeper. It takes no
    // admission: it neither waits behind a lane holder nor makes lane work
    // wait behind it.
    if attachment.is_none()
        && let sinomo_dfs::DfsNetworkMessage::PrimaryVerificationRequest(request) =
            &command.routed_message.message
    {
        let local =
            sinomo_core::cluster::read_cluster_state_without_kv_cached_shared(&cluster_paths)?;
        if command.routed_message.target_node_id != local.local_node_id {
            return Err(DaemonError::Network {
                address: "DFS message".into(),
                detail: "DFS hint target differs from the actual local identity".into(),
            });
        }
        hear_daemon_dfs_primary_verification_hint(
            &cluster_paths,
            &local.cluster_id,
            &local.local_node_id,
            &command.routed_message.source_node_id,
            request,
            runtime,
        );
        return Ok(DfsDataPlaneResponse::value(crate::DfsMessageResponse {
            request_id: command.request_id,
            outbound_messages: Vec::new(),
        }));
    }
    // A primary reports that the guard that refused one of this node's job
    // requests as busy ended. The step waiting on that refusal becomes due;
    // the notice takes no admission and reads nothing durable.
    if attachment.is_none()
        && let sinomo_dfs::DfsNetworkMessage::JobGuardReleased(notice) =
            &command.routed_message.message
    {
        let local =
            sinomo_core::cluster::read_cluster_state_without_kv_cached_shared(&cluster_paths)?;
        if command.routed_message.target_node_id != local.local_node_id {
            return Err(DaemonError::Network {
                address: "DFS message".into(),
                detail: "DFS notice target differs from the actual local identity".into(),
            });
        }
        let root = data_dir.root();
        if let Some(owner) = crate::maintenance::phase_resends::hear_guard_released(
            &root,
            &command.routed_message.source_node_id,
            &notice.request_id,
        ) {
            crate::maintenance::phase_resends::wake_owner(&root, &owner);
        }
        return Ok(DfsDataPlaneResponse::value(crate::DfsMessageResponse {
            request_id: command.request_id,
            outbound_messages: Vec::new(),
        }));
    }
    let peer_snapshot_started = Instant::now();
    // Only the requester's budget bounds the authority reads before
    // admission. Without one they wait for the projection's own event.
    let peer_deadline = served.tokio_deadline();
    let routing = IngressPeerRouting::for_message(&command.routed_message.message);
    let Some(peer_snapshot) =
        read_daemon_dfs_ingress_peers(&cluster_paths, runtime, peer_deadline, routing).await?
    else {
        return Err(DaemonError::ClusterOrphan);
    };
    let peer_snapshot_elapsed = peer_snapshot_started.elapsed();
    if command.routed_message.target_node_id != peer_snapshot.local_node_id {
        return Err(DaemonError::Network {
            address: "DFS message".to_string(),
            detail: format!(
                "dfs message target {} does not match local node {}",
                command.routed_message.target_node_id, peer_snapshot.local_node_id
            ),
        });
    }
    #[cfg(test)]
    if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(&data_dir) {
        hook(
            DaemonDfsPreDispatchTestPoint::ServedCommand,
            Some(&command),
            None,
        )?;
    }
    // A served namespace request is driven by this call, across every phase
    // it hands to the host and its blocking execution: maintenance does not
    // recover the request until the call ends.
    let request_drive = match &command.routed_message.message {
        sinomo_dfs::DfsNetworkMessage::NamespaceRequest(request) => Some(Arc::new(
            crate::maintenance::job_claims::drive_served_request(
                &peer_snapshot.local_node_id,
                &request.requesting_node_id,
                &request.request_id,
            ),
        )),
        _ => None,
    };
    let uses_content_read_lane = daemon_dfs_message_uses_content_read_lane(&command);
    let mut metadata_authority_preflight = if !uses_content_read_lane {
        // Complete or join authority I/O before even the shared content-store
        // lookup below can take the process-wide DFS cache mutex. Attachment
        // ingest may perform durable local I/O, but it never owns authority.
        Some(
            warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
                &cluster_paths,
                &peer_snapshot,
                runtime,
                peer_deadline,
                #[cfg(test)]
                Some(&command),
            )
            .await?,
        )
    } else {
        None
    };
    // Genesis preparation has no request/content effect. Its typed authority
    // rejection spends the SAME two-refresh budget as lane admission below.
    // Keep the original peer deadline and exact command/attachment untouched.
    let mut authority_refresh_retries = 0;
    let prepare_ingress = async |command: &DfsMessageCommand,
                                 preflight: &mut Option<DaemonDfsMetadataAuthorityPreflight>,
                                 retries: &mut usize|
           -> Result<(), DaemonError> {
        loop {
            match prepare_daemon_dfs_genesis_ingress(
                &data_dir,
                &cluster_paths,
                &peer_snapshot,
                command,
                origin,
                preflight.as_ref(),
                runtime,
                &data_owner_lock,
            )
            .await
            {
                Ok(()) => return Ok(()),
                Err(DaemonDfsAuthorityPreExecutionError::Failed(error)) => return Err(error.into()),
                Err(DaemonDfsAuthorityPreExecutionError::AuthorityPreflightStale(stale)) => {
                    if *retries >= 2 {
                        return Err(stale.into_dfs_error().into());
                    }
                    *retries += 1;
                    daemon_dfs_record_authority_replan(
                        &data_dir,
                        "message-genesis",
                        *retries,
                        stale,
                    )?;
                    *preflight = Some(
                        warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
                            &cluster_paths,
                            &peer_snapshot,
                            runtime,
                            peer_deadline,
                            #[cfg(test)]
                            Some(command),
                        )
                        .await?,
                    );
                }
            }
        }
    };
    // A stamped inline file write has no attachment to ingest and takes no
    // placement permit. Queue for its exact lane directly. The first worker
    // must check the actual certified genesis record before doing anything.
    let mut try_inline_genesis = attachment.is_none()
        && matches!(&command.routed_message.message,
        crate::DfsNetworkMessage::NamespaceRequest(namespace)
        if namespace.authority_shards.len() == 1
            && matches!(namespace.operation, crate::DfsNamespaceOperation::WriteFile {
                bytes: crate::protocol::DfsOwnerWriteContent::Inline(_), ..
            }));
    if !try_inline_genesis {
        prepare_ingress(
            &command,
            &mut metadata_authority_preflight,
            &mut authority_refresh_retries,
        )
        .await?;
    }
    let inline_stage_permit =
        crate::runtime_message::receive_inline_stage(&mut command, &mut attachment).await?;
    let content = if attachment.is_some() {
        let content_data_dir = data_dir.clone();
        let content_cluster_paths = cluster_paths.clone();
        let content_peer_snapshot = peer_snapshot.clone();
        let content_runtime = runtime.clone();
        #[cfg(test)]
        let content_observed_command =
            daemon_dfs_pre_dispatch_test_hook(&data_dir).map(|_| command.clone());
        let content_traceparent = traceparent.clone();
        let content_data_owner_lock = Arc::clone(&data_owner_lock);
        let content_span = tracing::trace_span!(target: "sinomo.perf",
            "dfs.message.content_store", stage = "dfs.message.content_store",
            traceparent = traceparent.as_deref().unwrap_or_default());
        // A cache miss can open durable stores, and a hit can wait behind a
        // generation opening them. Neither may block the RPC progress driver.
        // This task retains the data-root capability even if its caller leaves.
        Some(
            tokio::task::spawn_blocking(move || {
                let _entered = content_span.enter();
                let _data_owner_lock = content_data_owner_lock;
                sinomo_dfs::with_dfs_traceparent(content_traceparent.as_deref(), || {
                    daemon_dfs_message_content_store(
                        &content_data_dir,
                        &content_cluster_paths,
                        &content_peer_snapshot,
                        &content_runtime,
                        #[cfg(test)]
                        content_observed_command.as_ref(),
                    )
                })
            })
            .await
            .map_err(|source| DaemonError::Network {
                address: "DFS message".to_string(),
                detail: format!("DFS message content-store task failed: {source}"),
            })??,
        )
    } else {
        None
    };
    let (mut command, mut preingested_blob) =
        crate::runtime_message::ingest_dfs_message_attachment_with_owner(
            content,
            Some(data_dir.root()),
            command,
            attachment,
            Arc::clone(&data_owner_lock),
            traceparent.clone(),
        )
        .await?;
    // Keep the existing outer RPC future and cancellation/timeout scope. This
    // function receives no caller deadline and starts no new request deadline.
    // Typed rejection before execution permits at most two async refreshes.
    // Prepared write continuations wait in this same cancellable request after
    // releasing every borrowed mutation owner; they never get a fresh budget.
    let mut prepared_write = None;
    let mut last_unknown: Option<
        Result<Box<DaemonDfsMessageCommandProcessResult>, crate::DfsError>,
    > = None;
    let mut completed_remote_phase: Option<
        Box<crate::source_adoption::CompletedRemoteNamespacePhase>,
    > = None;
    // A reply owned by a shard lane's write service runs again on that lane.
    let mut reply_lane: Option<DaemonDfsMutationLaneKey> = None;
    let mut stored_content = None;
    loop {
        // Watched from before this attempt: an alignment the attempt's own
        // demand brings about is not missed by its continuation.
        let members_aligned = write_continuation::members_aligned_watch(&command);
        let verified_fetch = if matches!(
            &command.routed_message.message,
            sinomo_dfs::DfsNetworkMessage::FetchBlob(_)
        ) && let Some(preflight) = metadata_authority_preflight.as_ref()
        {
            let proof_data_dir = data_dir.clone();
            let proof_paths = cluster_paths.clone();
            let proof_peer = peer_snapshot.clone();
            let proof_command = command.clone();
            let proof_preflight = preflight.clone();
            let proof_runtime = runtime.clone();
            let proof_owner = Arc::clone(&data_owner_lock);
            tokio::task::spawn_blocking(move || {
                prepare_daemon_dfs_verified_blob_fetch(
                    &proof_data_dir,
                    &proof_paths,
                    &proof_peer,
                    &proof_command,
                    &proof_preflight,
                    &proof_runtime,
                )
                .map(|proof| proof.map(|proof| proof.with_response_owner(proof_owner)))
            })
            .await
            .map_err(|source| DaemonError::Network {
                address: "DFS message".to_string(),
                detail: format!("DFS immutable fetch proof task failed: {source}"),
            })??
        } else {
            None
        };
        let stage_answer = stage_answer::prepare_stage_answer(
            &data_dir,
            &peer_snapshot,
            &command,
            origin != sinomo_dfs::DfsRequestOrigin::Maintenance,
            metadata_authority_preflight.as_ref(),
            Arc::clone(&data_owner_lock),
            runtime,
        )
        .await?;
        let (stage_scope, process_stage_shard, stage_admission) = match stage_answer {
            Some((scope, shard, admission)) => (Some(scope), Some(shard), Some(admission)),
            None => (None, None, None),
        };
        let uses_content_read_lane = verified_fetch.is_some() || uses_content_read_lane;
        let request_id = command.request_id.clone();
        let source_node_id = command.routed_message.source_node_id.clone();
        let target_node_id = command.routed_message.target_node_id.clone();
        let frame_id = command.routed_message.frame_id;
        let message_id = command.routed_message.message_id;
        let message_kind = daemon_dfs_message_kind(&command.routed_message.message);
        let execution_scope = match reply_lane.as_ref() {
            Some(key) => DfsMessageExecutionScope::ExactShard {
                file_system_id: key.file_system_id.clone(),
                shard_id: key.shard_id.clone(),
            },
            None => stage_scope.unwrap_or_else(|| dfs_message_execution_scope(&command)),
        };
        let execution_scope_label = match &execution_scope {
            DfsMessageExecutionScope::ReadOnly => "read-only".to_string(),
            DfsMessageExecutionScope::ExactShard {
                file_system_id,
                shard_id,
            } => format!("shard:{file_system_id}:{}", shard_id.0),
            DfsMessageExecutionScope::NamespacePaths { .. } => "namespace-global".to_string(),
            DfsMessageExecutionScope::GlobalExclusive => "global".to_string(),
        };
        if authority_refresh_retries == 0 {
            daemon_dfs_perf_trace_with_traceparent(
                traceparent.as_deref(),
                format_args!(
                    "dfs-message-handler-start request={} kind={} source={} target={} frame_id={} message_id={}",
                    request_id, message_kind, source_node_id, target_node_id, frame_id, message_id
                ),
            );
        }
        let mut placement = placement_admission::acquire(
            &data_dir,
            &cluster_paths,
            &peer_snapshot,
            &command,
            metadata_authority_preflight.as_ref(),
            &data_owner_lock,
            runtime,
            served,
        )
        .await?;
        let process_data_dir = data_dir.clone();
        let process_cluster_paths = cluster_paths.clone();
        let process_peer_snapshot = peer_snapshot.clone();
        let process_runtime = runtime.clone();
        let process_traceparent = traceparent.clone();
        let process_metadata_authority_preflight = metadata_authority_preflight.take();
        let process_completed_phase = completed_remote_phase.take();
        let process_preingested_blob = preingested_blob.take();
        let process_prepared_write = prepared_write.clone();
        let process_reply_readmission = reply_lane.is_none();
        let scheduler = daemon_dfs_mutation_scheduler(&data_dir)?;
        let exact_service_lane_candidate = (reply_lane.is_some()
            || daemon_dfs_message_supports_exact_service_lane(&command))
            && DaemonDfsMutationLaneKey::from_scope(&execution_scope).is_some();
        let exact_namespace_read_command = match &command.routed_message.message {
            sinomo_dfs::DfsNetworkMessage::NamespaceRequest(namespace)
                if matches!(
                    namespace.operation,
                    sinomo_dfs::DfsNamespaceOperation::PollNamespaceChanges { .. }
                        | sinomo_dfs::DfsNamespaceOperation::LookupPath { .. }
                        | sinomo_dfs::DfsNamespaceOperation::LookupPaths { .. }
                ) =>
            {
                Some(namespace)
            }
            _ => None,
        };
        let namespace_change_poll = exact_namespace_read_command.is_some_and(|namespace| {
            matches!(
                namespace.operation,
                sinomo_dfs::DfsNamespaceOperation::PollNamespaceChanges { .. }
            )
        });
        let read_only_exact_service_lane_candidate =
            exact_service_lane_candidate && exact_namespace_read_command.is_some();
        if namespace_change_poll && !exact_service_lane_candidate {
            return Err(sinomo_dfs::DfsError::Metadata {
                message: "namespace change poll requires one complete exact-shard authority stamp"
                    .to_string(),
            }
            .into());
        }
        let admission_scope = if uses_content_read_lane {
            DfsMessageExecutionScope::ReadOnly
        } else if exact_service_lane_candidate {
            execution_scope.clone()
        } else {
            // Metadata-assisted reads, unstamped writes, namespace requests
            // without one exact stamp, cache initialization, and topology
            // rollover all borrow the one global resident generation. This
            // prevents a second decoded backend and ensures an obsolete exact
            // stamp reaches service-level validation.
            DfsMessageExecutionScope::GlobalExclusive
        };
        let admission_trace = DaemonDfsAdmissionTrace {
            label: "dfs-message-admission",
            request: &request_id,
            kind: message_kind,
            attempt: authority_refresh_retries,
            scope: &execution_scope,
            traceparent: traceparent.as_deref(),
            enabled: tracing::enabled!(target: "sinomo.dfs.perf", tracing::Level::TRACE),
        };
        let admission_started = Instant::now();
        let scheduler_started = admission_trace.start();
        let preempt_maintenance =
            daemon_dfs_message_preempts_maintenance(&command.routed_message.message, origin);
        let multi_shard_lanes = if uses_content_read_lane
            || exact_service_lane_candidate
            || stage_admission.is_some()
        {
            None
        } else {
            daemon_dfs_message_multi_shard_lanes(
                &command,
                &execution_scope,
                process_metadata_authority_preflight.as_ref(),
                &peer_snapshot.local_node_id,
            )?
        };
        let admitted = if let Some(admission) = stage_admission {
            Ok(admission)
        } else if let Some(keys) = multi_shard_lanes.as_ref() {
            tracing::Instrument::instrument(
                admit_daemon_dfs_message_shards(&scheduler, keys, preempt_maintenance),
                admission_trace.span("initial-scheduler"),
            )
            .await
        } else {
            tracing::Instrument::instrument(
                admit_daemon_dfs_message(&scheduler, &admission_scope, preempt_maintenance),
                if stored_content.is_some() {
                    tracing::trace_span!(target: "sinomo.perf", "dfs.write.reentry", stage = "dfs.write.reentry")
                } else {
                    admission_trace.span("initial-scheduler")
                },
            )
            .await
        };
        admission_trace.record(
            "initial-scheduler",
            if admitted.is_ok() {
                "admitted"
            } else {
                "error"
            },
            scheduler_started,
            admitted.as_ref().ok(),
        );
        let mut admission = admitted?;
        admission.observe_shard_hold();
        if let Some(keys) = multi_shard_lanes.as_ref()
            && admission.exact_shards().is_some()
        {
            admission = daemon_dfs_admit_current_multi_shard_lanes(
                &data_dir,
                &cluster_paths,
                &peer_snapshot,
                runtime,
                &scheduler,
                keys,
                process_metadata_authority_preflight.as_ref(),
                preempt_maintenance,
                &data_owner_lock,
                admission,
            )
            .await?;
        }
        let cache_started = (exact_service_lane_candidate && admission.is_exact())
            .then(|| admission_trace.start())
            .flatten();
        let exact = if exact_service_lane_candidate && admission.is_exact() {
            let exact_data_dir = data_dir.clone();
            let exact_cluster_paths = cluster_paths.clone();
            let exact_peer_snapshot = peer_snapshot.clone();
            let exact_runtime = runtime.clone();
            #[cfg(test)]
            let exact_observed_command =
                daemon_dfs_pre_dispatch_test_hook(&data_dir).map(|_| command.clone());
            let exact_namespace = exact_namespace_read_command.cloned();
            let exact_scope = execution_scope.clone();
            let exact_traceparent = traceparent.clone();
            let exact_data_owner_lock = Arc::clone(&data_owner_lock);
            let exact_span = admission_trace.span("exact-cache");
            // Eligibility can wait on the same generation cache as cold-open.
            // Keep its existing admission in the worker during cancellation;
            // it must not be released while the worker still reads the cache.
            let (exact, retained_admission) = tokio::task::spawn_blocking(move || {
                let _entered = exact_span.enter();
                let _data_owner_lock = exact_data_owner_lock;
                let exact = sinomo_dfs::with_dfs_traceparent(exact_traceparent.as_deref(), || {
                    if let Some(namespace) = exact_namespace.as_ref() {
                        daemon_dfs_message_cache_exact_namespace_read_admission_is_current(
                            &exact_data_dir,
                            &exact_cluster_paths,
                            &exact_peer_snapshot,
                            namespace,
                            &exact_runtime,
                            #[cfg(test)]
                            exact_observed_command.as_ref(),
                        )
                    } else {
                        match DaemonDfsMutationLaneKey::from_scope(&exact_scope) {
                            Some(key) => daemon_dfs_message_cache_exact_admission_is_current(
                                &exact_data_dir,
                                &exact_cluster_paths,
                                &exact_peer_snapshot,
                                &key,
                                &exact_runtime,
                                #[cfg(test)]
                                exact_observed_command.as_ref(),
                            ),
                            None => Ok(false),
                        }
                    }
                });
                (exact, admission)
            })
            .await
            .map_err(|source| DaemonError::Network {
                address: "DFS message".to_string(),
                detail: format!("DFS message exact-cache task failed: {source}"),
            })?;
            admission = retained_admission;
            exact
        } else {
            Ok(false)
        };
        admission_trace.record(
            "exact-cache",
            match &exact {
                Ok(true) => "eligible",
                Ok(false) => "ineligible",
                Err(_) => "error",
            },
            cache_started,
            Some(&admission),
        );
        let mut exact_service_lane = exact?;
        if try_inline_genesis && !exact_service_lane {
            drop(admission);
            metadata_authority_preflight = process_metadata_authority_preflight;
            try_inline_genesis = false;
            prepare_ingress(
                &command,
                &mut metadata_authority_preflight,
                &mut authority_refresh_retries,
            )
            .await?;
            continue;
        }
        if exact_service_lane_candidate && !exact_service_lane {
            if namespace_change_poll {
                drop(admission);
                return Err(sinomo_dfs::DfsError::Metadata {
                message: "namespace change poll authority is stale, foreign, or not already resident; refusing to cold-open metadata"
                    .to_string(),
            }
            .into());
            }
            if !admission.is_global() {
                drop(admission);
                let upgrade_started = admission_trace.start();
                let upgraded = tracing::Instrument::instrument(
                    admit_daemon_dfs_message(
                        &scheduler,
                        &DfsMessageExecutionScope::GlobalExclusive,
                        preempt_maintenance,
                    ),
                    admission_trace.span("global-upgrade"),
                )
                .await;
                admission_trace.record(
                    "global-upgrade",
                    if upgraded.is_ok() {
                        "admitted"
                    } else {
                        "error"
                    },
                    upgrade_started,
                    upgraded.as_ref().ok(),
                );
                admission = upgraded?;
            }
            if read_only_exact_service_lane_candidate {
                // A cold or not-fully-validated lookup stays on the global service
                // which owns topology rollover and structured stamp rejection. It
                // must not create/hydrate an exact shard lane from wire identity.
                exact_service_lane = false;
            } else {
                // A mutation waits on its shard's members, and a global writer
                // closes this node to their own operations' answers. The global
                // writer therefore initializes or rolls the resident generation
                // only; the mutation then runs under its shard's lane. A lane
                // still not current after the roll keeps the global service,
                // which owns structured rejection of a stale stamp, and runs the
                // proven exact command through its shard shell.
                exact_service_lane = true;
                if let (Some(key), Some(preflight)) = (
                    DaemonDfsMutationLaneKey::from_scope(&execution_scope),
                    process_metadata_authority_preflight.clone(),
                ) {
                    let roll_data_dir = data_dir.clone();
                    let roll_cluster_paths = cluster_paths.clone();
                    let roll_peer_snapshot = peer_snapshot.clone();
                    let roll_runtime = runtime.clone();
                    let roll_kind = daemon_dfs_exact_lane_kind(&command, key.clone());
                    let roll_data_owner_lock = Arc::clone(&data_owner_lock);
                    let roll_span = admission_trace.span("global-roll");
                    let roll_started = admission_trace.start();
                    // The roll opens stores; keep the global admission in the
                    // worker so a cancelled RPC cannot release it mid-open.
                    let (rolled, retained_admission) = tokio::task::spawn_blocking(move || {
                        let _entered = roll_span.enter();
                        let _data_owner_lock = roll_data_owner_lock;
                        let rolled = roll_daemon_dfs_resident_generation_for_exact_mutation(
                            &roll_data_dir,
                            &roll_cluster_paths,
                            &roll_peer_snapshot,
                            &roll_runtime,
                            roll_kind,
                            &preflight,
                        );
                        (rolled, admission)
                    })
                    .await
                    .map_err(|source| DaemonError::Network {
                        address: "DFS message".to_string(),
                        detail: format!("DFS message generation-roll task failed: {source}"),
                    })?;
                    admission = retained_admission;
                    admission_trace.record(
                        "global-roll",
                        match &rolled {
                            Ok(true) => "current",
                            Ok(false) => "not-current",
                            Err(_) => "error",
                        },
                        roll_started,
                        Some(&admission),
                    );
                    if rolled? {
                        drop(admission);
                        let exact_started = admission_trace.start();
                        let readmitted = tracing::Instrument::instrument(
                            admit_daemon_dfs_message(
                                &scheduler,
                                &execution_scope,
                                preempt_maintenance,
                            ),
                            admission_trace.span("exact-after-roll"),
                        )
                        .await;
                        admission_trace.record(
                            "exact-after-roll",
                            if readmitted.is_ok() {
                                "admitted"
                            } else {
                                "error"
                            },
                            exact_started,
                            readmitted.as_ref().ok(),
                        );
                        admission = readmitted?;
                        admission.observe_shard_hold();
                        let check_data_dir = data_dir.clone();
                        let check_cluster_paths = cluster_paths.clone();
                        let check_peer_snapshot = peer_snapshot.clone();
                        let check_runtime = runtime.clone();
                        let check_data_owner_lock = Arc::clone(&data_owner_lock);
                        let (current, retained_admission) =
                            tokio::task::spawn_blocking(move || {
                                let _data_owner_lock = check_data_owner_lock;
                                let current = admission.is_exact()
                                    && daemon_dfs_message_cache_exact_admission_handle_waiting(
                                        &check_data_dir,
                                        &check_cluster_paths,
                                        &check_peer_snapshot,
                                        &key,
                                        &check_runtime,
                                    )
                                    .is_ok_and(|handle| handle.is_some());
                                (current, admission)
                            })
                            .await
                            .map_err(|source| {
                                DaemonError::Network {
                                    address: "DFS message".to_string(),
                                    detail: format!(
                                        "DFS message exact-cache task failed: {source}"
                                    ),
                                }
                            })?;
                        admission = retained_admission;
                        if !current && !admission.is_global() {
                            // The generation moved again between the roll and
                            // this lane: keep the global service, as above.
                            drop(admission);
                            admission = admit_daemon_dfs_message(
                                &scheduler,
                                &DfsMessageExecutionScope::GlobalExclusive,
                                preempt_maintenance,
                            )
                            .await?;
                        }
                    }
                }
            }
        }
        admission_trace.ready(&admission);
        let allow_generation_rollover = admission.is_global();
        let admission_wait = admission_started.elapsed();
        let process_execution_scope = execution_scope.clone();
        let spawn_started = Instant::now();
        let blocking_queue_started = spawn_started;
        let process_stage_permit = inline_stage_permit.clone();
        let process_data_owner_lock = Arc::clone(&data_owner_lock);
        #[cfg(test)]
        let admission_observation_hook = daemon_dfs_pre_dispatch_test_hook(&data_dir);
        #[cfg(test)]
        let admission_observed_command =
            admission_observation_hook.as_ref().map(|_| command.clone());
        let blocking_span = tracing::trace_span!(target: "sinomo.perf", "dfs.message.blocking",
            stage = "dfs.message.blocking", traceparent = traceparent.as_deref().unwrap_or_default());
        let queue_span = tracing::trace_span!(target: "sinomo.perf", parent: &blocking_span,
            "dfs.message.queue", stage = "dfs.message.queue");
        // The blocking mutation observes the requester's budget and departure
        // at its waits, so either ends the served wait and releases admission.
        let process_served = served.clone();
        let mut process_stored = stored_content.take();
        let process_request_drive = request_drive.clone();
        let execution = served.enter_execution();
        let dispatch = tokio::task::spawn_blocking(move || {
            let _request_drive = process_request_drive;
            let _entered = blocking_span.enter();
            drop(queue_span);
            // An inherited tracing context can live until a detached
            // peer task ends. This sibling closes at the worker's exit.
            let _interval = tracing::trace_span!(target: "sinomo.perf", "dfs.write.worker_held", stage = "dfs.write.worker_held");
            let _work = tracing::trace_span!(target: "sinomo.perf", "dfs.message.work",
                stage = "dfs.message.work")
            .entered();
            // The async connection task and runtime shutdown may abandon this
            // JoinHandle while blocking work continues. Retain the OS-backed data
            // lock inside the blocking closure so no replacement daemon can prove
            // this placement-authority session dead prematurely.
            let _stage_permit = process_stage_permit;
            let _data_owner_lock = process_data_owner_lock;
            let mut mutation_admission = Some(admission);
            let blocking_started = Instant::now();
            let blocking_queue = blocking_queue_started.elapsed();
            let result = sinomo_dfs::with_dfs_traceparent(process_traceparent.as_deref(), || {
                attempt_daemon_dfs_message_command_with_remote_phase(
                    &process_data_dir,
                    &process_cluster_paths,
                    &process_peer_snapshot,
                    command,
                    process_preingested_blob,
                    verified_fetch,
                    &process_execution_scope,
                    exact_service_lane,
                    allow_generation_rollover,
                    process_metadata_authority_preflight,
                    peer_snapshot_elapsed,
                    &mut mutation_admission,
                    &process_runtime,
                    process_traceparent.clone(),
                    process_completed_phase.map(|completed| *completed),
                    process_stage_shard,
                    process_prepared_write,
                    placement
                        .as_mut()
                        .and_then(placement_admission::PlacementDispatch::take_cut),
                    true,
                    process_reply_readmission,
                    Some(&process_served),
                    try_inline_genesis,
                    &mut process_stored,
                )
            });
            // A blocking task keeps running when its async JoinHandle is dropped.
            // Own admission here so a disconnected/cancelled RPC cannot release
            // the shard (or global) guard before the actual DFS mutation stops.
            #[cfg(test)]
            {
                // Observe the actual guard's final owning value through Weak.
                // An absent value is not proof of another owner's release.
                if let Some(hook) = admission_observation_hook {
                    let actual_admission = mutation_admission.take().map(Arc::new);
                    let previous_admission = actual_admission.as_ref().map(Arc::downgrade);
                    drop(actual_admission);
                    let released = previous_admission
                        .as_ref()
                        .is_some_and(|admission| admission.upgrade().is_none());
                    if let Err(error) = hook(
                        DaemonDfsPreDispatchTestPoint::ReplicaAdmissionReleased { released },
                        admission_observed_command.as_ref(),
                        None,
                    ) {
                        return (Err(error), blocking_queue, blocking_started.elapsed(), None);
                    }
                }
            }
            drop(mutation_admission);
            let release = placement
                .map(placement_admission::PlacementDispatch::release)
                .transpose();
            let result = result.and_then(|outcome| release.map(|_| outcome));
            (
                result,
                blocking_queue,
                blocking_started.elapsed(),
                process_stored,
            )
        })
        .await
        .map_err(|source| DaemonError::Network {
            address: "DFS message".to_string(),
            detail: format!("DFS message task failed: {source}"),
        })?;
        let (result, blocking_queue, blocking_work, retained_content) = dispatch;
        let result = match result {
            Ok(result) => result,
            Err(error) => match last_unknown.take() {
                Some(Ok(result)) => DaemonDfsMessageDispatchAttempt::Complete(Some(*result)),
                Some(Err(unknown)) => return Err(unknown.into()),
                None => return Err(error.into()),
            },
        };
        // A finished execution stays "running" until its answer is returned
        // below, so the budget cannot end the request between the two. An
        // execution that leaves the request waiting again ends here.
        if !matches!(result, DaemonDfsMessageDispatchAttempt::Complete(_)) {
            drop(execution);
        }
        let preflight_retry = matches!(
            result,
            DaemonDfsMessageDispatchAttempt::AuthorityPreflightStale(_)
        );
        // Neither a stale preflight nor a busy genesis owner consumed
        // the stored result. Keep its claim while refreshing outside the lane.
        stored_content = retained_content;
        try_inline_genesis &= preflight_retry
            || matches!(
                result,
                DaemonDfsMessageDispatchAttempt::PrepareContent(_)
                    | DaemonDfsMessageDispatchAttempt::WaitForContent(_)
            );
        let result = match result {
            DaemonDfsMessageDispatchAttempt::PrepareContent(prepared) => {
                let (original, work, preflight) = *prepared;
                let share = tracing::Instrument::instrument(work.wait_for_turn(),
                    tracing::trace_span!(target:"sinomo.perf", "dfs.write.pre_storage", stage="dfs.write.pre_storage")).await;
                let topology = if share.is_some() {
                    None
                } else {
                    Some(scheduler.hold_topology_for_content().await)
                };
                let owner = Arc::clone(&data_owner_lock);
                let drive = request_drive.clone();
                let current = preflight.clone();
                let span = tracing::Span::current();
                #[cfg(test)]
                let hook = daemon_dfs_pre_dispatch_test_hook(&data_dir);
                let _execution = served.enter_execution();
                let content_request = served.clone();
                let (original, content) = tokio::task::spawn_blocking(move || {
                    // A cancelled waiter can drop its JoinHandle. The actual
                    // worker keeps all ownership until the store ends.
                    let _owners = (owner, drive);
                    let _entered = span.enter();
                    #[cfg(test)]
                    if let Some(hook) = hook.as_ref() {
                        hook(
                            DaemonDfsPreDispatchTestPoint::BeforeInlineContentPersistence,
                            Some(&original),
                            current.as_ref(),
                        )?;
                    }
                    let topology =
                        topology.or_else(|| scheduler.share_content_topology(share.as_ref()?));
                    let content = if topology.is_some()
                        && let Some(cut) = current.as_ref()
                        && daemon_dfs_require_retained_authority(&cut.authority, cut.generation)
                            .is_ok()
                    {
                        work.persist(content_request, &cut.authority, cut.generation)
                    } else {
                        // A scheduling wake cannot certify a stale generation.
                        // Re-enter normal admission with no reusable result.
                        work.replan()
                    };
                    drop(topology);
                    #[cfg(test)]
                    if let Some(hook) = hook.as_ref() {
                        hook(
                            DaemonDfsPreDispatchTestPoint::AfterInlineContentPersistence,
                            Some(&original),
                            current.as_ref(),
                        )?;
                    }
                    Ok::<_, crate::DfsError>((original, content))
                })
                .await
                .map_err(|error| DaemonError::Network {
                    address: "DFS content preparation".into(),
                    detail: error.to_string(),
                })??;
                command = original;
                metadata_authority_preflight = preflight;
                drop(_execution);
                content.wait_for_prepare().await;
                stored_content = Some(InlineWrite::Stored(content));
                continue;
            }
            DaemonDfsMessageDispatchAttempt::ExchangeInline(exchange) => {
                let (original, mut work, preflight) = *exchange;
                // The served future retains the data owner and request drive.
                // Dropping this future cancels the transport fanout. Its
                // durable preparation remains discoverable by recovery.
                work.exchange.wait(Some(served)).await;
                command = original;
                stored_content = Some(InlineWrite::Stored(work));
                metadata_authority_preflight = preflight;
                continue;
            }
            DaemonDfsMessageDispatchAttempt::WaitForContent(waiting) => {
                let (original, blob, wait) = *waiting;
                stored_content = wait.wait().await;
                command = original;
                preingested_blob = blob;
                metadata_authority_preflight = Some(
                    warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
                        &cluster_paths,
                        &peer_snapshot,
                        runtime,
                        peer_deadline,
                        #[cfg(test)]
                        Some(&command),
                    )
                    .await?,
                );
                continue;
            }
            DaemonDfsMessageDispatchAttempt::PrepareInlineWrite(original) => {
                // Admission and execution have both ended. Strict preparation
                // may wait or replay storage. Keep the same operation and budget.
                (command, metadata_authority_preflight) = *original;
                prepare_ingress(
                    &command,
                    &mut metadata_authority_preflight,
                    &mut authority_refresh_retries,
                )
                .await?;
                continue;
            }
            DaemonDfsMessageDispatchAttempt::Complete(result) => result,
            DaemonDfsMessageDispatchAttempt::WriteSetPending {
                command: original,
                prepared,
                write_set,
                result,
            } => {
                let authority = daemon_dfs_metadata_authority_generation_for_identity(
                    &cluster_paths,
                    &peer_snapshot.cluster_id,
                    &peer_snapshot.local_node_id,
                    Some(runtime),
                )?;
                let host = registered_dfs_runtime_host(&data_dir)?;
                if let Some(host) = host
                    && served_write_continuation(
                        served,
                        write_continuation::wait(
                            &authority,
                            &original,
                            &write_set,
                            prepared.configuration_pending,
                            &prepared.awaited_holders,
                            &data_dir,
                            members_aligned,
                            &host,
                        ),
                    )
                    .await
                {
                    last_unknown = Some(result);
                    command = *original;
                    prepared_write = Some(prepared.digest);
                    metadata_authority_preflight = Some(DaemonDfsMetadataAuthorityPreflight {
                        generation: authority.generation(),
                        authority,
                    });
                    continue;
                }
                Some(*result?)
            }
            DaemonDfsMessageDispatchAttempt::ReadmitOnWriteLane(reply) => {
                // The blocking closure released the global admission before
                // returning this still-unexecuted reply.
                let DaemonDfsUnexecutedReply {
                    command: reply_command,
                    preingested_blob: reply_blob,
                    key,
                } = *reply;
                command = reply_command;
                preingested_blob = reply_blob;
                reply_lane = Some(key);
                metadata_authority_preflight = Some(
                    warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
                        &cluster_paths,
                        &peer_snapshot,
                        runtime,
                        peer_deadline,
                        #[cfg(test)]
                        None,
                    )
                    .await?,
                );
                continue;
            }
            DaemonDfsMessageDispatchAttempt::RemoteNamespacePhase(original, phase) => {
                // The selected service mutex, checkout and mutation admission
                // have all ended. Only the actual source fences/owner remain.
                #[cfg(test)]
                if let crate::source_adoption::RemoteNamespacePhase::AwaitRepairProgress(wait) =
                    &*phase
                    && let Some(hook) = daemon_dfs_pre_dispatch_test_hook(&data_dir)
                {
                    hook(
                        DaemonDfsPreDispatchTestPoint::AwaitRepairProgress {
                            object_id: &wait.object_id,
                            version: &wait.version,
                        },
                        Some(&original),
                        None,
                    )?;
                }
                completed_remote_phase = Some(
                    dispatch_daemon_dfs_remote_namespace_phase(
                        &data_dir,
                        phase,
                        Some(served.cancellation().clone()),
                        runtime,
                    )
                    .await?,
                );
                command = original;
                metadata_authority_preflight = Some(
                    warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
                        &cluster_paths,
                        &peer_snapshot,
                        runtime,
                        peer_deadline,
                        #[cfg(test)]
                        None,
                    )
                    .await?,
                );
                continue;
            }
            DaemonDfsMessageDispatchAttempt::AuthorityPreflightStale(retry) => {
                let DaemonDfsUnexecutedMessage {
                    stale,
                    command: retry_command,
                    preingested_blob: retry_blob,
                } = *retry;
                if authority_refresh_retries >= 2 {
                    return Err(stale.into_dfs_error().into());
                }
                // The blocking closure dropped mutation_admission before returning
                // this still-unexecuted command. Refresh performs no I/O under an
                // old exact/global admission, and the next loop acquires it afresh.
                command = retry_command;
                preingested_blob = retry_blob;
                authority_refresh_retries += 1;
                daemon_dfs_perf_trace_with_traceparent(
                    traceparent.as_deref(),
                    format_args!(
                        "dfs-message-authority-preflight-retry request={} expected_generation={} current_generation={} current_ready={} retry={} maximum=2",
                        request_id,
                        stale.expected_generation,
                        stale.current_generation,
                        stale.current_ready,
                        authority_refresh_retries,
                    ),
                );
                #[cfg(test)]
                if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(&data_dir) {
                    hook(
                        DaemonDfsPreDispatchTestPoint::BeforeAuthorityRefresh {
                            owner: "message",
                            replan: authority_refresh_retries,
                        },
                        Some(&command),
                        None,
                    )?;
                }
                metadata_authority_preflight = Some(
                    warm_daemon_dfs_metadata_authority_for_peer_snapshot_before(
                        &cluster_paths,
                        &peer_snapshot,
                        runtime,
                        peer_deadline,
                        #[cfg(test)]
                        None,
                    )
                    .await?,
                );
                continue;
            }
        };
        let spawn_blocking = spawn_started.elapsed();
        let Some(result) = result else {
            return Err(DaemonError::ClusterOrphan);
        };
        let DaemonDfsMessageCommandProcessResult {
            response,
            attachment,
            committed_edges,
        } = result;
        daemon_dfs_perf_trace_with_traceparent(
            traceparent.as_deref(),
            format_args!(
                "dfs-message-handler request={} scope={} admission_wait_ms={} admission_wait_us={} blocking_queue_ms={} blocking_queue_us={} blocking_work_ms={} blocking_work_us={} spawn_blocking_ms={} spawn_blocking_us={} publish_metadata={} repair_maintenance={} namespace_maintenance={} outbound_messages={} total_ms={}",
                request_id,
                execution_scope_label,
                admission_wait.as_millis(),
                admission_wait.as_micros(),
                blocking_queue.as_millis(),
                blocking_queue.as_micros(),
                blocking_work.as_millis(),
                blocking_work.as_micros(),
                spawn_blocking.as_millis(),
                spawn_blocking.as_micros(),
                committed_edges.publish_metadata,
                committed_edges.repair_maintenance,
                committed_edges.namespace_maintenance,
                response.outbound_messages.len(),
                trace_started.elapsed().as_millis()
            ),
        );
        return Ok(DfsDataPlaneResponse {
            response,
            attachment,
        });
    }
}

#[cfg(test)]
pub(crate) fn handle_daemon_dfs_message_on_runtime(
    paths: &DaemonPaths,
    command: DfsMessageCommand,
    runtime: &tokio::runtime::Handle,
) -> Result<DfsMessageResponse, DaemonError> {
    handle_daemon_dfs_message_on_runtime_with_priority(paths, command, runtime, false, None)
}

/// A detached worker has matched this return to its authenticated peer and
/// original background request. Keep ordinary receipt/authority validation,
/// while re-admitting that producer's completion without foreground preemption.
fn handle_daemon_dfs_message_on_runtime_with_background_response(
    paths: &DaemonPaths,
    command: DfsMessageCommand,
    runtime: &tokio::runtime::Handle,
    original: Option<&sinomo_dfs::DfsRoutedMessage>,
) -> Result<sinomo_dfs::DfsMessageResponse, DaemonError> {
    let _data_owner_lock = require_daemon_dfs_data_owner_lock(paths)?;
    #[cfg(any(test, feature = "test-support"))]
    deferred_work_test::before_response(&_data_owner_lock, &command, original)?;
    handle_daemon_dfs_message_on_runtime_with_priority(paths, command, runtime, true, original)
}

/// Route DATA from an actual locally owned original request. This supplies no
/// author capability: the reply publishes only through the receipt-slot
/// compare under the object's current shard lease. The scope is that current
/// assignment, not the one the attempt was planned under, so a reply that
/// crosses an epoch or replica change still reaches the executor as its
/// attempt's outcome. `None`: this node is no longer the object's primary, and
/// the reply ends its attempt unpublished.
pub(super) fn owned_repair_completion_scope(
    original: &sinomo_dfs::DfsRoutedMessage,
    returned: &sinomo_dfs::DfsRoutedMessage,
    local: &NodeId,
    shards: &[sinomo_dfs::DfsMetadataShardConfig],
) -> Result<Option<DfsMessageExecutionScope>, sinomo_dfs::DfsError> {
    let invalid = || sinomo_dfs::DfsError::Metadata {
        message: "owned repair completion does not match its current original request/assignment"
            .into(),
    };
    // A background repair and a retained version's repair both complete
    // through this scope; the reply must match the exact command identity.
    let (file_system_id, assignment, object) = match &original.message {
        sinomo_dfs::DfsNetworkMessage::RepairReplica(request) if request.background_repair => (
            &request.file_system_id,
            request.authority_shard.as_ref(),
            request.object_metadata.as_ref(),
        ),
        sinomo_dfs::DfsNetworkMessage::RepairRetainedBlob(request) => (
            &request.file_system_id,
            request.authority_shard.as_ref(),
            request.object_metadata.as_ref(),
        ),
        _ => return Err(invalid()),
    };
    let sinomo_dfs::DfsNetworkMessage::RepairReplicaResponse(response) = &returned.message else {
        return Err(invalid());
    };
    let assignment = assignment.ok_or_else(invalid)?;
    let object = object.ok_or_else(invalid)?;
    if !crate::node_transport::all_background_replica_response_identity_matches(
        local, original, returned,
    ) || assignment.file_system_id != *file_system_id
        || assignment.shard_id.trim().is_empty()
        || object.file_system_id != *file_system_id
        || object.object_id != response.object_id
    {
        return Err(invalid());
    }
    let selected = sinomo_dfs::select_metadata_shard_config_for_path_strict_default_sifs_split(
        file_system_id,
        shards,
        &object.path,
    )?
    .ok_or_else(invalid)?;
    if &selected.primary_node_id != local {
        return Ok(None);
    }
    Ok(Some(DfsMessageExecutionScope::ExactShard {
        file_system_id: selected.file_system_id.clone(),
        shard_id: sinomo_dfs::DfsMetadataShardId::new(&selected.shard_id),
    }))
}

fn handle_daemon_dfs_message_on_runtime_with_priority(
    paths: &DaemonPaths,
    command: DfsMessageCommand,
    runtime: &tokio::runtime::Handle,
    background_response: bool,
    original_repair: Option<&sinomo_dfs::DfsRoutedMessage>,
) -> Result<sinomo_dfs::DfsMessageResponse, DaemonError> {
    handle_daemon_dfs_message_on_runtime_with_native_return(
        paths,
        command,
        runtime,
        background_response,
        original_repair,
    )
}

fn handle_daemon_dfs_message_on_runtime_with_native_return(
    paths: &DaemonPaths,
    command: DfsMessageCommand,
    runtime: &tokio::runtime::Handle,
    background_response: bool,
    original_repair: Option<&sinomo_dfs::DfsRoutedMessage>,
) -> Result<sinomo_dfs::DfsMessageResponse, DaemonError> {
    let data_dir = daemon_data_dir(paths)?;
    let data_dir = SinomoDataDir::new(data_dir);
    let cluster_paths = ClusterPaths::new(&data_dir);
    let mut execution_scope = dfs_message_execution_scope(&command);
    let Some(peer_snapshot) = read_daemon_dfs_message_peer_snapshot(&cluster_paths)? else {
        return Err(DaemonError::ClusterOrphan);
    };
    let metadata_authority_preflight = if daemon_dfs_message_uses_content_read_lane(&command) {
        None
    } else {
        Some(
            runtime.block_on(warm_daemon_dfs_metadata_authority_for_peer_snapshot_async(
                &cluster_paths,
                &peer_snapshot,
                runtime,
            ))?,
        )
    };
    if !daemon_dfs_genesis_ingress_scopes(
        &peer_snapshot, &command, metadata_authority_preflight.as_ref(),
    ).map_err(DaemonDfsAuthorityPreExecutionError::into_dfs_error)?.is_empty() {
        let ingress_owner = require_daemon_dfs_data_owner_lock(paths)?;
        runtime.block_on(prepare_daemon_dfs_genesis_ingress(
            &data_dir, &cluster_paths, &peer_snapshot, &command,
            sinomo_dfs::DfsRequestOrigin::Foreground,
            metadata_authority_preflight.as_ref(), runtime, &ingress_owner,
        )).map_err(DaemonDfsAuthorityPreExecutionError::into_dfs_error)?;
    }
    let mut placement = None;
    if let Some(original) = original_repair {
        let preflight = metadata_authority_preflight.as_ref().ok_or_else(|| {
            sinomo_dfs::DfsError::Metadata {
                message: "owned repair completion has no current retained configuration".into(),
            }
        })?;
        daemon_dfs_require_retained_authority(&preflight.authority, preflight.generation)
            .map_err(DaemonDfsAuthorityPreExecutionError::into_dfs_error)?;
        // Route from one publication; the retained-authority check below is
        // the generation fence before admission.
        let shards = preflight
            .authority
            .configuration_snapshot()
            .metadata_shards(
                &match &command.routed_message.message {
                    sinomo_dfs::DfsNetworkMessage::RepairReplicaResponse(response) => {
                        response.file_system_id.clone()
                    }
                    _ => {
                        return Err(sinomo_dfs::DfsError::Metadata {
                            message:
                                "owned repair completion provenance names another reply family"
                                    .into(),
                        }
                        .into());
                    }
                },
            )?
            .ok_or_else(|| sinomo_dfs::DfsError::Metadata {
                message: "owned repair completion current configuration projection is unavailable"
                    .into(),
            })?;
        let Some(scope) = owned_repair_completion_scope(
            original,
            &command.routed_message,
            &peer_snapshot.local_node_id,
            &shards,
        )?
        else {
            // The assignment moved away: the successor's executor owns the
            // need. This reply only ends the attempt that sent it.
            if let sinomo_dfs::DfsNetworkMessage::RepairReplicaResponse(response) =
                &command.routed_message.message
            {
                crate::repair_executor::repair_executor_attempt_ended(
                    &peer_snapshot.local_node_id,
                    &(
                        response.object_id.clone(),
                        response.version.clone(),
                        response.replica_node_id.clone(),
                    ),
                    &response.request_id,
                    crate::repair_executor::DfsRepairAttemptOutcome::Superseded,
                );
            }
            return Ok(sinomo_dfs::DfsMessageResponse {
                request_id: command.request_id.clone(),
                outbound_messages: Vec::new(),
            });
        };
        execution_scope = scope;
        daemon_dfs_require_retained_authority(&preflight.authority, preflight.generation)
            .map_err(DaemonDfsAuthorityPreExecutionError::into_dfs_error)?;
        let owner = require_daemon_dfs_data_owner_lock(paths)?;
        match runtime.block_on(placement_admission::acquire_for_receipt(
            &data_dir,
            &cluster_paths,
            &peer_snapshot,
            &command,
            preflight,
            &owner,
            runtime,
        ))? {
            Some(placement_admission::PlacementAdmissionOutcome::Admitted(dispatch)) => {
                placement = Some(*dispatch);
            }
            Some(placement_admission::PlacementAdmissionOutcome::ReceiptPermitHeld) => {
                // Another live holder has the placement permit: the attempt
                // waits for its release, recording no error. The release's
                // publication wakes the executor, whose repair records it.
                #[cfg(test)]
                if let Some(hook) = daemon_dfs_pre_dispatch_test_hook(&data_dir) {
                    hook(
                        DaemonDfsPreDispatchTestPoint::ReceiptPermitHeld,
                        Some(&command),
                        None,
                    )?;
                }
                if let sinomo_dfs::DfsNetworkMessage::RepairReplicaResponse(response) =
                    &command.routed_message.message
                {
                    crate::repair_executor::repair_executor_attempt_ended(
                        &peer_snapshot.local_node_id,
                        &(
                            response.object_id.clone(),
                            response.version.clone(),
                            response.replica_node_id.clone(),
                        ),
                        &response.request_id,
                        crate::repair_executor::DfsRepairAttemptOutcome::AwaitingAuthority,
                    );
                }
                return Ok(sinomo_dfs::DfsMessageResponse {
                    request_id: command.request_id.clone(),
                    outbound_messages: Vec::new(),
                });
            }
            None => {}
        }
    }
    let mut mutation_admission = if background_response {
        let scheduler = daemon_dfs_mutation_scheduler(&data_dir)?;
        Some(runtime.block_on(admit_daemon_dfs_message(
            &scheduler,
            &execution_scope,
            false,
        ))?)
    } else {
        None
    };
    let mut attempt = attempt_daemon_dfs_message_command_with_remote_phase(
        &data_dir,
        &cluster_paths,
        &peer_snapshot,
        command,
        None,
        None,
        &execution_scope,
        original_repair.is_some(),
        original_repair.is_none(),
        metadata_authority_preflight,
        Duration::ZERO,
        &mut mutation_admission,
        runtime,
        None,
        None,
        None,
        None,
        placement
            .as_mut()
            .and_then(placement_admission::PlacementDispatch::take_cut),
        false,
        background_response,
        None,
        false,
        &mut None,
    );
    if let Some(placement) = placement {
        drop(mutation_admission.take());
        let release = placement.release();
        attempt = attempt.and_then(|result| release.map(|()| result));
    }
    let mut attempt = attempt?;
    if let DaemonDfsMessageDispatchAttempt::ReadmitOnWriteLane(reply) = attempt {
        // Run the reply under its owner's shard lane instead of the global
        // writer, as ordinary ingress does.
        let DaemonDfsUnexecutedReply { command, key, .. } = *reply;
        drop(mutation_admission.take());
        let lane_scope = DfsMessageExecutionScope::ExactShard {
            file_system_id: key.file_system_id.clone(),
            shard_id: key.shard_id.clone(),
        };
        let scheduler = daemon_dfs_mutation_scheduler(&data_dir)?;
        mutation_admission =
            Some(runtime.block_on(admit_daemon_dfs_message(&scheduler, &lane_scope, false))?);
        let preflight =
            runtime.block_on(warm_daemon_dfs_metadata_authority_for_peer_snapshot_async(
                &cluster_paths,
                &peer_snapshot,
                runtime,
            ))?;
        attempt = attempt_daemon_dfs_message_command_with_remote_phase(
            &data_dir,
            &cluster_paths,
            &peer_snapshot,
            command,
            None,
            None,
            &lane_scope,
            true,
            false,
            Some(preflight),
            Duration::ZERO,
            &mut mutation_admission,
            runtime,
            None,
            None,
            None,
            None,
            None,
            false,
            false,
            None,
            false,
            &mut None,
        )?;
    }
    let result = match attempt {
        DaemonDfsMessageDispatchAttempt::PrepareContent(_)
        | DaemonDfsMessageDispatchAttempt::ExchangeInline(_)
        | DaemonDfsMessageDispatchAttempt::WaitForContent(_)
        | DaemonDfsMessageDispatchAttempt::PrepareInlineWrite(_) => {
            unreachable!("only served inline writes may defer genesis preparation")
        }
        DaemonDfsMessageDispatchAttempt::ReadmitOnWriteLane(_) => {
            return Err(crate::DfsError::Metadata {
                message: "a reply readmitted on its write lane was redirected again".into(),
            }
            .into());
        }
        DaemonDfsMessageDispatchAttempt::Complete(result) => result,
        DaemonDfsMessageDispatchAttempt::WriteSetPending { result, .. } => Some(*result?),
        DaemonDfsMessageDispatchAttempt::AuthorityPreflightStale(retry) => {
            return Err(retry.stale.into_dfs_error().into());
        }
        DaemonDfsMessageDispatchAttempt::RemoteNamespacePhase(_, _phase) => {
            return Err(crate::DfsError::Metadata {
                message: "Repair callback cannot own a remote namespace phase".into(),
            }
            .into());
        }
    };
    let Some(result) = result else {
        return Err(DaemonError::ClusterOrphan);
    };
    let DaemonDfsMessageCommandProcessResult {
        response: message_response,
        attachment: _,
        committed_edges: _,
    } = result;
    Ok(message_response)
}

#[cfg(test)]
mod concurrent_create_tests;
#[cfg(test)]
mod genesis_cache_lookup_tests;
#[cfg(test)]
mod grouped_inline_tests;
#[cfg(test)]
mod inline_preparation_tests;

mod placement_admission;

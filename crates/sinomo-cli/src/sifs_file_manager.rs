use crate::file_manager::{
    FileManagerBackend, FileManagerEntry, FileManagerEntryKind, FileManagerMetadata,
    FileManagerRead, validated_relative_child_path,
};
#[allow(unused_imports)]
use sinomo_runtime::cluster;
use sinomo_runtime::cluster::ClusterKvPathsExt;
#[cfg(test)]
use sinomo_runtime::dfs::DfsPeerTransportFuture;
#[cfg(any(unix, test))]
use sinomo_runtime::dfs::DfsPosixCreateAttrs;
use sinomo_runtime::dfs::{
    AsyncDfsPeerTransport, DaemonDfsInspectionRequest, DaemonDfsInspectionResponse,
    DfsControlPlaneKvClient, DfsControlPlaneStore, DfsError, DfsFileSystemConfig,
    DfsMessageTransport, DfsMetadataShardConfig, DfsNamespaceOperation, DfsNodeAdvertisement,
    DfsNodeTransport, DfsObjectKind, DfsObjectRpcSendOptions, DfsOperatorObjectView,
    DfsOperatorStatus, DfsPeerTransport, DfsPeerTransportError, DfsPinAddRequest, DfsPinMode,
    DfsPlacementBlockingDiagnostic, DfsPlacementImpact, DfsPlacementNodePreview,
    DfsPlacementNodeReachability, DfsPlacementPolicy, DfsPlacementPreview,
    DfsPlacementPreviewToken, DfsPlacementReconciliationActivityCursor,
    DfsPlacementReconciliationActivityPage, DfsPlacementReconciliationActivityStatus,
    DfsPlacementReconciliationJob, DfsPlacementScope, DfsPosixDistributedFilePrefixReadOutcome,
    DfsPosixDistributedFileReadOutcome, DfsPosixError, DfsResolvedPlacementPolicy,
    DfsStableNamespaceOperationReconciliation, DfsStat, DfsWriteOptions, LocalContentStore,
    NetworkedDfsService, content_services_prefix, default_dfs_metadata_root,
    default_dfs_metadata_shards_root, default_dfs_pin_root,
    metadata_shards_prefix, open_cluster_aware_dfs_metadata_backend_for_inspection,
    open_cluster_aware_dfs_metadata_backend_for_inspection_with_topology,
    preview_placement_with_unavailable_nodes,
    select_metadata_shard_config_for_path_strict_default_sifs_split, sifs_file_system_id,
    with_cached_cluster_aware_dfs_metadata_inspection,
};
use sinomo_runtime::dfs_attachments::DfsAttachmentsExt;
use sinomo_runtime::kv::{
    KvError, KvOp, KvRevision, KvSnapshot, KvTxn, KvTxnRequest, KvTxnResponse,
};
use sinomo_runtime::local::SinomoDataDir;
use sinomo_runtime::network::{self, ClusterPaths};
use sinomo_runtime::node::NodeId;
use sinomo_runtime::test::SinomoTestAuthoritativeClusterSnapshot;
use std::collections::BTreeSet;
use std::future::Future;
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

const SIFS_PEER_TARGET_REFRESH_TTL: Duration = Duration::from_secs(1);
const SIFS_MAINTENANCE_REFRESH_TIMEOUT: Duration = Duration::from_millis(750);
/// Bound of one path inspection routed to the metadata primary of a shard
/// this node holds no copy of.
const SIFS_ROUTED_INSPECTION_TIMEOUT: Duration = Duration::from_secs(10);
const SIFS_PLACEMENT_IMPACT_PAGE_SIZE: usize = 256;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SifsWriteParentPolicy {
    MaterializeMissing,
    RequireExisting,
}

fn sifs_distributed_read_outcome(
    outcome: DfsPosixDistributedFileReadOutcome,
) -> Result<Vec<u8>, String> {
    match outcome {
        DfsPosixDistributedFileReadOutcome::Found { bytes } => Ok(bytes),
        DfsPosixDistributedFileReadOutcome::NotFound { path } => {
            Err(sinomo_runtime::api::DaemonDfsBrowserReadFileFailure::NotFound { path }.to_string())
        }
        DfsPosixDistributedFileReadOutcome::ContentUnavailable { path, detail } => Err(
            sinomo_runtime::api::DaemonDfsBrowserReadFileFailure::ContentUnavailable {
                path,
                detail,
            }
            .to_string(),
        ),
    }
}

fn sifs_distributed_prefix_read_outcome(
    outcome: DfsPosixDistributedFilePrefixReadOutcome,
) -> Result<FileManagerRead, String> {
    match outcome {
        DfsPosixDistributedFilePrefixReadOutcome::Found { read } => Ok(FileManagerRead {
            bytes: read.bytes,
            truncated: read.truncated,
        }),
        DfsPosixDistributedFilePrefixReadOutcome::NotFound { path } => {
            Err(sinomo_runtime::api::DaemonDfsBrowserReadFileFailure::NotFound { path }.to_string())
        }
        DfsPosixDistributedFilePrefixReadOutcome::ContentUnavailable { path, detail } => Err(
            sinomo_runtime::api::DaemonDfsBrowserReadFileFailure::ContentUnavailable {
                path,
                detail,
            }
            .to_string(),
        ),
    }
}

/// Resolve the process which owns clustered local storage for this exact data
/// directory. A healthy main daemon is the only production owner allowed to
/// serve clustered inspection. When no daemon is running, the legacy
/// standalone path remains available for embedded/test callers which already
/// own a process-local resident image; a locked-but-unreachable daemon never
/// falls back across the ownership boundary.
fn sifs_clustered_daemon_client(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
) -> Result<Option<sinomo_runtime::daemon::DaemonApiClient>, String> {
    sifs_clustered_daemon_client_until(data_dir, cluster_paths, None)
}

fn sifs_clustered_daemon_client_until(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    operation_deadline: Option<Instant>,
) -> Result<Option<sinomo_runtime::daemon::DaemonApiClient>, String> {
    if !cluster_paths.state.exists() {
        return Ok(None);
    }
    let state = cluster::read_cluster_state_without_kv(cluster_paths)
        .map_err(|error| format!("cannot read local cluster state: {error}"))?;
    sifs_main_client_for_state_until(data_dir, &state, operation_deadline)
}

fn sifs_main_client_for_state_until(
    data_dir: &SinomoDataDir,
    state: &sinomo_runtime::core::ClusterBootstrapState,
    operation_deadline: Option<Instant>,
) -> Result<Option<sinomo_runtime::daemon::DaemonApiClient>, String> {
    let daemon_paths = sinomo_runtime::daemon::DaemonPaths::new(data_dir);
    let probe_timeout =
        sifs_operation_remaining(operation_deadline, "probing the resident daemon")?
            .map(|remaining| remaining.min(sinomo_runtime::daemon::DAEMON_API_PROBE_TIMEOUT))
            .unwrap_or(sinomo_runtime::daemon::DAEMON_API_PROBE_TIMEOUT);
    let probe = sinomo_runtime::daemon::probe_daemon_status(&daemon_paths, probe_timeout);
    sifs_clustered_daemon_client_from_probe(state, data_dir, probe)
}

fn sifs_clustered_daemon_client_from_probe(
    state: &sinomo_runtime::core::ClusterBootstrapState,
    data_dir: &SinomoDataDir,
    probe: sinomo_runtime::daemon::DaemonProbeStatus,
) -> Result<Option<sinomo_runtime::daemon::DaemonApiClient>, String> {
    match probe {
        sinomo_runtime::daemon::DaemonProbeStatus::Running(status) => {
            let daemon_cluster = status.cluster.as_ref().ok_or_else(|| {
                "clustered SIFS inspection reached a daemon without cluster identity".to_string()
            })?;
            if daemon_cluster.cluster_id != state.cluster_id
                || daemon_cluster.node_id != state.local_node_id
                || daemon_cluster.process != sinomo_runtime::node::DAEMON_MAIN_CLUSTER_ROLE
            {
                return Err(format!(
                    "clustered SIFS inspection reached daemon cluster/node/process {}/{}/{}, expected {}/{}/{}",
                    daemon_cluster.cluster_id,
                    daemon_cluster.node_id,
                    daemon_cluster.process,
                    state.cluster_id,
                    state.local_node_id,
                    sinomo_runtime::node::DAEMON_MAIN_CLUSTER_ROLE,
                ));
            }
            Ok(Some(sinomo_runtime::daemon::DaemonApiClient::at_address(
                status.address,
            )))
        }
        sinomo_runtime::daemon::DaemonProbeStatus::Locked { .. } => Err(format!(
            "the daemon owns clustered SIFS storage at {}, but its resident inspection service is unavailable",
            data_dir.root().display(),
        )),
        sinomo_runtime::daemon::DaemonProbeStatus::NotRunning => Ok(None),
    }
}

fn sifs_operator_status_from_current_owner(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
) -> Result<DfsOperatorStatus, String> {
    let status = if let Some(client) = sifs_clustered_daemon_client(data_dir, cluster_paths)? {
        let request = sinomo_runtime::dfs::dfs_status_rpc_request()
            .map_err(|error| format!("cannot build resident DFS status request: {error}"))?;
        let response = client
            .call_request(&request)
            .map_err(|error| format!("cannot read resident DFS status: {error}"))?;
        sinomo_runtime::dfs::decode_dfs_status_rpc_response(&response)
            .map_err(|error| format!("cannot decode resident DFS status: {error}"))?
    } else {
        sinomo_runtime::dfs::inspect_cluster_aware_dfs_status(data_dir, cluster_paths)
            .map_err(|error| format!("cannot read standalone DFS status: {error}"))?
    };
    if status.cross_shard_namespace_lock_count.is_none() {
        return Err(
            "resident DFS status did not observe durable cross-shard namespace locks".to_string(),
        );
    }
    Ok(status)
}

fn sifs_object_by_path_from_current_owner(
    data_dir: &SinomoDataDir,
    cluster_paths: &ClusterPaths,
    path: &str,
) -> Result<Option<DfsOperatorObjectView>, String> {
    if let Some(client) = sifs_clustered_daemon_client(data_dir, cluster_paths)? {
        let request =
            sinomo_runtime::dfs::dfs_inspection_rpc_request(&DaemonDfsInspectionRequest::Path {
                file_system_id: sifs_file_system_id(),
                path: path.to_string(),
            })
            .map_err(|error| format!("cannot build resident DFS path inspection: {error}"))?;
        // A node inspects its own copy of the shard that serves the path. A
        // node that holds no copy of that shard has nothing local to inspect:
        // it asks the shard's primary, through the resident daemon.
        let local_node_id = cluster::read_cluster_state_without_kv(cluster_paths)
            .map_err(|error| format!("cannot read local cluster state: {error}"))?
            .local_node_id;
        let mut kv = SifsControlPlaneKvClient::new(data_dir, cluster_paths);
        kv.refresh_latest()
            .map_err(|error| format!("cannot refresh SIFS control plane: {error}"))?;
        let remote_primary = DfsControlPlaneStore::new(&mut kv)
            .select_metadata_shard_for_path_strict_default_sifs_split(&sifs_file_system_id(), path)
            .map_err(|error| format!("cannot read SIFS metadata shard for {path}: {error}"))?
            .filter(|shard| {
                shard.primary_node_id != local_node_id
                    && !shard.replica_node_ids.contains(&local_node_id)
            })
            .map(|shard| shard.primary_node_id);
        let response = match remote_primary {
            Some(primary) => {
                use sinomo_runtime::dfs::DaemonDfsApiClientExt;
                client
                    .dfs_object_rpc_to_target_with_options(
                        &primary,
                        &request,
                        DfsObjectRpcSendOptions::new(SIFS_ROUTED_INSPECTION_TIMEOUT)
                            .with_overall_timeout(SIFS_ROUTED_INSPECTION_TIMEOUT),
                    )
                    .map_err(|error| {
                        format!("cannot inspect SIFS path {path} at its metadata primary {primary}: {error}")
                    })?
            }
            None => client
                .call_request(&request)
                .map_err(|error| format!("cannot inspect resident SIFS path {path}: {error}"))?,
        };
        return match sinomo_runtime::dfs::decode_dfs_inspection_rpc_response(&response)
            .map_err(|error| format!("cannot decode resident SIFS path {path}: {error}"))?
        {
            DaemonDfsInspectionResponse::Path { object } => Ok(object),
            response => Err(format!(
                "resident SIFS path inspection returned an unexpected response: {response:?}"
            )),
        };
    }
    with_cached_cluster_aware_dfs_metadata_inspection(data_dir, cluster_paths, |metadata| {
        sinomo_runtime::dfs::DfsOperatorInspector::new(metadata)
            .object_by_path(&sifs_file_system_id(), path)
            .map_err(Into::into)
    })
    .map_err(|error| format!("cannot inspect standalone SIFS path {path}: {error}"))
}

/// Closed test-fault restriction DATA, never holder or publication authority.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct DfsLocalBlobDamageExpectation {
    pub file_system_id: String,
    pub object_id: String,
    pub version: String,
    pub content_hash: String,
    pub size_bytes: u64,
    pub node_id: String,
    pub path: String,
}

fn validate_local_blob_damage_expectation(
    stat: &DfsStat,
    local_node_id: &str,
    expected: Option<&DfsLocalBlobDamageExpectation>,
) -> Result<(), String> {
    let Some(expected) = expected else {
        return Ok(());
    };
    let actual = DfsLocalBlobDamageExpectation {
        file_system_id: stat.file_system_id.to_string(),
        object_id: stat.object_id.to_string(),
        version: stat.version.to_string(),
        content_hash: stat.content_hash.clone().unwrap_or_default(),
        size_bytes: stat
            .size_bytes
            .ok_or_else(|| "damage identity has no native size".to_owned())?,
        node_id: local_node_id.to_owned(),
        path: stat.path.clone(),
    };
    if actual != *expected {
        return Err(format!(
            "damage expected identity differs from actual native tuple: expected={expected:?} actual={actual:?}"
        ));
    }
    if !stat
        .current_locations
        .iter()
        .any(|node| node.as_str() != local_node_id)
    {
        return Err("damage refuses the last known current location".into());
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct SifsFileManagerBackend {
    data_dir: SinomoDataDir,
    rpc_runtime: SifsRpcRuntime,
    /// Clustered ordinary operations borrow the daemon's resident owner rather
    /// than decoding a second local metadata image in every caller process.
    resident: Option<crate::app_api::RemoteSifsBrowser>,
    /// Configured caller identity only. Main is resolved at each operation;
    /// construction neither owns storage nor certifies a current DFS view.
    deferred_main_identity: Option<(sinomo_runtime::core::Id, NodeId)>,
    #[cfg(test)]
    native_test_main: Option<crate::app_api::RemoteSifsBrowser>,
    resident_node_id: Option<NodeId>,
    service: OnceLock<Mutex<NetworkedDfsService<DfsNodeTransport>>>,
    service_initialization: Mutex<()>,
    local_catalog_authoritative: AtomicBool,
    /// `None` marks a strict read-only backend. Writable backends defer
    /// authority rebind/recovery until their first mutation so cold reads stay
    /// observational.
    mutation_bootstrapped: Mutex<Option<bool>>,
    peer_targets_refreshed_at: Mutex<Option<Instant>>,
    replica_candidates: Vec<NodeId>,
}

/// Narrow, metadata-less requester for the one-shot DFS throughput probe.
///
/// This handle deliberately exposes only the three write stages used by
/// `cluster.dfs.bulk-write`: create its parent directory, create or replace
/// files under a known parent, and hand post-commit maintenance back to the
/// resident daemon.
/// General SIFS callers use [`SifsFileManagerBackend`], which delegates ordinary
/// clustered work to the resident daemon and retains the local engine for
/// standalone and specialized operations.
#[derive(Debug)]
pub(crate) struct SifsOneShotBulkWriteRequester {
    data_dir: SinomoDataDir,
    local_node_id: NodeId,
    service: Mutex<NetworkedDfsService<DfsNodeTransport>>,
    control_plane: SifsOneShotBulkWriteControlPlaneKvClient,
}

/// A metadata-only, observational SIFS view.
///
/// This is deliberately a separate type from [`SifsFileManagerBackend`]. An
/// observation must never construct a networked DFS service: service bootstrap
/// owns namespace initialization, recovery, and replication work, all of which
/// are mutations even when the caller only intends to inspect status.
///
/// Its operational metrics are also limited to durable, lane-independent
/// state. Whether authoritative writes are frozen is a property of one
/// long-lived backend instance: a cold inspection handle intentionally has no
/// process-local authority binding and therefore cannot report the daemon
/// lane's writability. Callers that need that evidence must exercise the live
/// daemon mutation lane.
#[derive(Clone, Debug)]
pub(crate) struct SifsFileManagerObservation {
    data_dir: SinomoDataDir,
    node_id: NodeId,
}

#[derive(Clone, Debug)]
pub(crate) struct SifsFileManagerObservationSnapshot {
    pub(crate) metrics: SifsFileManagerObservationMetrics,
    pub(crate) operator_status: DfsOperatorStatus,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SifsFileManagerObservationMetrics {
    pub(crate) object_count: usize,

    pub(crate) repair_job_count: usize,
    pub(crate) repair_attempt_count: usize,
    pub(crate) pending_write_count: usize,
    pub(crate) pending_metadata_replication_count: usize,
    pub(crate) cross_shard_namespace_lock_count: usize,
}

#[derive(Debug)]
pub(crate) struct SifsParallelReadPool {
    workers: Vec<SifsFileManagerBackend>,
}

#[derive(Clone, Debug)]
pub(crate) struct SifsMetadataPrimaryTransferReport {
    pub(crate) file_system_id: String,
    pub(crate) shard_id: String,
    pub(crate) previous_primary_node_id: String,
    pub(crate) new_primary_node_id: String,
    pub(crate) previous_epoch: u64,
    pub(crate) new_epoch: u64,
    pub(crate) changed: bool,
    pub(crate) shard: DfsMetadataShardConfig,
    pub(crate) local_node_id: String,
}

impl SifsFileManagerObservation {
    pub(crate) fn open(data_dir: &SinomoDataDir) -> Result<Self, String> {
        let cluster_paths = ClusterPaths::new(data_dir);
        let node_id = if cluster_paths.state.exists() {
            cluster::read_cluster_state_without_kv(&cluster_paths)
                .map_err(|error| format!("cannot read local cluster state: {error}"))?
                .local_node_id
        } else {
            return Err("SIFS requires an initialized node".into());
        };
        Ok(Self {
            data_dir: data_dir.clone(),
            node_id,
        })
    }

    pub(crate) fn open_with_deadline(
        data_dir: &SinomoDataDir,
        deadline: Instant,
    ) -> Result<Self, String> {
        let operation_deadline = Some(deadline);
        sifs_operation_remaining(operation_deadline, "opening the SIFS observation")?;
        let observation = Self::open(data_dir)?;
        sifs_operation_remaining(operation_deadline, "opening the SIFS observation")?;
        Ok(observation)
    }

    pub(crate) fn node_label(&self) -> String {
        self.node_id.to_string()
    }

    #[cfg(test)]
    pub(crate) fn metadata_shard_for_path(
        &self,
        path: &str,
    ) -> Result<Option<DfsMetadataShardConfig>, String> {
        let path = normalize_sifs_path(path)?;
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        if !cluster_paths.state.exists() {
            return Ok(None);
        }
        let mut kv = SifsSnapshotControlPlaneKvClient::new(&cluster_paths);
        DfsControlPlaneStore::new(&mut kv)
            .select_metadata_shard_for_path_strict_default_sifs_split(&sifs_file_system_id(), &path)
            .map_err(|error| format!("cannot read SIFS metadata shard for {path}: {error}"))
    }

    pub(crate) fn metadata_shard_for_path_at_authority(
        &self,
        path: &str,
        authority: &SinomoTestAuthoritativeClusterSnapshot,
    ) -> Result<Option<DfsMetadataShardConfig>, String> {
        let path = normalize_sifs_path(path)?;
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        let expected_source = cluster_paths.kv_paths().snapshot;
        if authority.source() != expected_source {
            return Err(format!(
                "SIFS observation authority source {} does not match local cluster snapshot {}",
                authority.source().display(),
                expected_source.display()
            ));
        }
        let mut kv = SifsSnapshotControlPlaneKvClient::from_validated_snapshot(
            &cluster_paths,
            authority.snapshot(),
        );
        DfsControlPlaneStore::new(&mut kv)
            .select_metadata_shard_for_path_strict_default_sifs_split(&sifs_file_system_id(), &path)
            .map_err(|error| {
                format!("cannot read authoritative SIFS metadata shard for {path}: {error}")
            })
    }

    pub(crate) fn object_by_path(
        &self,
        path: &str,
    ) -> Result<Option<DfsOperatorObjectView>, String> {
        let path = normalize_sifs_path(path)?;
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        sifs_object_by_path_from_current_owner(&self.data_dir, &cluster_paths, &path)
    }

    pub(crate) fn operational_snapshot(
        &self,
    ) -> Result<SifsFileManagerObservationSnapshot, String> {
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        if !cluster_paths.state.exists() {
            return Err("cluster SIFS observation requires local cluster state".to_string());
        }
        let operator_status =
            sifs_operator_status_from_current_owner(&self.data_dir, &cluster_paths)?;
        let cross_shard_namespace_lock_count = operator_status
            .cross_shard_namespace_lock_count
            .ok_or_else(|| {
                "resident DFS status did not observe durable cross-shard namespace locks"
                    .to_string()
            })?;

        let pending_metadata_replication_count = operator_status
            .metadata_shards
            .iter()
            .filter(|shard| shard.primary_node_id.as_ref() == Some(&self.node_id))
            .flat_map(|shard| &shard.replica_lag)
            .filter(|replica| replica.lag_entries != 0)
            .count();
        let metrics = SifsFileManagerObservationMetrics {
            object_count: operator_status.object_count,

            repair_job_count: operator_status.pending_repair_count,
            repair_attempt_count: operator_status.repair_attempt_count,
            pending_write_count: operator_status.pending_write_count,
            pending_metadata_replication_count,
            cross_shard_namespace_lock_count,
        };
        Ok(SifsFileManagerObservationSnapshot {
            metrics,
            operator_status,
        })
    }
}

impl SifsFileManagerBackend {
    pub(crate) fn open(data_dir: &SinomoDataDir) -> Result<Self, String> {
        let rpc_runtime = SifsRpcRuntime::new()?;
        #[cfg(all(feature = "dfs-test-support", not(test)))]
        if let Some(opened) =
            sinomo_runtime::vfs::native_test_support::open_registered(data_dir, None)
        {
            let opened = opened.map_err(|error| error.to_string())?;
            let backend = Self::from_service(data_dir, rpc_runtime, opened.service, true, None)?;
            // The registered native service already carries its authoritative
            // control-plane client; retain that same owner for mutations.
            backend
                .local_catalog_authoritative
                .store(true, Ordering::Release);
            return Ok(backend);
        }
        if let Some(backend) = Self::open_resident(data_dir, rpc_runtime.clone(), true, None)? {
            return Ok(backend);
        }
        let service = open_sifs_service_with_hydration(data_dir, &rpc_runtime, false)?;
        Self::from_service(data_dir, rpc_runtime, service, true, None)
    }

    pub(crate) fn open_with_deadline(
        data_dir: &SinomoDataDir,
        deadline: Instant,
    ) -> Result<Self, String> {
        let operation_deadline = Some(deadline);
        sifs_operation_remaining(operation_deadline, "creating the SIFS RPC runtime")?;
        let rpc_runtime = SifsRpcRuntime::new()?;
        sifs_operation_remaining(operation_deadline, "creating the SIFS RPC runtime")?;
        if let Some(backend) =
            Self::open_resident(data_dir, rpc_runtime.clone(), true, operation_deadline)?
        {
            return Ok(backend);
        }
        let service = open_sifs_service_with_hydration_until(
            data_dir,
            &rpc_runtime,
            false,
            operation_deadline,
        )?;
        sifs_operation_remaining(operation_deadline, "opening the SIFS backend")?;
        Self::from_service(data_dir, rpc_runtime, service, true, operation_deadline)
    }

    pub(crate) fn open_read_only(data_dir: &SinomoDataDir) -> Result<Self, String> {
        let rpc_runtime = SifsRpcRuntime::new()?;
        Self::open_read_only_with_runtime(data_dir, rpc_runtime)
    }

    pub(crate) fn open_read_only_with_deadline(
        data_dir: &SinomoDataDir,
        deadline: Instant,
    ) -> Result<Self, String> {
        let operation_deadline = Some(deadline);
        sifs_operation_remaining(operation_deadline, "creating the SIFS RPC runtime")?;
        let rpc_runtime = SifsRpcRuntime::new()?;
        if let Some(backend) =
            Self::open_resident(data_dir, rpc_runtime.clone(), false, operation_deadline)?
        {
            return Ok(backend);
        }
        let service =
            open_sifs_service_read_only_until(data_dir, &rpc_runtime, operation_deadline)?;
        sifs_operation_remaining(operation_deadline, "opening the read-only SIFS backend")?;
        Self::from_service(data_dir, rpc_runtime, service, false, operation_deadline)
    }

    fn open_read_only_with_runtime(
        data_dir: &SinomoDataDir,
        rpc_runtime: SifsRpcRuntime,
    ) -> Result<Self, String> {
        if let Some(backend) = Self::open_resident(data_dir, rpc_runtime.clone(), false, None)? {
            return Ok(backend);
        }
        let service = open_sifs_service_read_only(data_dir, &rpc_runtime)?;
        Self::from_service(data_dir, rpc_runtime, service, false, None)
    }

    fn from_service(
        data_dir: &SinomoDataDir,
        rpc_runtime: SifsRpcRuntime,
        mut service: NetworkedDfsService<DfsNodeTransport>,
        writable: bool,
        operation_deadline: Option<Instant>,
    ) -> Result<Self, String> {
        let clustered = ClusterPaths::new(data_dir).state.exists();
        let mutation_bootstrapped = if writable && !clustered {
            // A brand-new standalone SIFS has no daemon projection or remote
            // authority to wait for, and its fixed namespace must exist before
            // FileManagerState performs its initial stat/list. Keep this local
            // initialization eager while clustered opens stay observational.
            sifs_operation_remaining(operation_deadline, "initializing standalone SIFS")?;
            let previous_deadline = operation_deadline
                .map(|deadline| service.set_transport_operation_deadline(Some(deadline)));
            let bootstrap = service
                .bootstrap_distributed_sifs()
                .map_err(|error| format!("cannot initialize standalone SIFS: {error}"));
            if let Some(previous_deadline) = previous_deadline {
                service.set_transport_operation_deadline(previous_deadline);
            }
            bootstrap?;
            sifs_operation_remaining(operation_deadline, "initializing standalone SIFS")?;
            Some(true)
        } else {
            writable.then_some(false)
        };
        let configuration = service.published_configuration_snapshot().ok().flatten();
        let replica_candidates =
            sifs_replica_candidates(data_dir, service.node_id(), configuration.as_deref());
        Ok(Self {
            data_dir: data_dir.clone(),
            rpc_runtime,
            resident: None,
            deferred_main_identity: None,
            #[cfg(test)]
            native_test_main: None,
            resident_node_id: None,
            service: OnceLock::from(Mutex::new(service)),
            service_initialization: Mutex::new(()),
            local_catalog_authoritative: AtomicBool::new(false),
            mutation_bootstrapped: Mutex::new(mutation_bootstrapped),
            peer_targets_refreshed_at: Mutex::new(Some(Instant::now())),
            replica_candidates,
        })
    }

    fn open_resident(
        data_dir: &SinomoDataDir,
        rpc_runtime: SifsRpcRuntime,
        writable: bool,
        operation_deadline: Option<Instant>,
    ) -> Result<Option<Self>, String> {
        let cluster_paths = ClusterPaths::new(data_dir);
        if !cluster_paths.state.exists() {
            return Ok(None);
        }
        sifs_operation_remaining(operation_deadline, "reading local cluster identity")?;
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .map_err(|error| format!("cannot read local cluster identity: {error}"))?;
        sifs_operation_remaining(operation_deadline, "reading local cluster identity")?;
        let node_id = state.local_node_id;
        Ok(Some(Self {
            data_dir: data_dir.clone(),
            rpc_runtime,
            resident: None,
            deferred_main_identity: Some((state.cluster_id, node_id.clone())),
            #[cfg(test)]
            native_test_main: None,
            resident_node_id: Some(node_id.clone()),
            service: OnceLock::new(),
            service_initialization: Mutex::new(()),
            local_catalog_authoritative: AtomicBool::new(false),
            mutation_bootstrapped: Mutex::new(writable.then_some(false)),
            peer_targets_refreshed_at: Mutex::new(None),
            replica_candidates: sifs_replica_candidates(
                data_dir,
                &node_id,
                sifs_open_configuration(data_dir).as_deref(),
            ),
        }))
    }

    #[cfg(test)]
    fn from_resident_owner(
        data_dir: &SinomoDataDir,
        rpc_runtime: SifsRpcRuntime,
        writable: bool,
        operation_deadline: Option<Instant>,
        resident: crate::app_api::RemoteSifsBrowser,
        node_id: NodeId,
    ) -> Result<Self, String> {
        let status: sinomo_runtime::api::DaemonDfsBrowserStatusResponse = resident
            .with_operation_deadline(operation_deadline)
            .read_rpc(
                sinomo_runtime::api::DAEMON_DFS_BROWSER_STATUS_ROUTE,
                &sinomo_runtime::api::DaemonDfsBrowserStatusRequest::node_only(),
            )?;
        if status.node_id != node_id.to_string() {
            return Err("resident DFS browser returned another node identity".into());
        }
        // This constructor performs no DFS metadata open or local bootstrap.
        // A disabled/unavailable owner fails above, never falls back locally.
        Ok(Self {
            data_dir: data_dir.clone(),
            rpc_runtime,
            resident: Some(resident),
            deferred_main_identity: None,
            #[cfg(test)]
            native_test_main: None,
            resident_node_id: Some(node_id.clone()),
            service: OnceLock::new(),
            service_initialization: Mutex::new(()),
            local_catalog_authoritative: AtomicBool::new(false),
            mutation_bootstrapped: Mutex::new(writable.then_some(false)),
            peer_targets_refreshed_at: Mutex::new(None),
            replica_candidates: sifs_replica_candidates(
                data_dir,
                &node_id,
                sifs_open_configuration(data_dir).as_deref(),
            ),
        })
    }

    fn resident_client(
        &self,
        operation_deadline: Option<Instant>,
        mutation: bool,
    ) -> Result<Option<crate::app_api::RemoteSifsBrowser>, String> {
        if mutation
            && self
                .mutation_bootstrapped
                .lock()
                .map_err(|_| "SIFS mutation bootstrap lock is poisoned".to_string())?
                .is_none()
        {
            return Err("this SIFS backend is read-only".into());
        }
        sifs_operation_remaining(operation_deadline, "resident SIFS request")?;
        if let Some((cluster_id, node_id)) = &self.deferred_main_identity {
            let resolve = || -> Result<crate::app_api::RemoteSifsBrowser, String> {
                let state =
                    cluster::read_cluster_state_without_kv(&ClusterPaths::new(&self.data_dir))
                        .map_err(|error| {
                            format!("cannot read configured SIFS identity: {error}")
                        })?;
                if &state.cluster_id != cluster_id || &state.local_node_id != node_id {
                    return Err(
                        "configured SIFS caller node/cluster identity changed; reopen the backend"
                            .into(),
                    );
                }
                #[cfg(test)]
                let native_test_main = self.native_test_main.clone().or_else(|| {
                    crate::native_test_fixture::browser(&self.data_dir, self.rpc_runtime.runtime.handle())
                });
                #[cfg(test)]
                if let Some(client) = &native_test_main {
                    // This hook only adapts an actual isolated native registry.
                    // The stopped owner rejects the request; no healthy reply,
                    // identity or authority is supplied by the fixture.
                    let client = client.with_operation_deadline(operation_deadline);
                    let status: sinomo_runtime::api::DaemonDfsBrowserStatusResponse = client
                        .read_rpc(
                            sinomo_runtime::api::DAEMON_DFS_BROWSER_STATUS_ROUTE,
                            &sinomo_runtime::api::DaemonDfsBrowserStatusRequest::node_only(),
                        )?;
                    if status.node_id != node_id.to_string() {
                        return Err("native Main returned another node identity".into());
                    }
                    return Ok(client);
                }
                let client =
                    sifs_main_client_for_state_until(&self.data_dir, &state, operation_deadline)?
                        .ok_or_else(|| {
                        "daemon is not running; authoritative SIFS operations require Main"
                            .to_string()
                    })?;
                sifs_operation_remaining(operation_deadline, "resolving resident Main")?;
                Ok(crate::app_api::RemoteSifsBrowser::for_main_owner(
                    self.data_dir.clone(),
                    client.address().to_string(),
                    node_id.clone(),
                    self.rpc_runtime.runtime.handle(),
                )
                .with_operation_deadline(operation_deadline))
            };
            return resolve().map(Some).map_err(|error| {
                if mutation {
                    format!("cannot prepare SIFS mutation authority: {error}")
                } else {
                    error
                }
            });
        }
        Ok(self
            .resident
            .as_ref()
            .map(|client| client.with_operation_deadline(operation_deadline)))
    }

    fn local_service(
        &self,
        operation_deadline: Option<Instant>,
        authoritative: bool,
    ) -> Result<&Mutex<NetworkedDfsService<DfsNodeTransport>>, String> {
        if let Some(service) = self.service.get() {
            return Ok(service);
        }
        let _initialization = loop {
            match self.service_initialization.try_lock() {
                Ok(guard) => break guard,
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    return Err("SIFS local service initialization lock is poisoned".into());
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    let remaining = sifs_operation_remaining(
                        operation_deadline,
                        "waiting for SIFS local service initialization",
                    )?;
                    std::thread::sleep(remaining.map_or(Duration::from_millis(1), |remaining| {
                        remaining.min(Duration::from_millis(1))
                    }));
                }
            }
        };
        if self.service.get().is_none() {
            let cluster_paths = ClusterPaths::new(&self.data_dir);
            let authoritative = authoritative && cluster_paths.state.exists();
            let service = if authoritative {
                open_sifs_service_with_authoritative_catalog_until(
                    &self.data_dir,
                    &self.rpc_runtime,
                    SifsControlPlaneKvClient::new(&self.data_dir, &cluster_paths),
                    operation_deadline,
                )?
            } else if self
                .mutation_bootstrapped
                .lock()
                .map_err(|_| "SIFS mutation bootstrap lock is poisoned".to_string())?
                .is_none()
            {
                open_sifs_service_read_only_until(
                    &self.data_dir,
                    &self.rpc_runtime,
                    operation_deadline,
                )?
            } else {
                open_sifs_service_with_hydration_until(
                    &self.data_dir,
                    &self.rpc_runtime,
                    false,
                    operation_deadline,
                )?
            };
            self.local_catalog_authoritative
                .store(authoritative, Ordering::Release);
            self.service
                .set(Mutex::new(service))
                .map_err(|_| "SIFS local service initialized twice".to_string())?;
        }
        Ok(self
            .service
            .get()
            .expect("local service initialized under its lock"))
    }

    fn lock_service(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, NetworkedDfsService<DfsNodeTransport>>, String> {
        self.local_service(None, false)?
            .lock()
            .map_err(|_| "SIFS service lock is poisoned".to_string())
    }

    fn lock_service_with_deadline(
        &self,
        operation_deadline: Option<Instant>,
    ) -> Result<std::sync::MutexGuard<'_, NetworkedDfsService<DfsNodeTransport>>, String> {
        let Some(deadline) = operation_deadline else {
            return self.lock_service();
        };
        loop {
            match self.local_service(operation_deadline, false)?.try_lock() {
                Ok(service) => return Ok(service),
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    return Err("SIFS service lock is poisoned".to_string());
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    let remaining = sifs_operation_remaining(
                        Some(deadline),
                        "waiting for the SIFS service lock",
                    )?
                    .expect("deadline is present");
                    std::thread::sleep(Duration::from_millis(1).min(remaining));
                }
            }
        }
    }

    fn lock_service_for_mutation(
        &self,
        operation_deadline: Option<Instant>,
    ) -> Result<std::sync::MutexGuard<'_, NetworkedDfsService<DfsNodeTransport>>, String> {
        self.resident_client(operation_deadline, true)?;
        self.local_service(operation_deadline, true)?;
        let mut service = self.lock_service_with_deadline(operation_deadline)?;
        let mut mutation_bootstrapped = self
            .mutation_bootstrapped
            .lock()
            .map_err(|_| "SIFS mutation bootstrap lock is poisoned".to_string())?;
        let Some(bootstrapped) = mutation_bootstrapped.as_mut() else {
            return Err("this SIFS backend is read-only".to_string());
        };
        if *bootstrapped {
            return Ok(service);
        }

        sifs_operation_remaining(operation_deadline, "preparing SIFS mutation authority")?;
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        if cluster_paths.state.exists() && !self.local_catalog_authoritative.load(Ordering::Acquire)
        {
            // No mutation has been submitted through this client yet. Its cold
            // backend may have opened an older checkpoint epoch; build both
            // the routing backend and control client from one admitted catalog.
            *service = open_sifs_service_with_authoritative_catalog_until(
                &self.data_dir,
                &self.rpc_runtime,
                SifsControlPlaneKvClient::new(&self.data_dir, &cluster_paths),
                operation_deadline,
            )
            .map_err(|error| format!("cannot prepare SIFS mutation authority: {error}"))?;
            self.local_catalog_authoritative
                .store(true, Ordering::Release);
        }
        let previous_deadline = operation_deadline
            .map(|deadline| service.set_transport_operation_deadline(Some(deadline)));
        let bootstrap = service
            .bootstrap_distributed_sifs()
            .map_err(|error| format!("cannot prepare SIFS mutation authority: {error}"));
        if let Some(previous_deadline) = previous_deadline {
            service.set_transport_operation_deadline(previous_deadline);
        }
        bootstrap?;
        sifs_operation_remaining(operation_deadline, "preparing SIFS mutation authority")?;
        *bootstrapped = true;
        Ok(service)
    }

    fn refresh_service_peer_targets(&self, service: &mut NetworkedDfsService<DfsNodeTransport>) {
        self.refresh_service_peer_targets_with_deadline(service, None);
    }

    fn refresh_service_peer_targets_with_deadline(
        &self,
        service: &mut NetworkedDfsService<DfsNodeTransport>,
        operation_deadline: Option<Instant>,
    ) {
        let now = Instant::now();
        if operation_deadline.is_some() {
            let needs_refresh = match self.peer_targets_refreshed_at.try_lock() {
                Ok(refreshed_at) => refreshed_at
                    .as_ref()
                    .is_none_or(|last| now.duration_since(*last) >= SIFS_PEER_TARGET_REFRESH_TTL),
                Err(_) => false,
            };
            if !needs_refresh {
                return;
            }
            if self.refresh_service_peer_targets_now(service, operation_deadline)
                && let Ok(mut refreshed_at) = self.peer_targets_refreshed_at.try_lock()
            {
                *refreshed_at = Some(Instant::now());
            }
            return;
        }
        if let Ok(mut refreshed_at) = self.peer_targets_refreshed_at.lock() {
            if refreshed_at
                .as_ref()
                .is_some_and(|last| now.duration_since(*last) < SIFS_PEER_TARGET_REFRESH_TTL)
            {
                return;
            }
            if self.refresh_service_peer_targets_now(service, operation_deadline) {
                *refreshed_at = Some(Instant::now());
            }
            return;
        }
        let _ = self.refresh_service_peer_targets_now(service, operation_deadline);
    }

    fn refresh_service_peer_targets_now(
        &self,
        service: &mut NetworkedDfsService<DfsNodeTransport>,
        operation_deadline: Option<Instant>,
    ) -> bool {
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        if !cluster_paths.state.exists() {
            return false;
        }
        if let Some(deadline) = operation_deadline
            && sifs_operation_remaining(Some(deadline), "refreshing SIFS peer targets").is_err()
        {
            return false;
        }
        // Peers come from the operation's published configuration: its members
        // and provider offers. A file operation never reads or rematerializes
        // cluster KV to refresh the transport's authorized node set, and keeps
        // its current peers while no such publication is held.
        let Ok(state) = cluster::read_cluster_state_without_kv_cached_shared(&cluster_paths) else {
            return false;
        };
        let Ok(configuration) = service.published_configuration_snapshot() else {
            return false;
        };
        let Ok(Some(peer_node_ids)) = sifs_configured_peer_node_ids(configuration.as_deref(), &state)
        else {
            return false;
        };
        service.refresh_peer_targets(peer_node_ids);
        true
    }

    pub(crate) fn publish_metadata_after_mutation(&self) -> Result<(), String> {
        self.publish_metadata_after_mutation_with_deadline(None)
    }

    fn publish_metadata_after_mutation_with_deadline(
        &self,
        operation_deadline: Option<Instant>,
    ) -> Result<(), String> {
        if (self.resident.is_some() || self.deferred_main_identity.is_some())
            && self.service.get().is_none()
        {
            // The resident owner captured committed follow-up work before its
            // reply; a client must not reopen local stores to repeat it.
            return Ok(());
        }
        if let Err(error) = self.finish_pending_mutation_dispatch(operation_deadline) {
            // The namespace/content mutation has already crossed its durable
            // commit edge. Detached sends and metadata publication are
            // replay-safe maintenance owned by the daemon; reporting their
            // deadline as a mutation failure would invite an unsafe retry of
            // an operation which already took effect.
            eprintln!(
                "warning: follow-up DFS maintenance was deferred after a committed mutation; durable daemon maintenance will retry: {error}"
            );
            return Ok(());
        }
        Ok(())
    }

    /// Preserve caller dispatch errors as warnings after a conditional commit.
    /// The real Main already retained and scheduled its committed metadata work.
    fn publish_metadata_after_conditional_mutation_warning(&self) -> Option<String> {
        self.finish_pending_mutation_dispatch(None)
            .err()
            .map(|error| format!("follow-up DFS dispatch preparation failed: {error}"))
    }

    /// Finish already-owned outgoing calls. This never republishes caller data;
    /// Main owns every committed-effect publication before its reply returns.
    pub(crate) fn finish_pending_mutation_dispatch(
        &self,
        operation_deadline: Option<Instant>,
    ) -> Result<(), String> {
        if let Ok(mut service) = self.lock_service_with_deadline(operation_deadline) {
            let previous_deadline = operation_deadline
                .map(|deadline| service.set_transport_operation_deadline(Some(deadline)));
            let result: Result<(), String> = (|| {
                sifs_operation_remaining(operation_deadline, "detached DFS sends")?;
                service
                    .flush_detached_transport_sends()
                    .map_err(|error| error.to_string())?;
                let response_wait =
                    sifs_operation_remaining(operation_deadline, "pending routed write responses")?
                        .map(|remaining| remaining.min(network::DEFAULT_NETWORK_TIMEOUT))
                        .unwrap_or(network::DEFAULT_NETWORK_TIMEOUT);
                service
                    .process_incoming_until_pending_routed_writes_ready(response_wait)
                    .map_err(|error| error.to_string())?;
                sifs_operation_remaining(operation_deadline, "pending routed write responses")?;
                Ok(())
            })();
            if let Some(previous_deadline) = previous_deadline {
                service.set_transport_operation_deadline(previous_deadline);
            }
            result?;
        }
        Ok(())
    }

    /// The node id objects written here are placed on (the local SIFS node).
    pub(crate) fn node_label(&self) -> String {
        if let Some(node_id) = &self.resident_node_id {
            return node_id.to_string();
        }
        self.lock_service()
            .map(|service| service.node_id().to_string())
            .unwrap_or_default()
    }

    pub(crate) fn read_file(&self, path: &str) -> Result<Vec<u8>, String> {
        let path = normalize_sifs_path(path)?;
        if let Some(client) = self.resident_client(None, false)? {
            return client.read_file(&path);
        }
        let mut service = self.lock_service()?;
        self.refresh_service_peer_targets(&mut service);
        match service.posix_open_current_file_stream(&path) {
            Ok(mut local) => {
                let size_bytes = usize::try_from(local.size_bytes).map_err(|_| {
                    format!("cannot read SIFS file {path}: length does not fit usize")
                })?;
                let mut bytes = Vec::new();
                bytes.try_reserve_exact(size_bytes).map_err(|_| {
                    format!("cannot read SIFS file {path}: cannot reserve {size_bytes} bytes")
                })?;
                local
                    .reader
                    .read_to_end(&mut bytes)
                    .map_err(|error| format!("cannot read SIFS file {path}: {error}"))?;
                return Ok(bytes);
            }
            Err(DfsPosixError::NotFound { .. }) => {}
            Err(error) => return Err(format!("cannot read SIFS file {path}: {error}")),
        }

        // `FileManagerBackend` remains a Vec-returning compatibility API, but
        // remote DFS now returns its response head before any body bytes and
        // preserves transport-owned chunks until this final boundary.
        let remote = match block_on_sifs_posix_future(
            &self.rpc_runtime,
            service.posix_open_remote_file_stream(&path),
        ) {
            Ok(remote) => remote,
            Err(DfsPosixError::NotFound { .. }) => {
                // The legacy streaming API uses NotFound for both namespace
                // absence and an exact content version that no source can
                // serve. Reclassify only this error path through the typed
                // bounded-state read; normal remote streaming remains
                // unchanged.
                let outcome = service
                    .posix_read_file_distributed_outcome(&path)
                    .map_err(|error| format!("cannot read SIFS file {path}: {error}"))?;
                return sifs_distributed_read_outcome(outcome);
            }
            Err(error) => return Err(format!("cannot read SIFS file {path}: {error}")),
        };
        drop(service);
        block_on_sifs_posix_future(&self.rpc_runtime, remote.collect_to_vec())
            .map_err(|error| format!("cannot read SIFS file {path}: {error}"))
    }

    pub(crate) fn read_object_range(
        &self,
        request: &sinomo_runtime::api::DaemonDfsBrowserReadObjectRangeRequest,
    ) -> Result<Vec<u8>, String> {
        if let Some(client) = self.resident_client(None, false)? {
            return client.read_object_range(request);
        }
        let identity = sinomo_runtime::dfs::DfsFileVersionIdentity {
            file_system_id: sifs_file_system_id(),
            object_id: sinomo_runtime::dfs::DfsObjectId::new(&request.object_id)
                .map_err(|e| e.to_string())?,
            version: sinomo_runtime::dfs::DfsVersion::new(&request.version)
                .map_err(|e| e.to_string())?,
        };
        let mut service = self.lock_service()?;
        self.refresh_service_peer_targets(&mut service);
        service
            .read_sifs_version_range(
                &identity,
                &request.content_hash,
                request.size_bytes,
                request.offset,
                request.length,
            )
            .map_err(|e| e.to_string())
    }

    pub(crate) fn read_object_version(
        &self,
        object_id: &str,
        version: &str,
        content_hash: &str,
        size_bytes: u64,
    ) -> Result<Vec<u8>, String> {
        if let Some(client) = self.resident_client(None, false)? {
            return client.read_object_version(object_id, version, content_hash, size_bytes);
        }
        let object_id = sinomo_runtime::dfs::DfsObjectId::new(object_id)
            .map_err(|error| format!("invalid SIFS object id: {error}"))?;
        let version = sinomo_runtime::dfs::DfsVersion::new(version)
            .map_err(|error| format!("invalid SIFS version: {error}"))?;
        let mut service = self.lock_service()?;
        self.refresh_service_peer_targets(&mut service);
        service
            .read_object_version_content(&object_id, &version, content_hash, Some(size_bytes))
            .map_err(|error| {
                format!("cannot read SIFS object {object_id} at version {version}: {error}")
            })
    }

    pub(crate) fn dfs_stat(&self, path: &str) -> Result<DfsStat, String> {
        let path = normalize_sifs_path(path)?;
        if let Some(client) = self.resident_client(None, false)? {
            return sifs_stat_from_daemon(resident_sifs_stat(&client, &path)?);
        }
        let mut service = self.lock_service()?;
        self.refresh_service_peer_targets(&mut service);
        service
            .posix_stat_distributed(&path)
            .map_err(|error| format!("cannot inspect {path}: {error}"))
    }

    pub(crate) fn resolved_placement(
        &self,
        stat: &DfsStat,
    ) -> Result<DfsResolvedPlacementPolicy, String> {
        if let Some(client) = self.resident_client(None, false)? {
            return resident_sifs_stat(&client, &stat.path)?
                .placement
                .ok_or_else(|| "resident SIFS stat omitted resolved placement".into());
        }
        let mut service = self.lock_service()?;
        service
            .resolved_placement_policy_for_path(
                &stat.path,
                stat.policy.clone(),
                stat.current_locations.len().max(1),
            )
            .map_err(|error| format!("cannot resolve SIFS placement for {}: {error}", stat.path))
    }

    fn preview_materialized_placement_with_paged_impact(
        &self,
        base_config: &DfsFileSystemConfig,
        config: &DfsFileSystemConfig,
        metadata_shards: &[DfsMetadataShardConfig],
        stat: &DfsStat,
        candidates: Vec<DfsNodeAdvertisement>,
        observer_node_id: NodeId,
        scope: DfsPlacementScope,
        cluster_paths: &ClusterPaths,
    ) -> Result<
        (
            DfsPlacementPreview,
            BTreeSet<NodeId>,
            Vec<DfsNodeAdvertisement>,
        ),
        String,
    > {
        if candidates.is_empty() {
            return Err("cannot apply SIFS placement without content candidates".to_string());
        }
        let object_fence = sinomo_runtime::dfs::DfsPlacementPreviewObjectFence::from(stat);
        let connectivity = sifs_placement_connectivity_snapshot(cluster_paths);
        let unavailable_node_ids = connectivity.explicitly_unavailable_node_ids();
        let mut preview = preview_placement_with_unavailable_nodes(
            config,
            metadata_shards,
            &stat.path,
            stat.object_id.clone(),
            stat.version.clone(),
            stat.policy.clone(),
            observer_node_id,
            stat.current_locations.clone(),
            candidates.clone(),
            // The caller already materialized additions and removals in this
            // config. In particular, None here must preserve inherited-policy
            // previews instead of accidentally re-adding the removed rule.
            None,
            scope,
            &unavailable_node_ids,
        )
        .map_err(|error| format!("cannot preview SIFS placement: {error}"))?;

        let mut impact = DfsPlacementImpact::default();
        let mut cursor = None;
        loop {
            // The DFS service is shared by foreground file-manager work. Hold
            // its mutex for one bounded metadata page, then release it before
            // resuming from the returned cursor.
            let page = {
                let mut service = self.lock_service()?;
                service
                    .placement_impact_page_for_config_with_unavailable_nodes(
                        config,
                        &stat.path,
                        scope,
                        &candidates,
                        cursor.as_ref(),
                        SIFS_PLACEMENT_IMPACT_PAGE_SIZE,
                        &unavailable_node_ids,
                    )
                    .map_err(|error| format!("cannot preview SIFS placement impact: {error}"))?
            };
            sinomo_runtime::dfs::merge_placement_impact(&mut impact, &page.impact);
            merge_sifs_placement_page_diagnostics(&mut preview, page.blocking_diagnostics);
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        if !preview.blocking_diagnostics.is_empty() {
            impact.complete = false;
        }
        preview.impact = impact;
        // Impact scans can span multiple pages. Refresh the observational view
        // once afterward so a desired node that transitioned down cannot slip
        // through the apply gate on a stale plan.
        let refreshed_connectivity = sifs_placement_connectivity_snapshot(cluster_paths);
        enrich_sifs_placement_preview_reachability(&mut preview, &refreshed_connectivity);
        let compatibility_state = cluster::read_cluster_state_without_kv(cluster_paths)
            .map_err(|error| format!("cannot verify placement daemon compatibility: {error}"))?;
        if let Some(diagnostic) =
            sinomo_runtime::dfs::placement_reconciliation_compatibility_diagnostic(
                &compatibility_state,
            )
            && !preview.blocking_diagnostics.contains(&diagnostic)
        {
            preview.blocking_diagnostics.push(diagnostic);
            preview.impact.complete = false;
        }
        // Preserve the exact exclusions used for planning even if a node
        // recovers during the paged scan, and also include nodes that became
        // explicitly unavailable before apply.
        let mut reconciliation_unavailable_node_ids = unavailable_node_ids;
        reconciliation_unavailable_node_ids.extend(preview.unavailable_node_ids());
        sinomo_runtime::dfs::bind_placement_preview_token(
            &mut preview,
            base_config,
            config,
            &stat.path,
            scope,
            &object_fence,
            &candidates,
            &reconciliation_unavailable_node_ids,
        )
        .map_err(|error| format!("cannot seal SIFS placement preview: {error}"))?;
        Ok((preview, reconciliation_unavailable_node_ids, candidates))
    }

    pub(crate) fn preview_placement(
        &self,
        path: &str,
        policy: Option<DfsPlacementPolicy>,
        scope: DfsPlacementScope,
    ) -> Result<DfsPlacementPreview, String> {
        if let Some(client) = self.resident_client(None, false)? {
            return client.preview_placement(path, policy, scope);
        }
        let path = normalize_sifs_path(path)?;
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        if !cluster_paths.state.exists() {
            return Err("managed SIFS placement requires a cluster".to_string());
        }
        let mut kv = SifsControlPlaneKvClient::new(&self.data_dir, &cluster_paths);
        kv.refresh_latest()
            .map_err(|error| format!("cannot refresh SIFS control plane: {error}"))?;
        let base_config = DfsControlPlaneStore::new(&mut kv)
            .get_file_system_config(&sifs_file_system_id())
            .map_err(|error| format!("cannot read SIFS placement policy: {error}"))?
            .ok_or_else(|| "SIFS cluster policy is unavailable".to_string())?;
        let metadata_shards = DfsControlPlaneStore::new(&mut kv)
            .list_metadata_shards(&sifs_file_system_id())
            .map_err(|error| format!("cannot read SIFS metadata shards: {error}"))?;
        let mut config = base_config.clone();
        match policy {
            Some(policy) => {
                let rule = sinomo_runtime::dfs::normalize_placement_rule(&path, scope, policy)
                    .map_err(|error| format!("invalid SIFS placement policy: {error}"))?;
                sinomo_runtime::dfs::upsert_placement_rule(&mut config.subtree_policies, rule);
            }
            None => {
                sinomo_runtime::dfs::remove_placement_rule(
                    &mut config.subtree_policies,
                    &path,
                    scope,
                )
                .map_err(|error| format!("invalid SIFS placement path: {error}"))?;
            }
        }
        let (stat, candidates, observer_node_id) = {
            let mut service = self.lock_service()?;
            self.refresh_service_peer_targets(&mut service);
            let stat = service
                .posix_stat_distributed(&path)
                .map_err(|error| format!("cannot inspect {path}: {error}"))?;
            let candidates = service
                .placement_content_candidates()
                .map_err(|error| format!("cannot read SIFS placement candidates: {error}"))?;
            (stat, candidates, service.node_id().clone())
        };
        let (preview, _, _) = self.preview_materialized_placement_with_paged_impact(
            &base_config,
            &config,
            &metadata_shards,
            &stat,
            candidates,
            observer_node_id,
            scope,
            &cluster_paths,
        )?;
        Ok(preview)
    }

    pub(crate) fn update_placement(
        &self,
        path: &str,
        policy: Option<DfsPlacementPolicy>,
        scope: DfsPlacementScope,
        expected_preview_token: DfsPlacementPreviewToken,
    ) -> Result<crate::app_api::SifsPlacementUpdateOutcome, String> {
        if let Some(client) = self.resident_client(None, true)? {
            return client.update_placement(path, policy, scope, expected_preview_token);
        }
        let path = normalize_sifs_path(path)?;
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        if !cluster_paths.state.exists() {
            return Err("managed SIFS placement requires a cluster".to_string());
        }
        let (stat, candidates, observer_node_id) = {
            let mut service = self.lock_service()?;
            self.refresh_service_peer_targets(&mut service);
            let stat = service
                .posix_stat_distributed(&path)
                .map_err(|error| format!("cannot inspect {path}: {error}"))?;
            let candidates = service
                .placement_content_candidates()
                .map_err(|error| format!("cannot read SIFS placement candidates: {error}"))?;
            (stat, candidates, service.node_id().clone())
        };
        let mut kv = SifsControlPlaneKvClient::new(&self.data_dir, &cluster_paths);
        kv.refresh_latest()
            .map_err(|error| format!("cannot refresh SIFS control plane: {error}"))?;
        let mut store = DfsControlPlaneStore::new(&mut kv);
        let expected = store
            .get_file_system_config(&sifs_file_system_id())
            .map_err(|error| format!("cannot read SIFS placement policy: {error}"))?
            .ok_or_else(|| "SIFS cluster policy is unavailable".to_string())?;
        let metadata_shards = store
            .list_metadata_shards(&sifs_file_system_id())
            .map_err(|error| format!("cannot read SIFS metadata shards: {error}"))?;
        let mut desired = expected.clone();
        match policy {
            Some(policy) => {
                let rule = sinomo_runtime::dfs::normalize_placement_rule(&path, scope, policy)
                    .map_err(|error| format!("invalid SIFS placement policy: {error}"))?;
                sinomo_runtime::dfs::upsert_placement_rule(&mut desired.subtree_policies, rule);
            }
            None => {
                sinomo_runtime::dfs::remove_placement_rule(
                    &mut desired.subtree_policies,
                    &path,
                    scope,
                )
                .map_err(|error| format!("invalid SIFS placement path: {error}"))?;
            }
        }
        let (preview, unavailable_node_ids, candidate_snapshot) = self
            .preview_materialized_placement_with_paged_impact(
                &expected,
                &desired,
                &metadata_shards,
                &stat,
                candidates,
                observer_node_id,
                scope,
                &cluster_paths,
            )?;
        if !expected_preview_token.is_well_formed()
            || expected_preview_token != preview.preview_token
        {
            return Err(
                "SIFS placement preview is stale; refresh the preview and review the updated plan before applying"
                    .to_string(),
            );
        }
        if !preview.is_satisfiable() {
            return Err(sifs_placement_blocking_error(&preview.blocking_diagnostics));
        }
        let now = time::OffsetDateTime::now_utc()
            .unix_timestamp_nanos()
            .try_into()
            .unwrap_or(1_000_000_000);
        let job = sinomo_runtime::dfs::build_placement_reconciliation_job(
            sinomo_runtime::core::Id::generate().to_string(),
            &desired,
            path,
            scope,
            unavailable_node_ids,
            candidate_snapshot,
            None,
            now,
        )
        .map_err(|error| format!("cannot build SIFS placement reconciliation: {error}"))?;
        let committed = store
            .compare_and_put_placement_update(&expected, &desired, &job)
            .map_err(|error| format!("cannot save SIFS placement policy: {error}"))?
            .ok_or_else(|| {
                "SIFS placement policy changed concurrently; refresh the preview and retry"
                    .to_string()
            })?;
        // Reconciliation belongs to the main daemon, whose exclusive
        // data-owner lock makes prior-session permit recovery safe. A short-
        // lived CLI process must never become an indistinguishable placement
        // authority holder while that daemon remains active.
        Ok(crate::app_api::SifsPlacementUpdateOutcome {
            preview,
            reconciliation: committed.reconciliation,
            committed_revision: committed.revision.0,
            visibility: sinomo_runtime::api::DfsPlacementConfigurationVisibility::Pending {
                detail: "no resident configuration publication owner was available to confirm visibility".into(),
            },
        })
    }

    pub(crate) fn placement_progress(
        &self,
        job_id: &str,
    ) -> Result<DfsPlacementReconciliationJob, String> {
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        let mut kv = SifsControlPlaneKvClient::new(&self.data_dir, &cluster_paths);
        kv.refresh_latest()
            .map_err(|error| format!("cannot refresh SIFS control plane: {error}"))?;
        DfsControlPlaneStore::new(&mut kv)
            .placement_reconciliation(&sifs_file_system_id(), job_id)
            .map_err(|error| format!("cannot read SIFS placement progress: {error}"))?
            .ok_or_else(|| format!("unknown SIFS placement reconciliation job: {job_id}"))
    }

    pub(crate) fn placement_activity(
        &self,
        statuses: &[DfsPlacementReconciliationActivityStatus],
        path_prefix: Option<&str>,
        cursor: Option<&DfsPlacementReconciliationActivityCursor>,
        limit: usize,
    ) -> Result<DfsPlacementReconciliationActivityPage, String> {
        if cursor.is_some_and(|cursor| cursor.job_id.trim().is_empty()) {
            return Err("SIFS placement activity cursor has an empty job id".to_string());
        }
        let path_prefix = path_prefix.map(normalize_sifs_path).transpose()?;
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        let mut kv = SifsControlPlaneKvClient::new(&self.data_dir, &cluster_paths);
        kv.refresh_latest()
            .map_err(|error| format!("cannot refresh SIFS control plane: {error}"))?;
        let page = DfsControlPlaneStore::new(&mut kv)
            .placement_reconciliation_activity(
                &sifs_file_system_id(),
                statuses,
                path_prefix.as_deref(),
                cursor,
                limit,
            )
            .map_err(|error| format!("cannot read SIFS placement activity: {error}"))?;
        Ok(page)
    }

    pub(crate) fn list_dir_for_optional_read(
        &self,
        path: &str,
    ) -> Result<Vec<FileManagerEntry>, String> {
        let path = normalize_sifs_path(path)?;
        if let Some(client) = self.resident_client(None, false)? {
            return resident_sifs_list(&client, &path, ResidentList::Optional);
        }
        self.list_dir(&path)
    }

    pub(crate) fn list_dir_shallow(&self, path: &str) -> Result<Vec<FileManagerEntry>, String> {
        if let Some(client) = self.resident_client(None, false)? {
            return resident_sifs_list(&client, &normalize_sifs_path(path)?, ResidentList::Shallow);
        }
        let path = normalize_sifs_path(path)?;
        let mut service = self.lock_service()?;
        self.refresh_service_peer_targets(&mut service);
        service
            .posix_list_dir_distributed(&path)
            .map(|entries| {
                entries
                    .into_iter()
                    .map(|entry| FileManagerEntry {
                        name: entry.name,
                        path: entry.path,
                        kind: sifs_entry_kind(&entry.kind),
                        size: None,
                    })
                    .collect()
            })
            .map_err(|error| format!("cannot list {path}: {error}"))
    }

    pub(crate) fn debug_remove_local_loose_blob_for_path_with_expectation(
        &self,
        path: &str,
        expected: Option<&DfsLocalBlobDamageExpectation>,
    ) -> Result<(DfsStat, Option<sinomo_runtime::dfs::ContentManifest>), String> {
        let stat = self.dfs_stat(path)?;
        let local_node_id = self.node_label();
        if !stat
            .current_locations
            .iter()
            .any(|node_id| node_id.as_str() == local_node_id)
        {
            return Err(format!(
                "local node {local_node_id} is not a current location for {path}: {:?}",
                stat.current_locations
            ));
        }
        // This optional harness input restricts the existing fault. It never
        // grants holder permission, selects a different object, or bypasses the
        // fresh native stat above. Legacy path-only callers retain their path.
        validate_local_blob_damage_expectation(&stat, &local_node_id, expected)?;
        let Some(content_hash) = stat.content_hash.as_deref() else {
            return Err(format!("{path} has no content hash to damage"));
        };
        let store = LocalContentStore::new(self.data_dir.dfs_dir().join("content"))
            .map_err(|error| format!("cannot open DFS content store: {error}"))?;
        let manifest = if expected.is_some() {
            let size = stat
                .size_bytes
                .ok_or_else(|| format!("{path} has no exact size to damage"))?;
            let Some((manifest, reader)) = store
                .open_object_content_range_stream(stat.object_id.as_str(), content_hash, size, 0, 0)
                .map_err(|error| format!("cannot verify local native damage manifest: {error}"))?
            else {
                return Err("fault recipient has no live native object content manifest".into());
            };
            if manifest.object_id != stat.object_id.as_str()
                || manifest.content_hash != content_hash
                || manifest.size_bytes != size
                || !manifest.extents.is_empty()
            {
                return Err(
                    "fault recipient manifest is not the exact loose content identity".into(),
                );
            }
            // The zero range resolves the live manifest but exposes no full
            // length. Borrow the existing native blob reader for its actual
            // file length without reading or hashing the whole payload.
            let blob = store
                .open_blob_stream(content_hash)
                .map_err(|error| format!("cannot verify local loose blob length: {error}"))?;
            if blob.size_bytes() != size {
                return Err(
                    "fault recipient loose blob length differs from the exact native size".into(),
                );
            }
            drop(blob);
            // Do not retain a temporary read pin over the real deletion.
            drop(reader);
            Some(manifest)
        } else {
            None
        };
        store
            .debug_remove_loose_blob(content_hash)
            .map_err(|error| format!("cannot remove local loose blob for {path}: {error}"))?;
        Ok((stat, manifest))
    }

    pub(crate) fn read_files(&self, paths: &[String]) -> Vec<Result<Vec<u8>, String>> {
        let mut normalized = Vec::with_capacity(paths.len());
        let mut results = (0..paths.len()).map(|_| None).collect::<Vec<_>>();
        for (index, path) in paths.iter().enumerate() {
            match normalize_sifs_path(path) {
                Ok(path) => normalized.push((index, path)),
                Err(error) => results[index] = Some(Err(error)),
            }
        }
        let resident = match self.resident_client(None, false) {
            Ok(client) => client,
            Err(error) => {
                for (index, _) in &normalized {
                    results[*index] = Some(Err(error.clone()));
                }
                return finish_sifs_batch_read_results(paths, results);
            }
        };
        if let Some(client) = resident {
            if !normalized.is_empty() {
                let read_paths = normalized
                    .iter()
                    .map(|(_, path)| path.clone())
                    .collect::<Vec<_>>();
                match client.read_files(&read_paths) {
                    Ok(reads)
                        if reads.len() == normalized.len()
                            && reads
                                .iter()
                                .zip(&normalized)
                                .all(|((returned, _), (_, path))| returned == path) =>
                    {
                        for ((index, _), (_, read)) in normalized.into_iter().zip(reads) {
                            results[index] = Some(read);
                        }
                    }
                    Ok(_) => {
                        for (index, _) in normalized {
                            results[index] =
                                Some(Err("resident SIFS batch returned mismatched paths".into()));
                        }
                    }
                    Err(error) => {
                        for (index, _) in normalized {
                            results[index] = Some(Err(error.clone()));
                        }
                    }
                }
            }
            return finish_sifs_batch_read_results(paths, results);
        }
        if !normalized.is_empty() {
            match self.lock_service() {
                Ok(mut service) => {
                    self.refresh_service_peer_targets(&mut service);
                    let read_paths = normalized
                        .iter()
                        .map(|(_, path)| path.clone())
                        .collect::<Vec<_>>();
                    for ((index, path), result) in normalized
                        .into_iter()
                        .zip(service.posix_read_files_distributed_outcomes(&read_paths))
                    {
                        results[index] = Some(
                            result
                                .map_err(|error| format!("cannot read SIFS file {path}: {error}"))
                                .and_then(sifs_distributed_read_outcome),
                        );
                    }
                }
                Err(error) => {
                    for (index, path) in normalized {
                        results[index] =
                            Some(Err(format!("cannot read SIFS file {path}: {error}")));
                    }
                }
            }
        }
        finish_sifs_batch_read_results(paths, results)
    }

    pub(crate) fn open_parallel_read_pool(
        &self,
        requested_workers: usize,
    ) -> Result<SifsParallelReadPool, String> {
        let worker_count = sifs_parallel_read_worker_count(requested_workers);
        let rpc_runtime = SifsRpcRuntime::new()?;
        let mut workers = Vec::with_capacity(worker_count);
        for _ in 0..worker_count {
            workers.push(Self::open_read_only_with_runtime(
                &self.data_dir,
                rpc_runtime.clone(),
            )?);
        }
        Ok(SifsParallelReadPool { workers })
    }

    pub(crate) fn write_file(&self, path: &str, bytes: &[u8]) -> Result<(), String> {
        self.write_file_with_options(
            path,
            bytes,
            false,
            true,
            SifsWriteParentPolicy::MaterializeMissing,
            None,
        )
    }

    pub(crate) fn file_attachment(
        &self,
        request: sinomo_runtime::dfs::DfsAttachmentRequest,
    ) -> Result<sinomo_runtime::dfs::DfsAttachmentResponse, String> {
        let mutation = request.is_mutation();
        let mut service = if mutation {
            self.lock_service_for_mutation(None)?
        } else {
            self.lock_service()?
        };
        self.refresh_service_peer_targets(&mut service);
        let options = if matches!(
            &request,
            sinomo_runtime::dfs::DfsAttachmentRequest::ClaimGeneration { .. }
                | sinomo_runtime::dfs::DfsAttachmentRequest::Put { .. }
                | sinomo_runtime::dfs::DfsAttachmentRequest::Delete { .. }
        ) {
            service
                .posix_stat_distributed(&request.source().path)
                .map_err(|e| e.to_string())?;
            Some(sifs_write_options(
                &mut service,
                &request.source().path,
                &self.replica_candidates,
            )?)
        } else {
            None
        };
        let result = service
            .file_attachment(request, options)
            .map_err(|e| e.to_string());
        drop(service);
        if mutation {
            let _ = self.publish_metadata_after_conditional_mutation_warning();
        }
        result
    }

    pub(crate) fn upload_file_attachment<R: std::io::Read + std::io::Seek>(
        &self,
        request: sinomo_runtime::dfs::DfsAttachmentUploadRequest,
        reader: R,
    ) -> Result<sinomo_runtime::dfs::DfsAttachmentResponse, String> {
        let mut service = self.lock_service_for_mutation(None)?;
        self.refresh_service_peer_targets(&mut service);
        service
            .posix_stat_distributed(&request.source.path)
            .map_err(|e| e.to_string())?;
        let options =
            sifs_write_options(&mut service, &request.source.path, &self.replica_candidates)?;
        let result = service
            .file_attachment_from_reader(request, reader, options)
            .map_err(|e| e.to_string());
        drop(service);
        let _ = self.publish_metadata_after_conditional_mutation_warning();
        result
    }

    pub(crate) fn replace_file_if_version(
        &self,
        path: &str,
        expected_object_id: &str,
        expected_version: &str,
        bytes: &[u8],
    ) -> Result<sinomo_runtime::api::DaemonDfsBrowserReplaceFileIfVersionOutcome, String> {
        use sinomo_runtime::api::DaemonDfsBrowserReplaceFileIfVersionOutcome as Outcome;
        if let Some(client) = self.resident_client(None, true)? {
            return client.replace_file_if_version(
                path,
                expected_object_id,
                expected_version,
                bytes,
            );
        }

        let path = match normalize_sifs_path(path) {
            Ok(path) => path,
            Err(detail) => return Ok(Outcome::Rejected { detail }),
        };
        let object_id = match sinomo_runtime::dfs::DfsObjectId::new(expected_object_id) {
            Ok(object_id) => object_id,
            Err(error) => {
                return Ok(Outcome::Rejected {
                    detail: format!("invalid expected SIFS object id: {error}"),
                });
            }
        };
        let version = match sinomo_runtime::dfs::DfsVersion::new(expected_version) {
            Ok(version) => version,
            Err(error) => {
                return Ok(Outcome::Rejected {
                    detail: format!("invalid expected SIFS version: {error}"),
                });
            }
        };
        let mut service = self.lock_service_for_mutation(None)?;
        self.refresh_service_peer_targets(&mut service);
        let options = match sifs_write_options(&mut service, &path, &self.replica_candidates) {
            Ok(options) => options,
            Err(detail) => return Ok(Outcome::Rejected { detail }),
        };
        let stat = match service
            .posix_replace_file_if_version(&path, &object_id, &version, bytes, options)
        {
            Ok(stat) => stat,
            Err(error) => return Ok(sifs_conditional_write_error(error)),
        };
        drop(service);
        let maintenance_warning = self
            .publish_metadata_after_conditional_mutation_warning()
            .map(|error| {
                format!(
                    "the file version committed, but follow-up DFS maintenance needs retry: {error}"
                )
            });
        Ok(Outcome::Committed {
            receipt: sifs_write_receipt(&stat),
            maintenance_warning,
        })
    }

    pub(crate) fn write_file_with_deadline(
        &self,
        path: &str,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), String> {
        self.write_file_with_options(
            path,
            bytes,
            false,
            true,
            SifsWriteParentPolicy::MaterializeMissing,
            Some(deadline),
        )
    }

    /// Capture the ordinary managed write options before an interruption.
    /// The retained DATA never substitutes for current Main publication guards.
    pub(crate) fn ordinary_write_options_until(
        &self,
        path: &str,
        deadline: Instant,
    ) -> Result<DfsWriteOptions, String> {
        let path = normalize_sifs_path(path)?;
        let mut service = self.lock_service_for_mutation(Some(deadline))?;
        self.refresh_service_peer_targets_with_deadline(&mut service, Some(deadline));
        sifs_operation_remaining(Some(deadline), "capturing ordinary write options")?;
        sifs_write_options(&mut service, &path, &self.replica_candidates)
    }

    /// Settle a genuinely seeded file before a probe interrupts its assignment.
    /// This uses the normal Main barrier and shares the probe's existing budget.
    pub(crate) fn sync_file_until(
        &self,
        path: &str,
        deadline: Instant,
    ) -> Result<sinomo_runtime::dfs::DfsPosixFileSyncCertificate, String> {
        let path = normalize_sifs_path(path)?;
        sifs_operation_remaining(Some(deadline), "syncing the seeded file")?;
        let mut service = self.lock_service_for_mutation(Some(deadline))?;
        self.refresh_service_peer_targets_with_deadline(&mut service, Some(deadline));
        let previous = service.set_transport_operation_deadline(Some(deadline));
        if let Some(previous) = previous {
            service.set_transport_operation_deadline(Some(previous.min(deadline)));
        }
        let result = service.posix_sync_file(&path, sinomo_runtime::dfs::DfsPosixSyncKind::File);
        service.set_transport_operation_deadline(previous);
        result.map_err(|error| format!("cannot sync seeded file {path}: {error}"))
    }

    /// Keep the typed result and caller-owned ID on the existing normal Main
    /// route. Setup failures remain separate from the actual write result.
    pub(crate) fn write_file_with_original_operation_until(
        &self,
        path: &str,
        bytes: &[u8],
        operation_id: &str,
        options: DfsWriteOptions,
        deadline: Instant,
    ) -> Result<Result<DfsStat, sinomo_runtime::dfs::DfsPosixError>, String> {
        let path = normalize_sifs_path(path)?;
        sifs_operation_remaining(Some(deadline), "stable ordinary write")?;
        let mut service = self.lock_service_for_mutation(Some(deadline))?;
        self.refresh_service_peer_targets_with_deadline(&mut service, Some(deadline));
        let previous = service.set_transport_operation_deadline(Some(deadline));
        let result =
            service.posix_write_file_with_operation_id(&path, bytes, options, operation_id);
        service.set_transport_operation_deadline(previous);
        Ok(result)
    }

    pub(crate) fn reconcile_original_write_until(
        &self,
        path: &str,
        object_id: &sinomo_runtime::dfs::DfsObjectId,
        operation_id: &str,
        content_hash: &str,
        size: u64,
        deadline: Instant,
    ) -> Result<
        Result<
            sinomo_runtime::dfs::DfsStableWriteOperationReconciliation,
            sinomo_runtime::dfs::DfsError,
        >,
        String,
    > {
        let path = normalize_sifs_path(path)?;
        sifs_operation_remaining(Some(deadline), "reconciling original write")?;
        let mut service = self.lock_service_for_mutation(Some(deadline))?;
        self.refresh_service_peer_targets_with_deadline(&mut service, Some(deadline));
        let previous = service.set_transport_operation_deadline(Some(deadline));
        let result = service.reconcile_stable_write_operation(
            &path,
            object_id,
            operation_id,
            content_hash,
            size,
        );
        service.set_transport_operation_deadline(previous);
        Ok(result)
    }

    pub(crate) fn write_file_wait_for_commit_with_deadline(
        &self,
        path: &str,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), String> {
        self.write_file_with_deadline(path, bytes, deadline)
    }

    /// Writes only while the path's parent remains present.
    ///
    /// The authoritative DFS create transaction rechecks and touches that
    /// parent atomically with the child publication. Do not materialize a
    /// missing parent in this wrapper: if a concurrent `rmdir` wins, recreating
    /// the directory as a separate mutation can leave it visible when the
    /// child request later fails or has an indeterminate delivery result.
    pub(crate) fn write_file_with_existing_parent_wait_for_commit_with_deadline(
        &self,
        path: &str,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), String> {
        self.write_file_with_options(
            path,
            bytes,
            false,
            true,
            SifsWriteParentPolicy::RequireExisting,
            Some(deadline),
        )
    }

    pub(crate) fn write_file_with_foreground_replica_repair_deadline(
        &self,
        path: &str,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), String> {
        self.write_file_with_options(
            path,
            bytes,
            true,
            true,
            SifsWriteParentPolicy::MaterializeMissing,
            Some(deadline),
        )
    }

    pub(crate) fn rename_with_deadline(
        &self,
        from: &str,
        to: &str,
        deadline: Instant,
    ) -> Result<(), String> {
        self.rename_with_operation_deadline(from, to, Some(deadline))
    }

    /// Initialize the stable-operation fallback under the caller's whole
    /// deadline before it reserves a smaller deadline for each delivery attempt.
    /// No caller namespace mutation is submitted by this preflight.
    pub(crate) fn prepare_stable_namespace_mutation_until(
        &self,
        deadline: Instant,
    ) -> Result<(), String> {
        sifs_operation_remaining(Some(deadline), "preparing stable SIFS namespace mutation")?;
        let service = self.lock_service_for_mutation(Some(deadline))?;
        drop(service);
        sifs_operation_remaining(Some(deadline), "preparing stable SIFS namespace mutation")?;
        Ok(())
    }

    pub(crate) fn rename_with_operation_id_and_deadline(
        &self,
        from: &str,
        to: &str,
        operation_id: &str,
        deadline: Instant,
    ) -> Result<(), String> {
        let from = normalize_sifs_path(from)?;
        let to = normalize_sifs_path(to)?;
        self.run_namespace_mutation_with_deadline(Some(deadline), "SIFS rename", |service| {
            service
                .posix_rename_with_operation_id(&from, &to, operation_id)
                .map(|_| ())
                .map_err(|error| format!("cannot rename SIFS item {from} to {to}: {error}"))
        })
    }

    pub(crate) fn reconcile_rename_with_operation_id_and_deadline(
        &self,
        from: &str,
        to: &str,
        operation_id: &str,
        deadline: Instant,
    ) -> Result<DfsStableNamespaceOperationReconciliation, String> {
        let from = normalize_sifs_path(from)?;
        let to = normalize_sifs_path(to)?;
        let operation_deadline = Some(deadline);
        sifs_operation_remaining(operation_deadline, "SIFS rename reconciliation")?;
        let mut service = self.lock_service_with_deadline(operation_deadline)?;
        let previous_deadline = service.set_transport_operation_deadline(Some(deadline));
        let result = (|| {
            self.refresh_service_peer_targets_with_deadline(&mut service, operation_deadline);
            sifs_operation_remaining(operation_deadline, "refreshing SIFS peer targets")?;
            service
                .reconcile_stable_namespace_operation(
                    operation_id,
                    &DfsNamespaceOperation::Rename {
                        from: from.clone(),
                        to: to.clone(),
                    },
                )
                .map_err(|error| {
                    format!(
                        "cannot reconcile SIFS rename {from} to {to} under operation {operation_id}: DFS error: {error}"
                    )
                })
        })();
        service.set_transport_operation_deadline(previous_deadline);
        result
    }

    pub(crate) fn delete_file_with_deadline(
        &self,
        path: &str,
        deadline: Instant,
    ) -> Result<(), String> {
        self.delete_file_with_operation_deadline(path, Some(deadline))
    }

    pub(crate) fn remove_with_deadline(&self, path: &str, deadline: Instant) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        if let Some(client) = self.resident_client(Some(deadline), true)? {
            let stat = resident_sifs_stat(&client, &path)?;
            return client.delete(&path, stat.kind == DfsObjectKind::Directory);
        }
        self.run_namespace_mutation_with_deadline(
            Some(deadline),
            "SIFS path remove",
            |service| match service.posix_unlink(&path) {
                Ok(_) => Ok(()),
                Err(DfsPosixError::IsDirectory { .. }) => service
                    .posix_rmdir(&path)
                    .map(|_| ())
                    .map_err(|error| {
                        format!(
                            "cannot delete SIFS directory {path}: {error}; only empty directories can be deleted"
                        )
                    }),
                Err(error) => Err(format!("cannot delete SIFS file {path}: {error}")),
            },
        )
    }

    fn run_namespace_mutation_with_deadline(
        &self,
        operation_deadline: Option<Instant>,
        operation: &str,
        mutation: impl FnOnce(&mut NetworkedDfsService<DfsNodeTransport>) -> Result<(), String>,
    ) -> Result<(), String> {
        sifs_operation_remaining(operation_deadline, operation)?;
        let mut service = self.lock_service_for_mutation(operation_deadline)?;
        let previous_deadline = operation_deadline
            .map(|deadline| service.set_transport_operation_deadline(Some(deadline)));
        let result = (|| {
            self.refresh_service_peer_targets_with_deadline(&mut service, operation_deadline);
            sifs_operation_remaining(operation_deadline, "refreshing SIFS peer targets")?;
            mutation(&mut service)
        })();
        if let Some(previous_deadline) = previous_deadline {
            service.set_transport_operation_deadline(previous_deadline);
        }
        result?;
        drop(service);
        self.publish_metadata_after_mutation_with_deadline(operation_deadline)
    }

    fn rename_with_operation_deadline(
        &self,
        from: &str,
        to: &str,
        operation_deadline: Option<Instant>,
    ) -> Result<(), String> {
        if let Some(client) = self.resident_client(operation_deadline, true)? {
            return client.rename(&normalize_sifs_path(from)?, &normalize_sifs_path(to)?);
        }
        let from = normalize_sifs_path(from)?;
        let to = normalize_sifs_path(to)?;
        self.run_namespace_mutation_with_deadline(operation_deadline, "SIFS rename", |service| {
            service
                .posix_rename(&from, &to)
                .map(|_| ())
                .map_err(|error| format!("cannot rename SIFS item {from} to {to}: {error}"))
        })
    }

    fn delete_file_with_operation_deadline(
        &self,
        path: &str,
        operation_deadline: Option<Instant>,
    ) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        if let Some(client) = self.resident_client(operation_deadline, true)? {
            return client.delete(&path, false);
        }
        self.run_namespace_mutation_with_deadline(
            operation_deadline,
            "SIFS file delete",
            |service| {
                service
                    .posix_unlink(&path)
                    .map(|_| ())
                    .map_err(|error| format!("cannot delete SIFS file {path}: {error}"))
            },
        )
    }

    pub(crate) fn create_dir_all_deferred_publish_until(
        &self,
        path: &str,
        deadline: Instant,
    ) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        let operation_deadline = Some(deadline);
        sifs_operation_remaining(operation_deadline, "SIFS directory create")?;
        let mut service = self.lock_service_for_mutation(operation_deadline)?;
        let previous_deadline = service.set_transport_operation_deadline(Some(deadline));
        let result = (|| {
            self.refresh_service_peer_targets_with_deadline(&mut service, operation_deadline);
            sifs_operation_remaining(operation_deadline, "refreshing SIFS peer targets")?;
            service
                .posix_mkdir_all(&path)
                .map(|_| ())
                .map_err(|error| format!("cannot create SIFS directory {path}: {error}"))
        })();
        service.set_transport_operation_deadline(previous_deadline);
        result
    }

    fn write_file_with_options(
        &self,
        path: &str,
        bytes: &[u8],
        foreground_replica_repair: bool,
        publish_metadata: bool,
        parent_policy: SifsWriteParentPolicy,
        operation_deadline: Option<Instant>,
    ) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        sifs_operation_remaining(operation_deadline, "SIFS write")?;
        if !foreground_replica_repair
            && publish_metadata
            && parent_policy == SifsWriteParentPolicy::MaterializeMissing
            && let Some(client) = self.resident_client(operation_deadline, true)?
        {
            // Use the production committed API. Options that its current wire
            // contract cannot express retain the existing local engine below.
            return client.write_file(&path, bytes);
        }
        let mut service = self.lock_service_for_mutation(operation_deadline)?;
        let previous_deadline = operation_deadline
            .map(|deadline| service.set_transport_operation_deadline(Some(deadline)));
        let result = (|| {
            self.refresh_service_peer_targets_with_deadline(&mut service, operation_deadline);
            sifs_operation_remaining(operation_deadline, "refreshing SIFS peer targets")?;
            // This API returns success, not a pending-operation handle. W and
            // canonical metadata publication must complete before that return;
            // only N-W replication/publication follow-up is maintenance.
            let mut options = sifs_write_options(&mut service, &path, &self.replica_candidates)?;
            options.foreground_replica_repair = foreground_replica_repair;
            let create_missing_parents = parent_policy == SifsWriteParentPolicy::MaterializeMissing;
            if foreground_replica_repair && create_missing_parents {
                if let Some(parent) = parent_sifs_path(&path) {
                    service.posix_mkdir_all(&parent).map_err(|error| {
                        format!("cannot create SIFS directory {parent}: {error}")
                    })?;
                }
                service
                    .posix_write_file(&path, bytes, options)
                    .map(|_| ())
                    .map_err(|error| format!("cannot write SIFS file {path}: {error}"))
            } else if create_missing_parents {
                if let Some(parent) = parent_sifs_path(&path) {
                    ensure_sifs_parent_directory_for_write(&mut service, &parent)?;
                }
                match service.posix_write_file(&path, bytes, options.clone()) {
                    Ok(_) => Ok(()),
                    Err(error) if sifs_write_error_needs_parent_create(&error) => {
                        if let Some(parent) = parent_sifs_path(&path) {
                            service.posix_mkdir_all(&parent).map_err(|error| {
                                format!("cannot create SIFS directory {parent}: {error}")
                            })?;
                        }
                        service
                            .posix_write_file(&path, bytes, options)
                            .map(|_| ())
                            .map_err(|error| format!("cannot write SIFS file {path}: {error}"))
                    }
                    Err(error) => Err(format!("cannot write SIFS file {path}: {error}")),
                }
            } else {
                service
                    .posix_write_file(&path, bytes, options)
                    .map(|_| ())
                    .map_err(|error| format!("cannot write SIFS file {path}: {error}"))
            }
        })();
        if let Some(previous_deadline) = previous_deadline {
            service.set_transport_operation_deadline(previous_deadline);
        }
        result?;
        drop(service);
        if publish_metadata {
            self.publish_metadata_after_mutation_with_deadline(operation_deadline)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn write_files_with_known_parents_deferred_publish_until(
        &self,
        files: &[(String, Vec<u8>)],
        deadline: Instant,
    ) -> Result<(), String> {
        self.write_files_with_known_parents_deferred_publish_mode_until(files, false, deadline)
    }

    #[cfg(test)]
    pub(crate) fn write_files_with_known_parents_deferred_publish_mode_until(
        &self,
        files: &[(String, Vec<u8>)],
        overwrite_existing: bool,
        deadline: Instant,
    ) -> Result<(), String> {
        self.write_files_with_known_parents_deferred_publish_with_deadline(
            files,
            overwrite_existing,
            Some(deadline),
        )
    }

    #[cfg(test)]
    fn write_files_with_known_parents_deferred_publish_with_deadline(
        &self,
        files: &[(String, Vec<u8>)],
        overwrite_existing: bool,
        operation_deadline: Option<Instant>,
    ) -> Result<(), String> {
        let normalized = files
            .iter()
            .map(|(path, bytes)| normalize_sifs_path(path).map(|path| (path, bytes.as_slice())))
            .collect::<Result<Vec<_>, _>>()?;
        sifs_operation_remaining(operation_deadline, "SIFS bulk write")?;
        let mut service = self.lock_service_for_mutation(operation_deadline)?;
        let previous_deadline = operation_deadline
            .map(|deadline| service.set_transport_operation_deadline(Some(deadline)));
        let result = (|| {
            self.refresh_service_peer_targets_with_deadline(&mut service, operation_deadline);
            sifs_operation_remaining(operation_deadline, "refreshing SIFS peer targets")?;
            let files = normalized
                .iter()
                .map(|(path, bytes)| (path.as_str(), *bytes));
            if overwrite_existing {
                service.posix_write_files_local_eventual_with_known_parents(files)
            } else {
                service.posix_create_files_local_eventual_with_known_parents(files)
            }
            .map(|_| ())
            .map_err(|error| format!("cannot write SIFS bulk batch: {error}"))
        })();
        if let Some(previous_deadline) = previous_deadline {
            service.set_transport_operation_deadline(previous_deadline);
        }
        result
    }

    pub(crate) fn write_file_with_known_parent_deferred_publish_until(
        &self,
        path: &str,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), String> {
        self.write_file_with_known_parent_deferred_publish_with_deadline(
            path,
            bytes,
            Some(deadline),
        )
    }

    pub(crate) fn write_file_with_known_parent_no_publish_until(
        &self,
        path: &str,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        let operation_deadline = Some(deadline);
        sifs_operation_remaining(operation_deadline, "SIFS known-parent write")?;
        let mut service = self.lock_service_for_mutation(operation_deadline)?;
        let previous_deadline = service.set_transport_operation_deadline(Some(deadline));
        let result = (|| {
            self.refresh_service_peer_targets_with_deadline(&mut service, operation_deadline);
            sifs_operation_remaining(operation_deadline, "refreshing SIFS peer targets")?;
            let options = sifs_write_options(&mut service, &path, &self.replica_candidates)?;
            service
                .posix_write_file_with_known_parent(&path, bytes, options)
                .map(|_| ())
                .map_err(|error| format!("cannot write SIFS file {path}: {error}"))
        })();
        service.set_transport_operation_deadline(previous_deadline);
        result
    }

    fn write_file_with_known_parent_deferred_publish_with_deadline(
        &self,
        path: &str,
        bytes: &[u8],
        operation_deadline: Option<Instant>,
    ) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        sifs_operation_remaining(operation_deadline, "SIFS deferred known-parent write")?;
        let mut service = self.lock_service_for_mutation(operation_deadline)?;
        let previous_deadline = operation_deadline
            .map(|deadline| service.set_transport_operation_deadline(Some(deadline)));
        let result = (|| {
            self.refresh_service_peer_targets_with_deadline(&mut service, operation_deadline);
            sifs_operation_remaining(operation_deadline, "refreshing SIFS peer targets")?;
            let options =
                sifs_deferred_publish_write_options(&mut service, &path, &self.replica_candidates)?;
            service
                .posix_write_file_with_known_parent_deferred_local_replay(&path, bytes, options)
                .map(|_| ())
                .map_err(|error| format!("cannot write SIFS file {path}: {error}"))
        })();
        if let Some(previous_deadline) = previous_deadline {
            service.set_transport_operation_deadline(previous_deadline);
        }
        result
    }

    pub(crate) fn operator_status(
        &self,
    ) -> Result<Option<sinomo_runtime::dfs::DfsOperatorStatus>, String> {
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        if !cluster_paths.state.exists() {
            return Ok(None);
        }
        sifs_operator_status_from_current_owner(&self.data_dir, &cluster_paths).map(Some)
    }

    pub(crate) fn local_pins_for_path(
        &self,
        file_system_id: &sinomo_runtime::dfs::DfsFileSystemId,
        path: &str,
    ) -> Result<Vec<sinomo_runtime::dfs::DfsPinRecord>, String> {
        let normalized_path = normalize_sifs_path(path)?;
        sinomo_runtime::dfs::list_local_dfs_pins(
            default_dfs_pin_root(&self.data_dir),
            Some(file_system_id),
        )
        .map(|pins| {
            pins.into_iter()
                .filter(|pin| {
                    normalize_sifs_path(&pin.path).is_ok_and(|path| path == normalized_path)
                })
                .collect()
        })
        .map_err(|error| format!("cannot read SIFS content pins: {error}"))
    }

    pub(crate) fn metadata_shard_for_path(
        &self,
        path: &str,
    ) -> Result<Option<DfsMetadataShardConfig>, String> {
        let path = normalize_sifs_path(path)?;
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        if !cluster_paths.state.exists() {
            return Ok(None);
        }
        let mut kv = SifsControlPlaneKvClient::new(&self.data_dir, &cluster_paths);
        kv.refresh_latest()
            .map_err(|error| format!("cannot refresh SIFS control plane: {error}"))?;
        let store = DfsControlPlaneStore::new(&mut kv);
        store
            .select_metadata_shard_for_path_strict_default_sifs_split(&sifs_file_system_id(), &path)
            .map_err(|error| format!("cannot read SIFS metadata shard for {path}: {error}"))
    }

    pub(crate) fn transfer_metadata_primary_to_local(
        &self,
        path: &str,
        expected_epoch: Option<u64>,
    ) -> Result<SifsMetadataPrimaryTransferReport, String> {
        let path = normalize_sifs_path(path)?;
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        if !cluster_paths.state.exists() {
            return Err("SIFS metadata primary transfer requires a cluster".to_string());
        }
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .map_err(|error| format!("cannot read local cluster state: {error}"))?;
        let local_node_id = state.local_node_id;
        let mut kv = SifsControlPlaneKvClient::new(&self.data_dir, &cluster_paths);
        kv.refresh_latest()
            .map_err(|error| format!("cannot refresh SIFS control plane: {error}"))?;
        let mut store = DfsControlPlaneStore::new(&mut kv);
        let previous = store
            .select_metadata_shard_for_path_strict_default_sifs_split(&sifs_file_system_id(), &path)
            .map_err(|error| format!("cannot read SIFS metadata shard for {path}: {error}"))?
            .ok_or_else(|| format!("no SIFS metadata shard controls {path}"))?;
        if let Some(expected_epoch) = expected_epoch
            && previous.epoch != expected_epoch
        {
            return Err(format!(
                "SIFS metadata shard {} epoch is {}, expected {}",
                previous.shard_id, previous.epoch, expected_epoch
            ));
        }
        if previous.primary_node_id == local_node_id {
            return Ok(SifsMetadataPrimaryTransferReport {
                file_system_id: previous.file_system_id.to_string(),
                shard_id: previous.shard_id.clone(),
                previous_primary_node_id: previous.primary_node_id.to_string(),
                new_primary_node_id: previous.primary_node_id.to_string(),
                previous_epoch: previous.epoch,
                new_epoch: previous.epoch,
                changed: false,
                shard: previous,
                local_node_id: local_node_id.to_string(),
            });
        }
        if !previous
            .replica_node_ids
            .iter()
            .any(|node_id| node_id == &local_node_id)
        {
            return Err(format!(
                "local node {} is not a metadata replica for SIFS shard {}",
                local_node_id, previous.shard_id
            ));
        }
        let expected_epoch = previous.epoch;
        let updated = store
            .transfer_metadata_shard_primary(
                &previous.file_system_id,
                &previous.shard_id,
                expected_epoch,
                local_node_id.clone(),
            )
            .map_err(|error| {
                format!(
                    "cannot transfer SIFS metadata shard {} primary: {error}",
                    previous.shard_id
                )
            })?
            .ok_or_else(|| {
                format!(
                    "SIFS metadata shard {} changed while transferring primary; refresh placement and retry",
                    previous.shard_id
                )
            })?;
        if let Ok(mut service) = self.lock_service() {
            service.invalidate_sifs_metadata_shard_cache();
        }
        Ok(SifsMetadataPrimaryTransferReport {
            file_system_id: previous.file_system_id.to_string(),
            shard_id: previous.shard_id,
            previous_primary_node_id: previous.primary_node_id.to_string(),
            new_primary_node_id: updated.primary_node_id.to_string(),
            previous_epoch: expected_epoch,
            new_epoch: updated.epoch,
            changed: true,
            shard: updated,
            local_node_id: local_node_id.to_string(),
        })
    }

    pub(crate) fn create_dir_all(&self, path: &str) -> Result<(), String> {
        if let Some(client) = self.resident_client(None, true)? {
            return client.create_dir_all(&normalize_sifs_path(path)?);
        }
        let path = normalize_sifs_path(path)?;
        let mut service = self.lock_service_for_mutation(None)?;
        self.refresh_service_peer_targets(&mut service);
        service
            .posix_mkdir_all(&path)
            .map_err(|error| format!("cannot create SIFS directory {path}: {error}"))?;
        drop(service);
        self.publish_metadata_after_mutation()?;
        Ok(())
    }

    /// Provision a private POSIX directory through the authoritative DFS
    /// service rather than through a FUSE mount whose parent may not be
    /// writable by the local kernel identity. Existing directories are only
    /// accepted when their ownership and mode already match; roaming devices
    /// must never silently steal one another's session home.
    #[cfg(any(unix, test))]
    pub(crate) fn ensure_posix_directory_with_attrs(
        &self,
        path: &str,
        uid: u32,
        gid: u32,
        mode: u32,
    ) -> Result<DfsStat, String> {
        let path = normalize_sifs_path(path)?;
        let mut service = self.lock_service_for_mutation(None)?;
        self.refresh_service_peer_targets(&mut service);
        let stat = service
            .posix_ensure_directory_beneath_no_links_with_attrs(
                &path, DfsPosixCreateAttrs::new(mode, uid, gid),
            )
            .map_err(|error| format!("cannot provision SIFS directory {path}: {error}"))?;
        drop(service);
        self.publish_metadata_after_mutation()?;
        Ok(stat)
    }

    pub(crate) fn create_dir_all_deferred_local_replay_until(
        &self,
        path: &str,
        deadline: Instant,
    ) -> Result<(), String> {
        self.create_dir_all_deferred_local_replay_with_deadline(path, Some(deadline))
    }

    fn create_dir_all_deferred_local_replay_with_deadline(
        &self,
        path: &str,
        operation_deadline: Option<Instant>,
    ) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        let mut service = self.lock_service_for_mutation(operation_deadline)?;
        self.refresh_service_peer_targets(&mut service);
        let previous_deadline = operation_deadline
            .map(|deadline| service.set_transport_operation_deadline(Some(deadline)));
        let result = service
            .posix_mkdir_all_without_local_replay(&path)
            .map_err(|error| format!("cannot create SIFS directory {path}: {error}"));
        if let Some(previous_deadline) = previous_deadline {
            service.set_transport_operation_deadline(previous_deadline);
        }
        result
    }

    pub(crate) fn pin_content(&self, path: &str) -> Result<String, String> {
        self.pin_path_mode(path, DfsPinMode::Content, "content")
    }

    pub(crate) fn pin_metadata(&self, path: &str) -> Result<String, String> {
        self.pin_path_mode(path, DfsPinMode::Metadata, "metadata")
    }

    fn pin_path_mode(&self, path: &str, mode: DfsPinMode, label: &str) -> Result<String, String> {
        let stat = self.dfs_stat(path)?;
        let node_id = self.node_label();
        let node = NodeId::new(&node_id).map_err(|error| {
            format!("cannot pin SIFS {label} on invalid local node id {node_id}: {error}")
        })?;
        sinomo_runtime::dfs::add_local_dfs_pin(
            default_dfs_pin_root(&self.data_dir),
            DfsPinAddRequest {
                file_system_id: stat.file_system_id,
                path: stat.path,
                object_id: Some(stat.object_id),
                pinned_by_node_id: node,
                mode,
                created_at: time::OffsetDateTime::now_utc(),
            },
        )
        .map_err(|error| format!("cannot pin SIFS {label} {path}: {error}"))?;
        Ok(node_id)
    }

    pub(crate) fn unpin_content(&self, path: &str) -> Result<bool, String> {
        self.unpin_path_mode(path, DfsPinMode::Content, "content")
    }

    pub(crate) fn unpin_metadata(&self, path: &str) -> Result<bool, String> {
        self.unpin_path_mode(path, DfsPinMode::Metadata, "metadata")
    }

    fn unpin_path_mode(&self, path: &str, mode: DfsPinMode, label: &str) -> Result<bool, String> {
        let stat = self.dfs_stat(path)?;
        let node_id = self.node_label();
        let node = NodeId::new(&node_id).map_err(|error| {
            format!("cannot unpin SIFS {label} on invalid local node id {node_id}: {error}")
        })?;
        sinomo_runtime::dfs::remove_local_dfs_pin(
            default_dfs_pin_root(&self.data_dir),
            &stat.file_system_id,
            &stat.path,
            Some(&node),
            Some(&mode),
        )
        .map_err(|error| format!("cannot unpin SIFS {label} {path}: {error}"))
    }
}

impl SifsParallelReadPool {
    pub(crate) fn worker_count(&self) -> usize {
        self.workers.len()
    }

    pub(crate) fn read_files(&self, paths: &[String]) -> Vec<Result<Vec<u8>, String>> {
        if paths.is_empty() {
            return Vec::new();
        }
        if self.workers.is_empty() {
            return paths
                .iter()
                .map(|path| Err(format!("cannot read SIFS file {path}: no read workers")))
                .collect();
        }
        if paths.len() == 1 {
            return self.workers[0].read_files(paths);
        }
        let results = Arc::new(Mutex::new(
            (0..paths.len()).map(|_| None).collect::<Vec<_>>(),
        ));
        let worker_count = self.workers.len();
        std::thread::scope(|scope| {
            for (worker_index, worker) in self.workers.iter().enumerate() {
                let results = Arc::clone(&results);
                scope.spawn(move || {
                    let indexes = (worker_index..paths.len())
                        .step_by(worker_count)
                        .collect::<Vec<_>>();
                    if indexes.is_empty() {
                        return;
                    }
                    let worker_paths = indexes
                        .iter()
                        .map(|index| paths[*index].clone())
                        .collect::<Vec<_>>();
                    for (index, result) in indexes.into_iter().zip(worker.read_files(&worker_paths))
                    {
                        if let Ok(mut results) = results.lock() {
                            results[index] = Some(result);
                        }
                    }
                });
            }
        });
        let mut results = results
            .lock()
            .map(|mut results| std::mem::take(&mut *results))
            .unwrap_or_default();
        results
            .drain(..)
            .enumerate()
            .map(|(index, result)| {
                result.unwrap_or_else(|| {
                    Err(format!(
                        "cannot read SIFS file {}: read worker did not report a result",
                        paths[index]
                    ))
                })
            })
            .collect()
    }
}

impl FileManagerBackend for SifsFileManagerBackend {
    fn source_label(&self) -> &str {
        "SIFS"
    }

    fn normalize_path(&self, path: &str) -> Result<String, String> {
        normalize_sifs_path(path)
    }

    fn parent_path(&self, path: &str) -> Option<String> {
        let path = normalize_sifs_path(path).ok()?;
        if path == "/" {
            return None;
        }
        let (parent, _) = path.rsplit_once('/')?;
        Some(if parent.is_empty() {
            "/".to_string()
        } else {
            parent.to_string()
        })
    }

    fn child_path(&self, current_dir: &str, name: &str) -> Result<String, String> {
        let child = validated_relative_child_path(name)?;
        let mut current = normalize_sifs_path(current_dir)?;
        for component in child.components() {
            let std::path::Component::Normal(name) = component else {
                continue;
            };
            let name = name.to_string_lossy();
            if current == "/" {
                current.push_str(&name);
            } else {
                current.push('/');
                current.push_str(&name);
            }
        }
        normalize_sifs_path(&current)
    }

    fn display_name(&self, path: &str) -> String {
        let path = normalize_sifs_path(path).unwrap_or_else(|_| path.to_string());
        if path == "/" {
            return "/".to_string();
        }
        path.rsplit('/')
            .next()
            .filter(|name| !name.is_empty())
            .unwrap_or(path.as_str())
            .to_string()
    }

    fn stat(&self, path: &str) -> Result<FileManagerMetadata, String> {
        if self.resident.is_some() || self.deferred_main_identity.is_some() {
            let stat = self.dfs_stat(path)?;
            return Ok(FileManagerMetadata {
                kind: sifs_entry_kind(&stat.kind),
                size: stat.size_bytes,
            });
        }
        let path = normalize_sifs_path(path)?;
        let mut service = self.lock_service()?;
        self.refresh_service_peer_targets(&mut service);
        let stat = service
            .posix_stat_distributed(&path)
            .map_err(|error| format!("cannot inspect {path}: {error}"))?;
        Ok(FileManagerMetadata {
            kind: sifs_entry_kind(&stat.kind),
            size: stat.size_bytes,
        })
    }

    fn list_dir(&self, path: &str) -> Result<Vec<FileManagerEntry>, String> {
        let path = normalize_sifs_path(path)?;
        if let Some(client) = self.resident_client(None, false)? {
            return resident_sifs_list(&client, &path, ResidentList::Required);
        }
        let mut service = self.lock_service()?;
        self.refresh_service_peer_targets(&mut service);
        let entries = match service.posix_list_dir_distributed(&path) {
            Ok(entries) => entries,
            Err(DfsPosixError::NotFound { .. }) => {
                // Directory listing may follow a final link. Confirm that the
                // namespace dentry itself is absent before producing the one
                // optional-read error category; a present link whose target
                // metadata is unavailable must fail closed.
                match service.posix_namespace_lstat_distributed(&path) {
                    Err(DfsPosixError::NotFound { .. }) => {
                        return Err(
                            sinomo_runtime::api::DaemonDfsBrowserReadFileFailure::NotFound { path }
                                .to_string(),
                        );
                    }
                    Ok(_) => {
                        return Err(format!(
                            "SIFS directory target is unavailable at {path}: the namespace entry still exists"
                        ));
                    }
                    Err(error) => return Err(format!("cannot inspect {path}: {error}")),
                }
            }
            Err(error) => return Err(format!("cannot list {path}: {error}")),
        };
        let mut results = Vec::new();
        for entry in entries {
            results.push(FileManagerEntry {
                name: entry.name,
                path: entry.path,
                kind: sifs_entry_kind(&entry.kind),
                size: None,
            });
        }
        Ok(results)
    }

    fn read_file_prefix(&self, path: &str, max_bytes: u64) -> Result<FileManagerRead, String> {
        let path = normalize_sifs_path(path)?;
        if let Some(client) = self.resident_client(None, false)? {
            let read = client.read_file_prefix(&path, max_bytes)?;
            return Ok(FileManagerRead {
                bytes: read.bytes,
                truncated: read.truncated,
            });
        }
        let max_bytes = usize::try_from(max_bytes)
            .map_err(|_| format!("cannot read {path}: prefix length does not fit this platform"))?;
        let mut service = self.lock_service()?;
        self.refresh_service_peer_targets(&mut service);
        let outcome = service
            .posix_read_file_prefix_distributed_outcome(&path, max_bytes)
            .map_err(|error| format!("cannot read {path}: {error}"))?;
        sifs_distributed_prefix_read_outcome(outcome)
    }

    fn directory_entry_count(&self, path: &str) -> Result<usize, String> {
        let path = normalize_sifs_path(path)?;
        if let Some(client) = self.resident_client(None, false)? {
            // The daemon reports the unpaged total even for a zero-row page.
            return resident_sifs_list_response(&client, &path, ResidentList::Count)
                .map(|response| response.total_count);
        }
        let mut service = self.lock_service()?;
        self.refresh_service_peer_targets(&mut service);
        service
            .posix_list_dir_distributed(&path)
            .map(|entries| entries.len())
            .map_err(|error| error.to_string())
    }

    fn eager_preview_enabled(&self) -> bool {
        false
    }

    fn create_file(&self, path: &str) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        let mut service = self.lock_service_for_mutation(None)?;
        self.refresh_service_peer_targets(&mut service);
        let options =
            sifs_deferred_publish_write_options(&mut service, &path, &self.replica_candidates)?;
        service
            .posix_write_file(&path, &[], options)
            .map(|_| ())
            .map_err(|error| format!("cannot create SIFS file {path}: {error}"))?;
        drop(service);
        self.publish_metadata_after_mutation()?;
        Ok(())
    }

    fn create_dir(&self, path: &str) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        let mut service = self.lock_service_for_mutation(None)?;
        self.refresh_service_peer_targets(&mut service);
        service
            .posix_mkdir(&path)
            .map(|_| ())
            .map_err(|error| format!("cannot create SIFS directory {path}: {error}"))?;
        drop(service);
        self.publish_metadata_after_mutation()?;
        Ok(())
    }

    fn rename(&self, from: &str, to: &str) -> Result<(), String> {
        self.rename_with_operation_deadline(from, to, None)
    }

    fn delete_file(&self, path: &str) -> Result<(), String> {
        self.delete_file_with_operation_deadline(path, None)
    }

    fn delete_dir(&self, path: &str) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        if let Some(client) = self.resident_client(None, true)? {
            return client.delete(&path, true);
        }
        let mut service = self.lock_service_for_mutation(None)?;
        self.refresh_service_peer_targets(&mut service);
        service
            .posix_rmdir(&path)
            .map(|_| ())
            .map_err(|error| {
                format!(
                    "cannot delete SIFS directory {path}: {error}; only empty directories can be deleted"
                )
            })?;
        drop(service);
        self.publish_metadata_after_mutation()?;
        Ok(())
    }
}

impl SifsOneShotBulkWriteRequester {
    pub(crate) fn open(
        data_dir: &SinomoDataDir,
        authoritative_snapshot: Option<SinomoTestAuthoritativeClusterSnapshot>,
    ) -> Result<Self, String> {
        data_dir
            .ensure_root_layout()
            .map_err(|error| format!("cannot prepare Sinomo data directory: {error}"))?;
        let cluster_paths = ClusterPaths::new(data_dir);
        if !cluster_paths.state.exists() {
            return Err(
                "one-shot SIFS bulk write requires local cluster state and a resident daemon"
                    .to_string(),
            );
        }

        if let Some(snapshot) = authoritative_snapshot.as_ref() {
            let expected_source = cluster_paths.kv_paths().snapshot;
            if snapshot.source() != expected_source {
                return Err(format!(
                    "one-shot SIFS bulk write authority source {} does not match local cluster snapshot {}",
                    snapshot.source().display(),
                    expected_source.display()
                ));
            }
        }
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .map_err(|error| format!("cannot read local cluster state: {error}"))?;
        let local_node_id = state.local_node_id.clone();

        let control_plane = SifsOneShotBulkWriteControlPlaneKvClient::new(
            data_dir,
            &cluster_paths,
            local_node_id.clone(),
        );
        if let Some(authoritative_snapshot) = authoritative_snapshot {
            // The exact single-case test context fetched and canonically
            // validated this generation under a current-term quorum barrier.
            // Install its Arc directly instead of serializing a duplicate Raft
            // barrier and rereading the materialized snapshot from disk.
            let configuration = sifs_configuration_from_authoritative_snapshot(
                &authoritative_snapshot.snapshot(),
                authoritative_snapshot.authority(),
            )
            .map_err(|error| format!("cannot install one-shot DFS shard catalog: {error}"))?;
            control_plane.inner.install_configuration(configuration);
        }
        // Without an installed proof the catalog and peers come from the
        // daemon's published configuration, fetched once for this requester.
        control_plane
            .validate_cached_catalog()
            .map_err(|error| format!("cannot validate one-shot DFS shard catalog: {error}"))?;
        let peer_node_ids = sifs_operation_peer_node_ids(&control_plane.inner, &state)?;

        let transport = sifs_main_caller_transport(data_dir, local_node_id.clone(), peer_node_ids)?;
        let content = LocalContentStore::new(data_dir.dfs_dir().join("content"))
            .map_err(|error| format!("cannot open DFS content store: {error}"))?;

        let mut service =
            NetworkedDfsService::new(transport, content).with_control_plane(control_plane.clone());
        service
            .bootstrap_distributed_sifs()
            .map_err(|error| format!("cannot bootstrap one-shot SIFS bulk write: {error}"))?;

        Ok(Self {
            data_dir: data_dir.clone(),
            local_node_id,
            service: Mutex::new(service),
            control_plane,
        })
    }

    pub(crate) fn node_label(&self) -> String {
        self.local_node_id.to_string()
    }

    fn validate_cached_authority(
        &self,
    ) -> Result<(Vec<NodeId>, Vec<DfsMetadataShardConfig>), String> {
        // `open` acquired a fresh authoritative snapshot for this one-shot
        // request. Reuse that installed generation across mkdir, create, and
        // publication instead of paying three additional daemon/KV barriers.
        //
        // This does not weaken the authority fence: every actual
        // control-plane refresh performed by the DFS service goes through the
        // validating wrapper below, and stale routed epochs are rejected by
        // the authoritative daemon. A stopped daemon also remains fatal
        // because this requester has no direct peer-transport fallback.
        let shards = self
            .control_plane
            .validated_cached_catalog()
            .map_err(|error| format!("cannot validate one-shot DFS shard catalog: {error}"))?;
        let cluster_paths = ClusterPaths::new(&self.data_dir);
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .map_err(|error| format!("cannot read local cluster state: {error}"))?;
        if state.local_node_id != self.local_node_id {
            return Err(format!(
                "one-shot SIFS bulk write is fenced because the local node identity changed from {} to {}",
                self.local_node_id, state.local_node_id
            ));
        }
        let peer_node_ids = sifs_operation_peer_node_ids(&self.control_plane.inner, &state)?;
        Ok((peer_node_ids, shards))
    }

    fn lock_service_with_deadline(
        &self,
        deadline: Instant,
    ) -> Result<std::sync::MutexGuard<'_, NetworkedDfsService<DfsNodeTransport>>, String> {
        loop {
            match self.service.try_lock() {
                Ok(service) => return Ok(service),
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    return Err("one-shot SIFS bulk write service lock is poisoned".to_string());
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    let remaining = sifs_operation_remaining(
                        Some(deadline),
                        "waiting for the one-shot SIFS bulk write service lock",
                    )?
                    .expect("deadline is present");
                    std::thread::sleep(Duration::from_millis(1).min(remaining));
                }
            }
        }
    }

    pub(crate) fn create_dir_all_deferred_local_replay_until(
        &self,
        path: &str,
        deadline: Instant,
    ) -> Result<(), String> {
        let path = normalize_sifs_path(path)?;
        let parent = sifs_parent_path(&path);
        let (peer_node_ids, shards) = self.validate_cached_authority()?;
        validate_one_shot_bulk_write_paths(
            &shards,
            std::iter::once(path.as_str()).chain(parent.iter().map(String::as_str)),
        )?;
        let mut service = self.lock_service_with_deadline(deadline)?;
        service.refresh_peer_targets(peer_node_ids);
        let previous_deadline = service.set_transport_operation_deadline(Some(deadline));
        let result = service
            .posix_mkdir_all_without_local_replay(&path)
            .map_err(|error| format!("cannot create SIFS directory {path}: {error}"));
        service.set_transport_operation_deadline(previous_deadline);
        result
    }

    pub(crate) fn write_files_with_known_parents_deferred_publish_mode_until(
        &self,
        files: &[(String, Vec<u8>)],
        overwrite_existing: bool,
        deadline: Instant,
    ) -> Result<(), String> {
        let normalized = files
            .iter()
            .map(|(path, bytes)| normalize_sifs_path(path).map(|path| (path, bytes.as_slice())))
            .collect::<Result<Vec<_>, _>>()?;
        sifs_operation_remaining(Some(deadline), "one-shot SIFS bulk write")?;
        let (peer_node_ids, shards) = self.validate_cached_authority()?;
        validate_one_shot_bulk_write_paths(
            &shards,
            normalized.iter().map(|(path, _)| path.as_str()),
        )?;
        let mut service = self.lock_service_with_deadline(deadline)?;
        service.refresh_peer_targets(peer_node_ids);
        let previous_deadline = service.set_transport_operation_deadline(Some(deadline));
        let files = normalized
            .iter()
            .map(|(path, bytes)| (path.as_str(), *bytes));
        let result = if overwrite_existing {
            service.posix_write_files_local_eventual_with_known_parents(files)
        } else {
            service.posix_create_files_local_eventual_with_known_parents(files)
        }
        .map(|_| ())
        .map_err(|error| format!("cannot write SIFS bulk batch: {error}"));
        service.set_transport_operation_deadline(previous_deadline);
        result
    }

    pub(crate) fn publish_metadata_after_mutation(&self) -> Result<(), String> {
        let (peer_node_ids, _) = self.validate_cached_authority()?;
        {
            let mut service = self
                .service
                .lock()
                .map_err(|_| "one-shot SIFS bulk write service lock is poisoned".to_string())?;
            service.refresh_peer_targets(peer_node_ids);
            service
                .flush_detached_transport_sends()
                .map_err(|error| error.to_string())?;
            service
                .process_incoming_until_pending_routed_writes_ready(
                    network::DEFAULT_NETWORK_TIMEOUT,
                )
                .map_err(|error| error.to_string())?;
        }
        if !request_sifs_daemon_maintenance_refresh(
            &self.data_dir,
            SIFS_MAINTENANCE_REFRESH_TIMEOUT,
        ) {
            return Err(
                "resident daemon became unavailable during one-shot SIFS bulk write maintenance handoff"
                    .to_string(),
            );
        }
        Ok(())
    }
}

#[derive(Clone)]
struct SifsRpcRuntime {
    runtime: Arc<tokio::runtime::Runtime>,
}

impl std::fmt::Debug for SifsRpcRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SifsRpcRuntime")
    }
}

impl SifsRpcRuntime {
    /// The process-wide SIFS RPC runtime.
    ///
    /// A single shared runtime — never dropped — instead of one per backend.
    /// Dropping a tokio runtime blocks until every started `spawn_blocking`
    /// task finishes, and this runtime's blocking tasks probe the daemon and
    /// forward object RPCs to cluster peers, which can stall for the full
    /// network timeout. Per-open runtimes therefore wedged whichever thread
    /// dropped the last handle (the app on chat persist/list churn, the test
    /// harness at teardown) and stranded 16 `sinomo-sifs-rpc` workers each
    /// time. Sharing also caps thread churn: chat session-list refreshes and
    /// persists open SIFS stores constantly and were paying a 16-thread
    /// runtime build/teardown per call.
    fn new() -> Result<Self, String> {
        static SHARED: std::sync::OnceLock<Result<Arc<tokio::runtime::Runtime>, String>> =
            std::sync::OnceLock::new();
        SHARED
            .get_or_init(|| {
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(sifs_rpc_runtime_worker_threads())
                    .thread_name("sinomo-sifs-rpc")
                    .enable_all()
                    .build()
                    .map(Arc::new)
                    .map_err(|error| format!("cannot create SIFS RPC runtime: {error}"))
            })
            .clone()
            .map(|runtime| Self { runtime })
    }
}

fn sifs_rpc_runtime_worker_threads() -> usize {
    const DEFAULT_WORKERS: usize = 16;
    const MAX_WORKERS: usize = 64;
    std::env::var("SINOMO_SIFS_RPC_WORKER_THREADS")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_WORKERS)
        .clamp(1, MAX_WORKERS)
}

fn sifs_parallel_read_worker_count(requested_workers: usize) -> usize {
    const DEFAULT_WORKERS: usize = 32;
    const MAX_WORKERS: usize = 64;
    if requested_workers == 0 {
        return 1;
    }
    let configured = std::env::var("SINOMO_SIFS_PARALLEL_READ_WORKERS")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_WORKERS);
    sifs_parallel_read_worker_count_for(requested_workers, configured.min(MAX_WORKERS))
}

fn sifs_parallel_read_worker_count_for(
    requested_workers: usize,
    configured_workers: usize,
) -> usize {
    const TARGET_PATHS_PER_WORKER: usize = 16;
    if requested_workers == 0 {
        return 1;
    }
    let batch_limited_workers = requested_workers.div_ceil(TARGET_PATHS_PER_WORKER).max(1);
    configured_workers
        .max(1)
        .min(requested_workers)
        .min(batch_limited_workers)
}

fn open_sifs_service_read_only(
    data_dir: &SinomoDataDir,
    rpc_runtime: &SifsRpcRuntime,
) -> Result<NetworkedDfsService<DfsNodeTransport>, String> {
    open_sifs_service_read_only_until(data_dir, rpc_runtime, None)
}

fn finish_sifs_batch_read_results(
    paths: &[String],
    results: Vec<Option<Result<Vec<u8>, String>>>,
) -> Vec<Result<Vec<u8>, String>> {
    results
        .into_iter()
        .enumerate()
        .map(|(index, result)| {
            result.unwrap_or_else(|| {
                Err(format!(
                    "cannot read SIFS file {}: batch read did not report a result",
                    paths[index]
                ))
            })
        })
        .collect()
}

fn resident_sifs_stat(
    client: &crate::app_api::RemoteSifsBrowser,
    path: &str,
) -> Result<sinomo_runtime::api::DaemonDfsBrowserStatResponse, String> {
    let response: sinomo_runtime::api::DaemonDfsBrowserStatOutcomeResponse = client.read_rpc(
        sinomo_runtime::api::DAEMON_DFS_BROWSER_STAT_ROUTE,
        &sinomo_runtime::api::DaemonDfsBrowserStatRequest {
            path: path.to_string(),
            max_staleness_millis: 0,
        },
    )?;
    response
        .into_result()
        .map_err(|failure| failure.to_string())
}

fn sifs_stat_from_daemon(
    stat: sinomo_runtime::api::DaemonDfsBrowserStatResponse,
) -> Result<DfsStat, String> {
    Ok(DfsStat {
        file_system_id: sinomo_runtime::dfs::DfsFileSystemId::new(stat.file_system_id)
            .map_err(|error| error.to_string())?,
        object_id: sinomo_runtime::dfs::DfsObjectId::new(stat.object_id)
            .map_err(|error| error.to_string())?,
        path: stat.path,
        kind: stat.kind,
        version: sinomo_runtime::dfs::DfsVersion::new(stat.version)
            .map_err(|error| error.to_string())?,
        content_hash: stat.content_hash,
        size_bytes: stat.size_bytes,
        link_count: stat.link_count,
        mode: stat.mode,
        uid: stat.uid,
        gid: stat.gid,
        accessed_at_unix_nanos: stat.accessed_at_unix_nanos,
        modified_at_unix_nanos: stat.modified_at_unix_nanos,
        created_at_unix_nanos: stat.created_at_unix_nanos,
        changed_at_unix_nanos: stat.changed_at_unix_nanos,
        policy: stat.policy,
        current_locations: stat
            .current_locations
            .into_iter()
            .map(|node| NodeId::new(node).map_err(|error| error.to_string()))
            .collect::<Result<Vec<_>, _>>()?,
    })
}

enum ResidentList {
    Required,
    Shallow,
    Count,
    Optional,
}

fn resident_sifs_list(
    client: &crate::app_api::RemoteSifsBrowser,
    path: &str,
    mode: ResidentList,
) -> Result<Vec<FileManagerEntry>, String> {
    let response = resident_sifs_list_response(client, path, mode)?;
    Ok(response
        .entries
        .into_iter()
        .map(|entry| FileManagerEntry {
            name: entry.name,
            path: entry.path,
            kind: sifs_entry_kind(&entry.kind),
            size: entry.size,
        })
        .collect())
}

fn resident_sifs_list_response(
    client: &crate::app_api::RemoteSifsBrowser,
    path: &str,
    mode: ResidentList,
) -> Result<sinomo_runtime::api::DaemonDfsBrowserListResponse, String> {
    let check_namespace = || -> Result<(), String> {
        let namespace: sinomo_runtime::api::DaemonDfsBrowserStatOutcomeResponse = client.read_rpc(
            sinomo_runtime::api::DAEMON_DFS_BROWSER_NAMESPACE_LSTAT_ROUTE,
            &sinomo_runtime::api::DaemonDfsBrowserStatRequest {
                path: path.to_string(),
                max_staleness_millis: 0,
            },
        )?;
        namespace
            .into_result()
            .map_err(|failure| failure.to_string())?;
        Ok(())
    };
    // Only an optional read can turn a missing namespace entry into success.
    // Check it before following the final link so a failed list, including a
    // dangling target or a deletion racing the list, can never become empty.
    let optional = matches!(mode, ResidentList::Optional);
    if optional {
        check_namespace()?;
    }
    client
        .read_rpc(
            sinomo_runtime::api::DAEMON_DFS_BROWSER_LIST_ROUTE,
            &sinomo_runtime::api::DaemonDfsBrowserListRequest {
                path: path.to_string(),
                shallow: matches!(mode, ResidentList::Shallow),
                missing_is_empty: false,
                sort_key: sinomo_runtime::api::DaemonDfsBrowserSortKey::Name,
                sort_direction: sinomo_runtime::api::DaemonDfsBrowserSortDirection::Ascending,
                offset: 0,
                limit: matches!(mode, ResidentList::Count).then_some(0),
                include_metadata: false,
            },
        )
        .map_err(|detail| {
            // The list already resolved the path on success. Only a failure
            // needs a separate lookup to classify namespace absence.
            if !optional && let Err(error) = check_namespace() {
                return error;
            }
            sinomo_runtime::api::DaemonDfsBrowserReadFileFailure::ReadFailed {
                path: path.to_string(),
                detail,
            }
            .to_string()
        })
}

fn open_sifs_service_read_only_until(
    data_dir: &SinomoDataDir,
    _rpc_runtime: &SifsRpcRuntime,
    operation_deadline: Option<Instant>,
) -> Result<NetworkedDfsService<DfsNodeTransport>, String> {
    sifs_operation_remaining(operation_deadline, "reading local cluster state")?;
    let cluster_paths = ClusterPaths::new(data_dir);
    let cluster_state = cluster_paths
        .state
        .exists()
        .then(|| {
            cluster::read_cluster_state_without_kv(&cluster_paths)
                .map_err(|error| format!("cannot read local cluster state: {error}"))
        })
        .transpose()?;
    let Some(state) = cluster_state.as_ref() else {
        return Err("SIFS requires an initialized node".into());
    };
    let local_node_id = state.local_node_id.clone();
    // This operation's one configuration fetch also supplies its peers.
    let mut control_plane = Some(SifsControlPlaneKvClient::new(data_dir, &cluster_paths));
    let peer_node_ids = sifs_operation_peer_node_ids(
        control_plane.as_ref().expect("clustered read-only SIFS has a control-plane client"),
        state,
    )?;
    sifs_operation_remaining(operation_deadline, "opening the DFS content store")?;
    let content = LocalContentStore::new(data_dir.dfs_dir().join("content"))
        .map_err(|error| format!("cannot open DFS content store: {error}"))?;
    let transport = sifs_main_caller_transport(data_dir, local_node_id.clone(), peer_node_ids)?;
    let mut service = NetworkedDfsService::new(transport, content);
    sifs_operation_remaining(operation_deadline, "opening read-only DFS metadata")?;
    let metadata = if let Some(state) = cluster_state.as_ref()
        && sifs_clustered_daemon_client_until(data_dir, &cluster_paths, operation_deadline)?
            .is_some()
    {
        let kv = control_plane
            .as_mut()
            .expect("clustered read-only SIFS has a control-plane client");
        let prefix = format!("{}/", metadata_shards_prefix(&sifs_file_system_id()));
        let topology = kv
            .range_prefix_authoritative(&prefix)
            .map_err(|error| format!("cannot read authoritative SIFS shard topology: {error}"))?;
        open_cluster_aware_dfs_metadata_backend_for_inspection_with_topology(
            data_dir,
            &state.local_node_id,
            topology,
        )
        .map_err(|error| format!("cannot open daemon-certified SIFS metadata: {error}"))?
    } else {
        open_cluster_aware_dfs_metadata_backend_for_inspection(data_dir, &cluster_paths)
            .map_err(|error| format!("cannot open read-only SIFS metadata: {error}"))?
    };
    if let Some(control_plane) = control_plane {
        service = service.with_control_plane(control_plane);
    }
    let service = service
        .with_boxed_metadata_backend_lazy(metadata)
        .map_err(|error| format!("cannot open read-only SIFS metadata: {error}"))?;
    sifs_operation_remaining(operation_deadline, "opening read-only DFS metadata")?;
    Ok(service)
}

fn open_sifs_service_with_hydration(
    data_dir: &SinomoDataDir,
    rpc_runtime: &SifsRpcRuntime,
    hydrate_metadata: bool,
) -> Result<NetworkedDfsService<DfsNodeTransport>, String> {
    open_sifs_service_with_hydration_until(data_dir, rpc_runtime, hydrate_metadata, None)
}

fn open_sifs_service_with_hydration_until(
    data_dir: &SinomoDataDir,
    rpc_runtime: &SifsRpcRuntime,
    hydrate_metadata: bool,
    operation_deadline: Option<Instant>,
) -> Result<NetworkedDfsService<DfsNodeTransport>, String> {
    open_sifs_service_with_catalog_until(
        data_dir,
        rpc_runtime,
        hydrate_metadata,
        operation_deadline,
        None,
    )
}

fn open_sifs_service_with_authoritative_catalog_until(
    data_dir: &SinomoDataDir,
    rpc_runtime: &SifsRpcRuntime,
    mut client: SifsControlPlaneKvClient,
    operation_deadline: Option<Instant>,
) -> Result<NetworkedDfsService<DfsNodeTransport>, String> {
    client
        .refresh_latest()
        .map_err(|error| format!("cannot refresh SIFS mutation catalog: {error}"))?;
    let prefix = format!("{}/", metadata_shards_prefix(&sifs_file_system_id()));
    let shards = decode_sifs_metadata_shard_configs(
        client
            .range_prefix(&prefix)
            .map_err(|error| format!("cannot read SIFS mutation catalog: {error}"))?,
    )?;
    sifs_operation_remaining(operation_deadline, "reading SIFS mutation catalog")?;
    open_sifs_service_with_catalog_until(
        data_dir,
        rpc_runtime,
        false,
        operation_deadline,
        Some((client, shards)),
    )
}

fn open_sifs_service_with_catalog_until(
    data_dir: &SinomoDataDir,
    _rpc_runtime: &SifsRpcRuntime,
    hydrate_metadata: bool,
    operation_deadline: Option<Instant>,
    authoritative_catalog: Option<(SifsControlPlaneKvClient, Vec<DfsMetadataShardConfig>)>,
) -> Result<NetworkedDfsService<DfsNodeTransport>, String> {
    sifs_operation_remaining(operation_deadline, "preparing the Sinomo data directory")?;
    data_dir
        .ensure_root_layout()
        .map_err(|error| format!("cannot prepare Sinomo data directory: {error}"))?;
    sifs_operation_remaining(operation_deadline, "preparing the Sinomo data directory")?;
    let cluster_paths = ClusterPaths::new(data_dir);
    // Opening a SIFS client is an observational operation. The long-lived
    // daemon owns cluster-KV convergence and projects the latest observed
    // snapshot locally; initiating authoritative quorum reads here made every
    // cold open pay multiple network round trips for the same full snapshot.
    // Explicit control-plane refreshes and mutations still use the daemon
    // through `SifsControlPlaneKvClient::refresh_latest` and `txn`.
    if !cluster_paths.state.exists() {
        return Err("SIFS requires an initialized node".into());
    }
    let state = cluster::read_cluster_state_without_kv(&cluster_paths)
        .map_err(|error| format!("cannot read local cluster state: {error}"))?;
    let local_node_id = state.local_node_id.clone();
    // The operation's control plane fetches its configuration once; the
    // same publication supplies its peers.
    let (client, authoritative_shards) = match authoritative_catalog {
        Some((client, shards)) => (client, Some(shards)),
        None => (SifsControlPlaneKvClient::new(data_dir, &cluster_paths), None),
    };
    let peer_node_ids = sifs_operation_peer_node_ids(&client, &state)?;
    let content = LocalContentStore::new(data_dir.dfs_dir().join("content"))
        .map_err(|error| format!("cannot open DFS content store: {error}"))?;
    sifs_operation_remaining(operation_deadline, "opening the DFS content store")?;
    // The caller uses Main's normal typed call/result and attachment contract.
    let transport = sifs_main_caller_transport(data_dir, local_node_id.clone(), peer_node_ids)?;
    let registered_main_namespace_dispatch = transport.delegates_local_namespace_authority();
    let service = NetworkedDfsService::new(transport, content).with_control_plane(client);
    let metadata_shards = match authoritative_shards {
        Some(shards) => shards,
        None => read_sifs_metadata_shard_configs(&cluster_paths)?,
    };
    sifs_operation_remaining(operation_deadline, "opening DFS metadata shards")?;
    // A caller delegating to its Main keeps no local metadata store.
    let service = if registered_main_namespace_dispatch {
        service
            .into_main_sifs_client()
            .map_err(|error| format!("cannot open Main SIFS client: {error}"))?
    } else if let Some(metadata) =
        open_sifs_sharded_metadata_backend(data_dir, metadata_shards, &local_node_id)?
    {
        if hydrate_metadata {
            service
                .with_metadata_backend(metadata)
                .map_err(|error| format!("cannot open sharded SIFS metadata: {error}"))?
        } else {
            service
                .with_metadata_backend_lazy(metadata)
                .map_err(|error| format!("cannot open sharded SIFS metadata: {error}"))?
        }
    } else {
        let metadata = sinomo_runtime::dfs::LocalSobjMetadataBackend::open_for_inspection(
            sinomo_runtime::dfs::DfsMetadataShardId::new("root"),
            default_dfs_metadata_root(data_dir),
        )
        .map_err(|error| format!("cannot inspect local SIFS metadata: {error}"))?;
        if hydrate_metadata {
            service
                .with_metadata_backend(metadata)
                .map_err(|error| format!("cannot open local SIFS metadata: {error}"))?
        } else {
            service
                .with_metadata_backend_lazy(metadata)
                .map_err(|error| format!("cannot open local SIFS metadata: {error}"))?
        }
    };
    sifs_operation_remaining(operation_deadline, "opening DFS metadata shards")?;
    // Caller hydration stays observational. Main owns bootstrap, authority
    // rebind, recovery, journal ingest and all semantic publication.
    Ok(service)
}

/// Cold CLI callers own routing and result queues; resident Main owns effects.
fn sifs_main_caller_transport(
    data_dir: &SinomoDataDir,
    local_node_id: NodeId,
    peer_node_ids: Vec<NodeId>,
) -> Result<DfsNodeTransport, String> {
    let peer = sinomo_runtime::dfs::DaemonDfsPeerTransport::deferred(data_dir.clone()).map_err(
        |error| format!("SIFS caller requires the resident Main DFS transport: {error}"),
    )?;
    let (sync_peer, async_peer) = shared_sifs_peer_transports(peer);
    #[cfg(test)]
    let (sync_peer, async_peer) = crate::native_test_fixture::peer_transports(data_dir)
        .unwrap_or((sync_peer, async_peer));
    Ok(DfsNodeTransport::with_peer_transports_for_nodes(
        local_node_id,
        peer_node_ids,
        sinomo_runtime::network::DEFAULT_NETWORK_TIMEOUT,
        sync_peer,
        async_peer,
    )
    .with_registered_main_namespace_dispatch())
}

fn shared_sifs_peer_transports<T>(
    peer_transport: T,
) -> (Arc<dyn DfsPeerTransport>, Arc<dyn AsyncDfsPeerTransport>)
where
    T: DfsPeerTransport + AsyncDfsPeerTransport + 'static,
{
    let peer_transport = Arc::new(peer_transport);
    let sync_peer_transport: Arc<dyn DfsPeerTransport> = peer_transport.clone();
    let async_peer_transport: Arc<dyn AsyncDfsPeerTransport> = peer_transport;
    (sync_peer_transport, async_peer_transport)
}

/// Reads only the materialized cluster-KV projection published by the daemon.
///
/// `read_cluster_kv_latest_observed_snapshot_*` is appropriate inside the
/// daemon because it can consult the resident Raft view. An application
/// process must not use it here: a cache miss attempts to open the durable Raft
/// node before falling back to the materialized file, contending with the
/// daemon's exclusive `node.lock` and replaying durable state unnecessarily.
fn read_sifs_materialized_cluster_kv_snapshot(
    cluster_paths: &ClusterPaths,
) -> Result<Option<Arc<KvSnapshot>>, KvError> {
    cluster_paths
        .kv_paths()
        .local_cache()
        .cached_snapshot_arc_if_present()
}

/// Snapshot-only control-plane reader for strict observation paths.
///
/// Unlike the ordinary CLI client, a miss never probes the daemon and the
/// mutation methods are hard failures. The daemon owns reactive publication of
/// the local snapshot; an observer consumes that state without becoming a new
/// scheduling edge.
///
/// It answers one shard-selection read from one snapshot and is never a
/// service's control plane, so no request is routed by it and it has no
/// record change to wait for: it offers no configuration watch.
#[derive(Clone, Debug)]
struct SifsSnapshotControlPlaneKvClient {
    cluster_paths: ClusterPaths,
    snapshot: Arc<Mutex<SifsKvSnapshotCache>>,
}

#[derive(Debug, Default)]
struct SifsKvSnapshotCache {
    loaded: bool,
    snapshot: Option<Arc<KvSnapshot>>,
}

impl SifsSnapshotControlPlaneKvClient {
    #[cfg(test)]
    fn new(cluster_paths: &ClusterPaths) -> Self {
        Self {
            cluster_paths: cluster_paths.clone(),
            snapshot: Arc::new(Mutex::new(SifsKvSnapshotCache::default())),
        }
    }

    fn from_validated_snapshot(cluster_paths: &ClusterPaths, snapshot: Arc<KvSnapshot>) -> Self {
        Self {
            cluster_paths: cluster_paths.clone(),
            snapshot: Arc::new(Mutex::new(SifsKvSnapshotCache {
                loaded: true,
                snapshot: Some(snapshot),
            })),
        }
    }

    fn kv_error(&self, detail: impl Into<String>) -> KvError {
        KvError::Io {
            path: self.cluster_paths.kv_paths().snapshot.display().to_string(),
            detail: detail.into(),
        }
    }

    fn cached_snapshot(&self) -> Result<Option<Arc<KvSnapshot>>, KvError> {
        {
            let cache = self
                .snapshot
                .lock()
                .map_err(|_| self.kv_error("SIFS snapshot cache lock is poisoned"))?;
            if cache.loaded {
                return Ok(cache.snapshot.clone());
            }
        }
        let snapshot = read_sifs_materialized_cluster_kv_snapshot(&self.cluster_paths)
            .map_err(|source| self.kv_error(source.to_string()))?;
        let mut cache = self
            .snapshot
            .lock()
            .map_err(|_| self.kv_error("SIFS snapshot cache lock is poisoned"))?;
        cache.loaded = true;
        cache.snapshot = snapshot.clone();
        Ok(snapshot)
    }
}

impl DfsControlPlaneKvClient for SifsSnapshotControlPlaneKvClient {
    fn get(&self, key: &str) -> Result<Option<sinomo_runtime::kv::KvEntry>, KvError> {
        Ok(self
            .cached_snapshot()?
            .and_then(|snapshot| snapshot.get(key).cloned()))
    }

    fn range_prefix(&self, prefix: &str) -> Result<Vec<sinomo_runtime::kv::KvEntry>, KvError> {
        self.cached_snapshot()?.map_or_else(
            || Ok(Vec::new()),
            |snapshot| {
                snapshot.range_prefix_limited(
                    prefix,
                    sinomo_runtime::kv::CLUSTER_KV_RANGE_PREFIX_MAX_ENTRIES,
                )
            },
        )
    }

    fn put(&mut self, _key: String, _value: Vec<u8>) -> Result<KvRevision, KvError> {
        Err(self.kv_error("SIFS observation cannot mutate cluster KV"))
    }

    fn txn(&mut self, _txn: KvTxn) -> Result<KvTxnResponse, KvError> {
        Err(self.kv_error("SIFS observation cannot mutate cluster KV"))
    }
}

/// What one operation's client fetched from the local daemon.
#[derive(Clone, Debug)]
enum SifsFetchedConfiguration {
    Published(Arc<sinomo_runtime::dfs::DfsConfigurationSnapshot>),
    /// No coherent publication, or the fetch failed: every read of this
    /// operation is a ReadIndex request.
    Unavailable,
    /// The local daemon predates the snapshot route.
    Unsupported,
}

/// Control-plane client for CLI operations.
///
/// It fetches the local daemon's published configuration once per operation,
/// on its first read inside a published scope, and answers those scopes from
/// that snapshot until the service reports stale configuration through
/// `refresh_latest`; the next scope read then fetches once again. Every other
/// read is one bounded ReadIndex request and nothing it returns is retained;
/// operation-bound fence reads always cross ReadIndex.
///
/// An operation that has to wait for a shard record to change subscribes to
/// the daemon's configuration announcements, as a mounted client does for its
/// whole life, and from then on answers the published scopes from the
/// announced publication. An operation that never waits subscribes to
/// nothing.
#[derive(Clone)]
pub(crate) struct SifsControlPlaneKvClient {
    data_dir: SinomoDataDir,
    cluster_paths: ClusterPaths,
    configuration: Arc<Mutex<Option<SifsFetchedConfiguration>>>,
    /// The daemon's announced publications, once this operation waits on
    /// them. Dropping the operation's last client ends the subscription.
    followed: Arc<Mutex<Option<sinomo_runtime::dfs::MountedSifsControlPlaneKvClient>>>,
    /// Highest revision read or committed through the daemon; a ReadIndex
    /// reply below it is rejected.
    observed_revision: Arc<AtomicU64>,
    /// Highest revision of this operation's own commit inside a published
    /// scope; an older snapshot does not answer that scope.
    scope_write_revision: Arc<AtomicU64>,
    #[cfg(test)]
    peer_transport: Option<Arc<dyn DfsPeerTransport>>,
}

impl std::fmt::Debug for SifsControlPlaneKvClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SifsControlPlaneKvClient")
            .field("data_dir", &self.data_dir)
            .field("cluster_paths", &self.cluster_paths)
            .finish_non_exhaustive()
    }
}

impl SifsControlPlaneKvClient {
    pub(crate) fn new(data_dir: &SinomoDataDir, cluster_paths: &ClusterPaths) -> Self {
        Self {
            data_dir: data_dir.clone(),
            cluster_paths: cluster_paths.clone(),
            configuration: Arc::new(Mutex::new(None)),
            followed: Arc::new(Mutex::new(None)),
            observed_revision: Arc::new(AtomicU64::new(0)),
            scope_write_revision: Arc::new(AtomicU64::new(0)),
            #[cfg(test)]
            peer_transport: crate::native_test_fixture::peer_transports(data_dir).map(|peers| peers.0),
        }
    }

    /// The daemon's announced publications this operation follows, if it
    /// does. With `subscribe`, an operation that does not follow them yet
    /// starts to: the subscription is the daemon's own event stream, held by
    /// the same feed a mounted client uses.
    fn followed_configuration(
        &self,
        subscribe: bool,
    ) -> Option<sinomo_runtime::dfs::MountedSifsControlPlaneKvClient> {
        let mut followed = self.followed.lock().ok()?;
        if followed.is_none() && subscribe {
            let peer = sinomo_runtime::dfs::DaemonDfsPeerTransport::deferred(self.data_dir.clone())
                .ok()?;
            let (sync_peer, async_peer) = shared_sifs_peer_transports(peer);
            #[cfg(test)]
            let (sync_peer, async_peer) =
                crate::native_test_fixture::peer_transports(&self.data_dir)
                    .unwrap_or((sync_peer, async_peer));
            *followed = Some(
                sinomo_runtime::dfs::MountedSifsControlPlaneKvClient::new_authoritative(
                    &self.data_dir,
                    sync_peer,
                    async_peer,
                ),
            );
        }
        followed.clone()
    }

    #[cfg(test)]
    fn with_peer_transport(mut self, peer_transport: Arc<dyn DfsPeerTransport>) -> Self {
        self.peer_transport = Some(peer_transport);
        self
    }

    /// Use a configuration this operation already holds instead of fetching
    /// one. Returns false if the operation already fetched its own.
    fn install_configuration(
        &self,
        configuration: Arc<sinomo_runtime::dfs::DfsConfigurationSnapshot>,
    ) -> bool {
        let Ok(mut held) = self.configuration.lock() else {
            return false;
        };
        if held.is_some() {
            return false;
        }
        *held = Some(SifsFetchedConfiguration::Published(configuration));
        true
    }

    fn kv_error(&self, source: impl std::fmt::Display) -> KvError {
        KvError::Io {
            path: self.cluster_paths.kv_paths().snapshot.display().to_string(),
            detail: source.to_string(),
        }
    }

    fn call_local_daemon_kv_rpc(
        &self,
        payload: sinomo_runtime::kv::ClusterKvRpcPayload,
        max_response_bytes: usize,
    ) -> Result<network::ObjectRpcResponse, KvError> {
        self.call_local_daemon_kv_rpc_raw(payload, max_response_bytes)
            .map_err(|source| self.kv_error(source))
    }

    fn call_local_daemon_kv_rpc_raw(
        &self,
        payload: sinomo_runtime::kv::ClusterKvRpcPayload,
        max_response_bytes: usize,
    ) -> Result<network::ObjectRpcResponse, DfsPeerTransportError> {
        let expected_route = payload.route;
        let call = network::ObjectRpcCall::value(network::ObjectRpcRequest::from_encoded_body(
            payload.route,
            payload.category,
            payload.body,
        ));
        self.call_local_daemon_kv_call_raw(call, expected_route, max_response_bytes)
    }

    fn call_local_daemon_kv_call_raw(
        &self,
        call: network::ObjectRpcCall,
        expected_route: &str,
        max_response_bytes: usize,
    ) -> Result<network::ObjectRpcResponse, DfsPeerTransportError> {
        let state = cluster::read_cluster_state_without_kv(&self.cluster_paths)
            .map_err(|source| DfsPeerTransportError::new(source.to_string()))?;
        #[cfg(test)]
        let peer_transport = self.peer_transport.clone().map_or_else(
            || {
                sinomo_runtime::dfs::DaemonDfsPeerTransport::connect(self.data_dir.clone())
                    .map(|transport| Arc::new(transport) as Arc<dyn DfsPeerTransport>)
                    .map_err(|source| DfsPeerTransportError::new(source.to_string()))
            },
            Ok,
        )?;
        #[cfg(not(test))]
        let peer_transport: Arc<dyn DfsPeerTransport> = Arc::new(
            sinomo_runtime::dfs::DaemonDfsPeerTransport::connect(self.data_dir.clone())
                .map_err(|source| DfsPeerTransportError::new(source.to_string()))?,
        );
        let result = peer_transport.call_object_rpc(
            &state.local_node_id,
            call,
            DfsObjectRpcSendOptions::default()
                .with_overall_timeout(network::DEFAULT_NETWORK_TIMEOUT),
        )?;
        let rpc_runtime = SifsRpcRuntime::new().map_err(DfsPeerTransportError::new)?;
        let response = block_on_sifs_network_rpc(&rpc_runtime, async move {
            result
                .into_materialized_value_response(max_response_bytes)
                .await
        })
        .map_err(DfsPeerTransportError::from_network)?;
        if response.route != expected_route {
            return Err(DfsPeerTransportError::new(format!(
                "SIFS cluster KV route {expected_route} returned mismatched route {}",
                response.route
            )));
        }
        response
            .error_detail()
            .map_err(DfsPeerTransportError::from_network)?;
        Ok(response)
    }

    /// One fetch per operation. A failed fetch is not retried; this
    /// operation then reads through ReadIndex.
    fn fetch_configuration(&self) -> SifsFetchedConfiguration {
        let fetched = sinomo_runtime::dfs::dfs_configuration_snapshot_call()
            .map_err(|error| self.kv_error(error))
            .and_then(|call| {
                self.call_local_daemon_kv_call_raw(
                    call,
                    sinomo_runtime::dfs::DFS_CONFIGURATION_SNAPSHOT_ROUTE,
                    sinomo_runtime::dfs::dfs_configuration_snapshot_max_response_bytes(),
                )
                .map_err(|error| {
                    if error.is_unknown_route(sinomo_runtime::dfs::DFS_CONFIGURATION_SNAPSHOT_ROUTE)
                    {
                        sinomo_runtime::dfs::dfs_configuration_snapshot_unsupported()
                    } else {
                        self.kv_error(error)
                    }
                })
            })
            .and_then(|response| {
                sinomo_runtime::dfs::decode_dfs_configuration_snapshot_response(&response)
            });
        match fetched {
            Ok(sinomo_runtime::dfs::DfsFetchedConfiguration::Published(snapshot)) => {
                SifsFetchedConfiguration::Published(snapshot)
            }
            Ok(sinomo_runtime::dfs::DfsFetchedConfiguration::Pending(_)) => {
                SifsFetchedConfiguration::Unavailable
            }
            Err(error) if sinomo_runtime::dfs::is_dfs_configuration_snapshot_unsupported(&error) => {
                SifsFetchedConfiguration::Unsupported
            }
            Err(error) => {
                tracing::debug!(%error, "SIFS operation reads without the published DFS configuration");
                SifsFetchedConfiguration::Unavailable
            }
        }
    }

    /// The operation's configuration, if it is current for this operation's
    /// own writes. An older daemon is a typed error, never a fallback.
    fn published_configuration(
        &self,
    ) -> Result<Option<Arc<sinomo_runtime::dfs::DfsConfigurationSnapshot>>, KvError> {
        let fetched = match self.followed_configuration(false) {
            // A publication the feed does not hold yet answers nothing: the
            // read is a ReadIndex request until the feed has it.
            Some(followed) => match DfsControlPlaneKvClient::configuration_snapshot(&followed)? {
                Some(snapshot) => SifsFetchedConfiguration::Published(snapshot),
                None => SifsFetchedConfiguration::Unavailable,
            },
            None => {
                let mut held = self
                    .configuration
                    .lock()
                    .map_err(|_| self.kv_error("SIFS configuration lock is poisoned"))?;
                held.get_or_insert_with(|| self.fetch_configuration())
                    .clone()
            }
        };
        let snapshot = match fetched {
            SifsFetchedConfiguration::Published(snapshot) => snapshot,
            SifsFetchedConfiguration::Unavailable => return Ok(None),
            SifsFetchedConfiguration::Unsupported => {
                return Err(sinomo_runtime::dfs::dfs_configuration_snapshot_unsupported());
            }
        };
        let floor = self.scope_write_revision.load(Ordering::Acquire);
        let current = snapshot
            .revision()
            .is_some_and(|revision| revision.0 >= floor)
            && snapshot
                .write_configuration()
                .is_none_or(|write| write.revision().0 >= floor);
        Ok(current.then_some(snapshot))
    }

    fn covering_snapshot(
        &self,
        key_or_prefix: &str,
    ) -> Result<Option<Arc<sinomo_runtime::dfs::DfsConfigurationSnapshot>>, KvError> {
        if !sinomo_runtime::dfs::dfs_configuration_scope_contains(key_or_prefix) {
            return Ok(None);
        }
        Ok(self
            .published_configuration()?
            .filter(|snapshot| snapshot.covering_revision(key_or_prefix).is_some()))
    }

    fn accept_authoritative_revision(
        &self,
        observed: KvRevision,
        scope: &str,
    ) -> Result<(), KvError> {
        let minimum = self.observed_revision.load(Ordering::Acquire);
        if observed.0 < minimum {
            return Err(KvError::AuthorityUnavailable {
                detail: format!(
                    "authoritative SIFS read for {scope:?} returned revision {}, below observed revision {minimum}",
                    observed.0,
                ),
            });
        }
        self.observed_revision.fetch_max(observed.0, Ordering::AcqRel);
        Ok(())
    }

    fn fetch_authoritative_entry(
        &self,
        key: &str,
    ) -> Result<Option<sinomo_runtime::kv::KvEntry>, KvError> {
        let payload = sinomo_runtime::kv::cluster_kv_authoritative_entry_rpc_payload(key)?;
        let response = self.call_local_daemon_kv_rpc(payload, 1024 * 1024)?;
        let read =
            sinomo_runtime::kv::decode_cluster_kv_authoritative_entry_rpc_body(&response.body)?;
        if read.value.as_ref().is_some_and(|entry| entry.key != key) {
            return Err(KvError::Serialization {
                detail: format!(
                    "authoritative SIFS read for {key:?} returned entry for {:?}",
                    read.value.as_ref().expect("checked entry").key,
                ),
            });
        }
        self.accept_authoritative_revision(read.authority.revision, key)?;
        Ok(read.value)
    }

    fn fetch_authoritative_entries(
        &self,
        keys: &[String],
    ) -> Result<Vec<Option<sinomo_runtime::kv::KvEntry>>, KvError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        sinomo_runtime::kv::validate_cluster_kv_authoritative_entries_request_keys(keys)?;
        let route = sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRIES_ROUTE;
        let call = network::ObjectRpcCall::encode_value(
            route,
            sinomo_runtime::kv::CLUSTER_KV_RPC_CATEGORY,
            sinomo_runtime::kv::ClusterKvAuthoritativeEntriesRequest {
                keys: keys.to_vec(),
            },
        )
        .map_err(|source| self.kv_error(source))?;
        let response = self
            .call_local_daemon_kv_call_raw(
                call,
                route,
                sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRIES_MAX_PAYLOAD_BYTES
                    .saturating_add(1024 * 1024),
            )
            .map_err(|error| self.kv_error(error))?;
        let read = sinomo_runtime::kv::decode_cluster_kv_authoritative_entries_rpc_body(
            &response.body,
            keys,
        )?;
        if keys.len() != read.value.len() {
            return Err(KvError::Serialization {
                detail: format!(
                    "authoritative SIFS exact-key set returned {} values for {} keys",
                    read.value.len(),
                    keys.len(),
                ),
            });
        }
        for (key, value) in keys.iter().zip(&read.value) {
            if value.as_ref().is_some_and(|entry| entry.key != *key) {
                return Err(KvError::Serialization {
                    detail: format!(
                        "authoritative SIFS read for {key:?} returned entry for {:?}",
                        value.as_ref().expect("checked entry").key,
                    ),
                });
            }
        }
        self.accept_authoritative_revision(read.authority.revision, "exact-key set")?;
        Ok(read.value)
    }

    fn fetch_authoritative_prefix(
        &self,
        prefix: &str,
    ) -> Result<sinomo_runtime::kv::KvAuthoritativeRead<Vec<sinomo_runtime::kv::KvEntry>>, KvError>
    {
        let payload =
            sinomo_runtime::kv::cluster_kv_authoritative_range_prefix_rpc_payload(prefix)?;
        let response = self.call_local_daemon_kv_rpc(
            payload,
            sinomo_runtime::kv::CLUSTER_KV_RANGE_PREFIX_MAX_PAYLOAD_BYTES
                .saturating_add(1024 * 1024),
        )?;
        let read = sinomo_runtime::kv::decode_cluster_kv_authoritative_range_prefix_rpc_body(
            &response.body,
        )?;
        if let Some(entry) = read
            .value
            .iter()
            .find(|entry| !entry.key.starts_with(prefix))
        {
            return Err(KvError::Serialization {
                detail: format!(
                    "authoritative SIFS prefix read for {prefix:?} returned entry for {:?}",
                    entry.key,
                ),
            });
        }
        self.accept_authoritative_revision(read.authority.revision, prefix)?;
        Ok(read)
    }

    /// One metadata-shard catalog and the publication that answered it, if
    /// any. A ReadIndex answer carries no publication identity.
    fn metadata_shard_catalog(
        &self,
        prefix: &str,
    ) -> Result<
        (
            Option<Arc<sinomo_runtime::dfs::DfsConfigurationSnapshot>>,
            Vec<sinomo_runtime::kv::KvEntry>,
        ),
        KvError,
    > {
        if let Some(snapshot) = self.covering_snapshot(prefix)? {
            let entries = snapshot.entries(prefix).unwrap_or_default().to_vec();
            return Ok((Some(snapshot), entries));
        }
        Ok((None, self.fetch_authoritative_prefix(prefix)?.value))
    }
}

/// A test context's quorum-validated cluster snapshot as this operation's
/// configuration. Every published scope is that one snapshot under its one
/// current-term proof, with the consensus record it carries as the floor.
fn sifs_configuration_from_authoritative_snapshot(
    snapshot: &KvSnapshot,
    authority: sinomo_runtime::kv::KvAuthorityProof,
) -> Result<Arc<sinomo_runtime::dfs::DfsConfigurationSnapshot>, KvError> {
    let scope = |prefix: &str| {
        snapshot
            .entries
            .iter()
            .filter(|entry| entry.key.starts_with(prefix))
            .cloned()
            .collect::<Vec<_>>()
    };
    let filesystem_entries = scope("/dfs/filesystems/");
    let write = snapshot
        .get(&sinomo_runtime::kv::cluster_kv_raft_config_key())
        .cloned()
        .map(|floor| sinomo_runtime::dfs::DfsWriteConfigurationWire {
            revision: snapshot.revision,
            scopes: vec![
                filesystem_entries.clone(),
                scope(content_services_prefix()),
                scope(sinomo_runtime::service::CLUSTER_SERVICES_KV_PREFIX),
                scope("/cluster/members/"),
            ],
            authority: vec![authority; 4],
            floor: sinomo_runtime::kv::KvLocalRead {
                value: Some(floor),
                revision: snapshot.revision,
                applied_index: authority.commit_index,
                observed_term: authority.term,
                known_leader: None,
            },
        });
    sinomo_runtime::dfs::DfsConfigurationSnapshot::from_wire(
        sinomo_runtime::dfs::DfsConfigurationSnapshotWire {
            publication: sinomo_runtime::dfs::DfsConfigurationPublication {
                generation: 0,
                projection_generation: 0,
                storage_generation: 0,
                revision: Some(snapshot.revision),
            },
            filesystem_entries,
            write,
        },
    )
    .map(Arc::new)
}

impl DfsControlPlaneKvClient for SifsControlPlaneKvClient {
    /// sinomo:kv-configuration: Lend the snapshot the local daemon floor-checked and published, fetched once for this operation.
    fn configuration_snapshot(
        &self,
    ) -> Result<Option<Arc<sinomo_runtime::dfs::DfsConfigurationSnapshot>>, KvError> {
        self.published_configuration()
    }

    /// Stale-configuration evidence ends this operation's view; the next
    /// published-scope read fetches once again. Nothing is read here.
    fn refresh_latest(&mut self) -> Result<(), KvError> {
        *self
            .configuration
            .lock()
            .map_err(|_| self.kv_error("SIFS configuration lock is poisoned"))? = None;
        Ok(())
    }

    /// A CLI operation is its own requester: it routes its requests itself
    /// and follows its shard's record itself, so it waits on the daemon's
    /// configuration announcements for that record to change.
    /// sinomo:kv-configuration: Observe replacements of the snapshot the local daemon publishes, on its event stream.
    fn watch_configuration_changes(
        &self,
    ) -> Option<Box<dyn sinomo_runtime::dfs::DfsConfigurationChangeWatch>> {
        DfsControlPlaneKvClient::watch_configuration_changes(&self.followed_configuration(true)?)
    }

    fn get(&self, key: &str) -> Result<Option<sinomo_runtime::kv::KvEntry>, KvError> {
        if let Some(snapshot) = self.covering_snapshot(key)? {
            return Ok(snapshot.entry(key).flatten().cloned());
        }
        self.fetch_authoritative_entry(key)
    }

    fn get_consistent(
        &self,
        keys: &[String],
    ) -> Result<Vec<Option<sinomo_runtime::kv::KvEntry>>, KvError> {
        if !keys.is_empty()
            && keys
                .iter()
                .all(|key| sinomo_runtime::dfs::dfs_configuration_scope_contains(key))
            && let Some(snapshot) = self.published_configuration()?
            && keys
                .iter()
                .all(|key| snapshot.covering_revision(key).is_some())
        {
            return Ok(keys
                .iter()
                .map(|key| snapshot.entry(key).flatten().cloned())
                .collect());
        }
        // One exact-set ReadIndex pins every key to the same committed view.
        self.fetch_authoritative_entries(keys)
    }

    fn get_authoritative_consistent(
        &mut self,
        keys: &[String],
    ) -> Result<Vec<Option<sinomo_runtime::kv::KvEntry>>, KvError> {
        // Operation-bound fences never inherit a publication.
        self.fetch_authoritative_entries(keys)
    }

    fn range_prefix(&self, prefix: &str) -> Result<Vec<sinomo_runtime::kv::KvEntry>, KvError> {
        if let Some(snapshot) = self.covering_snapshot(prefix)? {
            return Ok(snapshot.entries(prefix).unwrap_or_default().to_vec());
        }
        Ok(self.fetch_authoritative_prefix(prefix)?.value)
    }

    fn range_prefix_authoritative(
        &mut self,
        prefix: &str,
    ) -> Result<sinomo_runtime::dfs::DfsAuthoritativePrefixProjection, KvError> {
        let read = self.fetch_authoritative_prefix(prefix)?;
        sinomo_runtime::dfs::DfsAuthoritativePrefixProjection::complete(
            prefix,
            read.value,
            read.authority.revision,
        )
    }

    fn put(
        &mut self,
        key: String,
        value: Vec<u8>,
    ) -> Result<sinomo_runtime::kv::KvRevision, KvError> {
        let response = self.txn(KvTxn {
            compares: Vec::new(),
            success: vec![KvOp::Put {
                key,
                value,
                lease_id: None,
            }],
            failure: Vec::new(),
        })?;
        Ok(response.revision)
    }

    fn txn(&mut self, txn: KvTxn) -> Result<KvTxnResponse, KvError> {
        self.txn_with_native_authority(txn)
            .map(|(response, _)| response)
    }

    fn txn_with_native_authority(
        &mut self,
        txn: KvTxn,
    ) -> Result<
        (
            KvTxnResponse,
            Option<sinomo_runtime::dfs::DfsNativeTxnCommit>,
        ),
        KvError,
    > {
        let request = KvTxnRequest::generated(txn);
        let submitted_digest = sinomo_runtime::kv::kv_command_digest(
            &sinomo_runtime::kv::KvCommand::Txn(request.txn.clone()),
        )?;
        let payload = sinomo_runtime::kv::cluster_kv_txn_rpc_payload(&request)?;
        let response = self.call_local_daemon_kv_rpc(payload, 1024 * 1024)?;
        let result = sinomo_runtime::kv::decode_cluster_kv_txn_rpc_body(&response.body)?;
        if result.request_id != request.request_id {
            return Err(KvError::Serialization {
                detail: format!(
                    "SIFS cluster KV transaction response request id {} does not match {}",
                    result.request_id, request.request_id
                ),
            });
        }
        if result.submitted_command_digest != Some(submitted_digest) {
            return Err(KvError::Serialization {
                detail: "SIFS cluster KV transaction response does not bind the submitted command"
                    .into(),
            });
        }
        let response = result
            .txn_response
            .clone()
            .ok_or_else(|| KvError::Serialization {
                detail: "cluster KV returned a barrier result for a SIFS control-plane transaction"
                    .to_string(),
            })?;
        sinomo_runtime::kv::validate_cluster_kv_txn_authority_proof(
            &result.authority,
            result.replayed_committed_request,
            response.revision,
        )?;
        self.observed_revision
            .fetch_max(response.revision.0, Ordering::AcqRel);
        let executed = if response.succeeded {
            &request.txn.success
        } else {
            &request.txn.failure
        };
        let touches_published_scope = executed.iter().any(|operation| match operation {
            KvOp::Put { key, .. } | KvOp::Delete { key } => {
                sinomo_runtime::dfs::dfs_configuration_scope_contains(key)
            }
            KvOp::DeletePrefix { prefix } => {
                sinomo_runtime::dfs::dfs_configuration_scopes_overlap(prefix)
            }
            // A revoked lease can delete leased keys inside any scope.
            KvOp::LeaseRevoke { .. } => true,
            KvOp::LeaseGrant { .. } | KvOp::LeaseKeepAlive { .. } => false,
        });
        if touches_published_scope {
            self.scope_write_revision
                .fetch_max(response.revision.0, Ordering::AcqRel);
        }
        Ok((
            response,
            Some(sinomo_runtime::dfs::DfsNativeTxnCommit {
                request,
                result: sinomo_runtime::kv::ClusterKvTxnCompactCommitResult {
                    request_id: result.request_id,
                    submitted_command_digest: result.submitted_command_digest,
                    command_digest: result.command_digest,
                    txn_response: result.txn_response,
                    authority: result.authority,
                    replayed_committed_request: result.replayed_committed_request,
                },
            }),
        ))
    }
}

#[cfg(test)]
fn empty_sifs_kv_snapshot(revision: KvRevision) -> KvSnapshot {
    KvSnapshot {
        revision,
        compacted_revision: KvRevision::ZERO,
        entries: Vec::new(),
        leases: Vec::new(),
        events: Vec::new(),
        committed_requests: Vec::new(),
        expired_requests: Vec::new(),
    }
}

/// Control-plane client used by the metadata-less bulk requester.
///
/// It refuses every operation once the shard catalog makes the local node a
/// metadata primary. A catalog answered by the operation's published
/// configuration is validated once per publication; a catalog answered by
/// ReadIndex is validated on every use.
#[derive(Clone, Debug)]
struct SifsOneShotBulkWriteControlPlaneKvClient {
    inner: SifsControlPlaneKvClient,
    local_node_id: NodeId,
    validated_configuration: Arc<Mutex<Option<Arc<sinomo_runtime::dfs::DfsConfigurationSnapshot>>>>,
}

impl SifsOneShotBulkWriteControlPlaneKvClient {
    fn new(data_dir: &SinomoDataDir, cluster_paths: &ClusterPaths, local_node_id: NodeId) -> Self {
        Self {
            inner: SifsControlPlaneKvClient::new(data_dir, cluster_paths),
            local_node_id,
            validated_configuration: Arc::new(Mutex::new(None)),
        }
    }

    fn validate_cached_catalog(&self) -> Result<(), KvError> {
        self.validated_cached_catalog().map(|_| ())
    }

    fn validated_cached_catalog(&self) -> Result<Vec<DfsMetadataShardConfig>, KvError> {
        let prefix = format!("{}/", metadata_shards_prefix(&sifs_file_system_id()));
        let (configuration, entries) = self.inner.metadata_shard_catalog(&prefix)?;
        let shards = decode_sifs_metadata_shard_configs(entries)
            .map_err(|error| self.inner.kv_error(error))?;
        if let Some(configuration) = configuration.as_ref() {
            let validated = self.validated_configuration.lock().map_err(|_| {
                self.inner
                    .kv_error("DFS catalog validation lock is poisoned")
            })?;
            if validated
                .as_ref()
                .is_some_and(|validated| Arc::ptr_eq(validated, configuration))
            {
                return Ok(shards);
            }
        }

        validate_one_shot_bulk_write_catalog(true, &self.local_node_id, &shards)
            .map_err(|error| self.inner.kv_error(error))?;

        if let Some(configuration) = configuration {
            *self.validated_configuration.lock().map_err(|_| {
                self.inner
                    .kv_error("DFS catalog validation lock is poisoned")
            })? = Some(configuration);
        }
        Ok(shards)
    }
}

impl DfsControlPlaneKvClient for SifsOneShotBulkWriteControlPlaneKvClient {
    fn configuration_snapshot(
        &self,
    ) -> Result<Option<Arc<sinomo_runtime::dfs::DfsConfigurationSnapshot>>, KvError> {
        let configuration = self.inner.configuration_snapshot()?;
        self.validate_cached_catalog()?;
        Ok(configuration)
    }

    fn refresh_latest(&mut self) -> Result<(), KvError> {
        self.inner.refresh_latest()?;
        self.validate_cached_catalog()
    }

    /// The bulk requester follows its shard's record like any CLI operation;
    /// every catalog it then reads is validated as before.
    fn watch_configuration_changes(
        &self,
    ) -> Option<Box<dyn sinomo_runtime::dfs::DfsConfigurationChangeWatch>> {
        self.inner.watch_configuration_changes()
    }

    fn get(&self, key: &str) -> Result<Option<sinomo_runtime::kv::KvEntry>, KvError> {
        let value = self.inner.get(key)?;
        self.validate_cached_catalog()?;
        Ok(value)
    }

    fn get_consistent(
        &self,
        keys: &[String],
    ) -> Result<Vec<Option<sinomo_runtime::kv::KvEntry>>, KvError> {
        let values = self.inner.get_consistent(keys)?;
        self.validate_cached_catalog()?;
        Ok(values)
    }

    fn get_authoritative_consistent(
        &mut self,
        keys: &[String],
    ) -> Result<Vec<Option<sinomo_runtime::kv::KvEntry>>, KvError> {
        let values = self.inner.get_authoritative_consistent(keys)?;
        self.validate_cached_catalog()?;
        Ok(values)
    }

    fn range_prefix(&self, prefix: &str) -> Result<Vec<sinomo_runtime::kv::KvEntry>, KvError> {
        let entries = self.inner.range_prefix(prefix)?;
        self.validate_cached_catalog()?;
        Ok(entries)
    }

    fn range_prefix_authoritative(
        &mut self,
        prefix: &str,
    ) -> Result<sinomo_runtime::dfs::DfsAuthoritativePrefixProjection, KvError> {
        let projection = self.inner.range_prefix_authoritative(prefix)?;
        self.validate_cached_catalog()?;
        Ok(projection)
    }

    fn put(&mut self, key: String, value: Vec<u8>) -> Result<KvRevision, KvError> {
        self.validate_cached_catalog()?;
        let revision = self.inner.put(key, value)?;
        self.validate_cached_catalog()?;
        Ok(revision)
    }

    fn txn(&mut self, txn: KvTxn) -> Result<KvTxnResponse, KvError> {
        self.validate_cached_catalog()?;
        let response = self.inner.txn(txn)?;
        self.validate_cached_catalog()?;
        Ok(response)
    }
    fn txn_with_native_authority(
        &mut self,
        txn: KvTxn,
    ) -> Result<
        (
            KvTxnResponse,
            Option<sinomo_runtime::dfs::DfsNativeTxnCommit>,
        ),
        KvError,
    > {
        self.validate_cached_catalog()?;
        let response = self.inner.txn_with_native_authority(txn)?;
        self.validate_cached_catalog()?;
        Ok(response)
    }
}

fn read_sifs_metadata_shard_configs(
    cluster_paths: &ClusterPaths,
) -> Result<Vec<DfsMetadataShardConfig>, String> {
    if !cluster_paths.state.exists() {
        return Ok(Vec::new());
    }
    let file_system_id = sifs_file_system_id();
    let prefix = format!("{}/", metadata_shards_prefix(&file_system_id));
    let entries = read_sifs_materialized_cluster_kv_snapshot(cluster_paths)
        .map_err(|error| format!("cannot read DFS metadata shard config: {error}"))?
        .map_or_else(
            || Ok(Vec::new()),
            |snapshot| {
                snapshot.range_prefix_limited(
                    &prefix,
                    sinomo_runtime::kv::CLUSTER_KV_RANGE_PREFIX_MAX_ENTRIES,
                )
            },
        )
        .map_err(|error| format!("cannot read DFS metadata shard config: {error}"))?;
    decode_sifs_metadata_shard_configs(entries)
}

fn decode_sifs_metadata_shard_configs(
    entries: Vec<sinomo_runtime::kv::KvEntry>,
) -> Result<Vec<DfsMetadataShardConfig>, String> {
    let mut shards = Vec::new();
    for entry in entries {
        shards.push(
            entry
                .decode::<DfsMetadataShardConfig>()
                .map_err(|error| format!("cannot decode DFS metadata shard config: {error}"))?,
        );
    }
    shards.sort_by(|left, right| left.shard_id.cmp(&right.shard_id));
    Ok(shards)
}

fn validate_one_shot_bulk_write_catalog(
    daemon_backed_transport: bool,
    local_node_id: &NodeId,
    shards: &[DfsMetadataShardConfig],
) -> Result<(), String> {
    if !daemon_backed_transport {
        return Err(
            "one-shot SIFS bulk write requires the resident daemon DFS transport".to_string(),
        );
    }
    if shards.is_empty() {
        return Err(
            "one-shot SIFS bulk write requires a nonempty metadata shard catalog".to_string(),
        );
    }
    let file_system_id = sifs_file_system_id();
    let mut shard_ids = BTreeSet::new();
    for shard in shards {
        if shard.file_system_id != file_system_id {
            return Err(format!(
                "one-shot SIFS bulk write catalog contains shard {} for filesystem {}",
                shard.shard_id, shard.file_system_id
            ));
        }
        if !shard_ids.insert(shard.shard_id.clone()) {
            return Err(format!(
                "one-shot SIFS bulk write catalog contains duplicate shard id {}",
                shard.shard_id
            ));
        }
    }
    if let Some(shard) = shards
        .iter()
        .find(|shard| shard.primary_node_id == *local_node_id)
    {
        return Err(format!(
            "one-shot SIFS bulk write is fenced because local node {local_node_id} is primary for metadata shard {} at epoch {}",
            shard.shard_id, shard.epoch
        ));
    }
    validate_one_shot_bulk_write_paths(
        shards,
        [
            "/",
            "/services/.catalog-coverage",
            "/users/.catalog-coverage",
        ],
    )?;
    Ok(())
}

fn validate_one_shot_bulk_write_paths<'a>(
    shards: &[DfsMetadataShardConfig],
    paths: impl IntoIterator<Item = &'a str>,
) -> Result<(), String> {
    for path in paths {
        if select_metadata_shard_config_for_path_strict_default_sifs_split(
            &sifs_file_system_id(),
            shards,
            path,
        )
        .map_err(|error| format!("metadata shard catalog cannot route {path}: {error}"))?
        .is_none()
        {
            return Err(format!(
                "one-shot SIFS bulk write metadata shard catalog has no route for {path}"
            ));
        }
    }
    Ok(())
}

fn open_sifs_sharded_metadata_backend(
    data_dir: &SinomoDataDir,
    shards: Vec<DfsMetadataShardConfig>,
    local_node_id: &NodeId,
) -> Result<Option<sinomo_runtime::dfs::LocalShardedMetadataBackend>, String> {
    if shards.is_empty() {
        return Ok(None);
    }
    let metadata_root = default_dfs_metadata_shards_root(data_dir);
    sinomo_runtime::dfs::LocalShardedMetadataBackend::open_for_inspection_at_node(
        metadata_root,
        shards,
        local_node_id,
    )
    .map(Some)
    .map_err(|error| format!("cannot open DFS metadata shards: {error}"))
}

/// DFS peers named by an operation's published configuration. `None` when
/// the operation holds no publication with membership and provider scopes.
fn sifs_configured_peer_node_ids(
    configuration: Option<&sinomo_runtime::dfs::DfsConfigurationSnapshot>,
    state: &sinomo_runtime::core::ClusterBootstrapState,
) -> Result<Option<Vec<NodeId>>, String> {
    let Some(configuration) = configuration else {
        return Ok(None);
    };
    sinomo_runtime::dfs::dfs_peer_node_ids_from_configuration(configuration, state)
        .map_err(|error| format!("cannot derive DFS service peers: {error}"))
}

/// Peers for one operation from the configuration its client fetched. While
/// the daemon publishes none, the operation starts from the local node alone;
/// an older daemon without the publication is a typed error.
fn sifs_operation_peer_node_ids(
    client: &SifsControlPlaneKvClient,
    state: &sinomo_runtime::core::ClusterBootstrapState,
) -> Result<Vec<NodeId>, String> {
    let configuration = client
        .configuration_snapshot()
        .map_err(|error| format!("cannot discover DFS service peers: {error}"))?;
    Ok(
        sifs_configured_peer_node_ids(configuration.as_deref(), state)?
            .unwrap_or_else(|| vec![state.local_node_id.clone()]),
    )
}

/// The published configuration for an open that has no service yet.
fn sifs_open_configuration(
    data_dir: &SinomoDataDir,
) -> Option<Arc<sinomo_runtime::dfs::DfsConfigurationSnapshot>> {
    let cluster_paths = ClusterPaths::new(data_dir);
    if !cluster_paths.state.exists() {
        return None;
    }
    SifsControlPlaneKvClient::new(data_dir, &cluster_paths)
        .configuration_snapshot()
        .ok()
        .flatten()
}

/// Content replica candidates from one published configuration: content
/// owners that are also DFS peers, ranked by current connectivity.
fn sifs_replica_candidates(
    data_dir: &SinomoDataDir,
    local_node_id: &NodeId,
    configuration: Option<&sinomo_runtime::dfs::DfsConfigurationSnapshot>,
) -> Vec<NodeId> {
    let mut candidates = vec![local_node_id.clone()];
    let cluster_paths = ClusterPaths::new(data_dir);
    if !cluster_paths.state.exists() {
        return candidates;
    }
    let Ok(state) = cluster::read_cluster_state_without_kv(&cluster_paths) else {
        return candidates;
    };
    let Ok(Some(routable_node_ids)) = sifs_configured_peer_node_ids(configuration, &state) else {
        return candidates;
    };
    let routable_node_ids = routable_node_ids.into_iter().collect::<BTreeSet<_>>();
    let Some(entries) = configuration.and_then(|configuration| {
        configuration.entries(content_services_prefix())
    }) else {
        return candidates;
    };
    let graph = network::ClusterConnectivityGraph::read_for_local(&cluster_paths, &state);
    let mut content_node_ids = entries
        .iter()
        .filter_map(|entry| entry.decode::<DfsNodeAdvertisement>().ok())
        .map(|advertisement| advertisement.node_id)
        .collect::<Vec<_>>();
    content_node_ids.sort();
    content_node_ids.dedup();
    content_node_ids
        .sort_by_key(|node_id| sifs_replica_candidate_rank(&graph, local_node_id, node_id));
    for remote_node_id in content_node_ids {
        if remote_node_id != *local_node_id
            && routable_node_ids.contains(&remote_node_id)
            && graph
                .best_healthy_endpoint(local_node_id, &remote_node_id)
                .is_some()
        {
            candidates.push(remote_node_id);
        }
    }
    candidates
}

#[derive(Clone, Debug, Default)]
struct SifsPlacementConnectivitySnapshot {
    local_node_id: Option<NodeId>,
    graph: Option<network::ClusterConnectivityGraph>,
    advertised_endpoints: Vec<sinomo_runtime::core::ClusterEndpointRecord>,
}

impl SifsPlacementConnectivitySnapshot {
    fn reachability(&self, target_node_id: &NodeId) -> DfsPlacementNodeReachability {
        let Some(local_node_id) = self.local_node_id.as_ref() else {
            return DfsPlacementNodeReachability::Unknown;
        };
        if target_node_id == local_node_id {
            return DfsPlacementNodeReachability::Local;
        }
        let Some(graph) = self.graph.as_ref() else {
            return DfsPlacementNodeReachability::Unknown;
        };
        sifs_placement_node_reachability(
            graph,
            &self.advertised_endpoints,
            local_node_id,
            target_node_id,
        )
    }

    fn explicitly_unavailable_node_ids(&self) -> BTreeSet<NodeId> {
        self.advertised_endpoints
            .iter()
            .map(|endpoint| endpoint.node_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter(|node_id| {
                self.reachability(node_id) == DfsPlacementNodeReachability::Unreachable
            })
            .collect()
    }
}

fn sifs_placement_connectivity_snapshot(
    cluster_paths: &ClusterPaths,
) -> SifsPlacementConnectivitySnapshot {
    let Ok(state) = cluster::read_cluster_state_without_kv(cluster_paths) else {
        return SifsPlacementConnectivitySnapshot::default();
    };
    let local_node_id = Some(state.local_node_id.clone());

    let mut advertised_endpoints = network::cluster_directory_for(cluster_paths)
        .endpoints()
        .unwrap_or_default();
    if advertised_endpoints.is_empty() {
        advertised_endpoints.extend(
            state
                .members
                .iter()
                .flat_map(|member| member.endpoints.iter().cloned()),
        );
    }
    // Connectivity is observational. If the graph cannot be read, retain the
    // local identity and directory snapshot but leave remote nodes Unknown
    // instead of treating a missing observation as an outage.
    let graph = network::ClusterConnectivityGraph::try_read_for_local(cluster_paths, &state).ok();
    SifsPlacementConnectivitySnapshot {
        local_node_id,
        graph,
        advertised_endpoints,
    }
}

fn enrich_sifs_placement_preview_reachability(
    preview: &mut DfsPlacementPreview,
    connectivity: &SifsPlacementConnectivitySnapshot,
) {
    for node in &mut preview.nodes {
        node.reachability = connectivity.reachability(&node.node_id);
    }
    enrich_sifs_placement_nodes_from_reachability(
        &mut preview.nodes,
        &mut preview.blocking_diagnostics,
    );
    if !preview.blocking_diagnostics.is_empty() {
        preview.impact.complete = false;
    }
}

fn enrich_sifs_placement_nodes_from_reachability(
    nodes: &mut [DfsPlacementNodePreview],
    blocking_diagnostics: &mut Vec<DfsPlacementBlockingDiagnostic>,
) {
    const DESIRED_BECAME_UNREACHABLE: &str =
        "blocked: this desired replica became explicitly unreachable before apply";

    let mut additional_diagnostics = Vec::new();
    for node in nodes
        .iter_mut()
        .filter(|node| node.reachability == DfsPlacementNodeReachability::Unreachable)
    {
        if node.required {
            additional_diagnostics.push(DfsPlacementBlockingDiagnostic::RequiredNodeUnavailable {
                node_id: node.node_id.clone(),
            });
        }
        if node.desired_replica {
            additional_diagnostics.push(DfsPlacementBlockingDiagnostic::DesiredNodeUnavailable {
                node_id: node.node_id.clone(),
            });
            if !node.explanation.contains(DESIRED_BECAME_UNREACHABLE) {
                if !node.explanation.is_empty() {
                    node.explanation.push_str("; ");
                }
                node.explanation.push_str(DESIRED_BECAME_UNREACHABLE);
            }
        }
    }
    extend_unique_sifs_placement_diagnostics(blocking_diagnostics, additional_diagnostics);
}

fn sifs_placement_node_reachability(
    graph: &network::ClusterConnectivityGraph,
    advertised_endpoints: &[sinomo_runtime::core::ClusterEndpointRecord],
    local_node_id: &NodeId,
    target_node_id: &NodeId,
) -> DfsPlacementNodeReachability {
    if target_node_id == local_node_id {
        return DfsPlacementNodeReachability::Local;
    }
    if network::cluster_route_next_hop(graph, local_node_id, target_node_id).is_some() {
        return DfsPlacementNodeReachability::Reachable;
    }

    let mut target_endpoints = advertised_endpoints
        .iter()
        .filter(|endpoint| &endpoint.node_id == target_node_id)
        .peekable();
    if target_endpoints.peek().is_some()
        && target_endpoints.all(|endpoint| {
            matches!(
                graph.state_for_endpoint(endpoint),
                Some(network::ClusterConnectivityState::Unreachable)
            )
        })
    {
        DfsPlacementNodeReachability::Unreachable
    } else {
        DfsPlacementNodeReachability::Unknown
    }
}

#[cfg(test)]
fn merge_sifs_placement_impact(aggregate: &mut DfsPlacementImpact, subtotal: &DfsPlacementImpact) {
    sinomo_runtime::dfs::merge_placement_impact(aggregate, subtotal);
}

fn extend_unique_sifs_placement_diagnostics(
    target: &mut Vec<DfsPlacementBlockingDiagnostic>,
    diagnostics: impl IntoIterator<Item = DfsPlacementBlockingDiagnostic>,
) {
    for diagnostic in diagnostics {
        if !target.contains(&diagnostic) {
            target.push(diagnostic);
        }
    }
}

fn merge_sifs_placement_page_diagnostics(
    preview: &mut DfsPlacementPreview,
    diagnostics: impl IntoIterator<Item = DfsPlacementBlockingDiagnostic>,
) {
    let anchor_path = preview
        .resolved
        .source_path
        .clone()
        .unwrap_or_else(|| preview.resolved.path.clone());
    let anchor_scope = preview
        .resolved
        .source_scope
        .unwrap_or(DfsPlacementScope::SelfOnly);
    merge_sifs_scoped_placement_diagnostics(
        &mut preview.blocking_diagnostics,
        &anchor_path,
        anchor_scope,
        diagnostics,
    );
}

fn merge_sifs_scoped_placement_diagnostics(
    target: &mut Vec<DfsPlacementBlockingDiagnostic>,
    anchor_path: &str,
    anchor_scope: DfsPlacementScope,
    diagnostics: impl IntoIterator<Item = DfsPlacementBlockingDiagnostic>,
) {
    for diagnostic in diagnostics {
        let duplicates_unscoped_anchor = matches!(
            &diagnostic,
            DfsPlacementBlockingDiagnostic::ScopedPolicy {
                path,
                scope,
                diagnostic,
            } if path == anchor_path
                && *scope == anchor_scope
                && target.contains(diagnostic.as_ref())
        );
        if !duplicates_unscoped_anchor && !target.contains(&diagnostic) {
            target.push(diagnostic);
        }
    }
}

fn sifs_placement_blocking_error(diagnostics: &[DfsPlacementBlockingDiagnostic]) -> String {
    let detail = diagnostics
        .iter()
        .map(DfsPlacementBlockingDiagnostic::message)
        .collect::<Vec<_>>()
        .join("; ");
    if detail.is_empty() {
        "cannot apply unsatisfiable SIFS placement policy".to_string()
    } else {
        format!("cannot apply unsatisfiable SIFS placement policy: {detail}")
    }
}

#[cfg(test)]
fn choose_sifs_remote_replica_candidate(
    graph: &network::ClusterConnectivityGraph,
    local_node_id: &NodeId,
    mut content_node_ids: Vec<NodeId>,
    routable_node_ids: &BTreeSet<NodeId>,
) -> Option<NodeId> {
    content_node_ids
        .sort_by_key(|node_id| sifs_replica_candidate_rank(graph, local_node_id, node_id));
    content_node_ids.into_iter().find(|node_id| {
        node_id != local_node_id
            && routable_node_ids.contains(node_id)
            && graph
                .best_healthy_endpoint(local_node_id, node_id)
                .is_some()
    })
}

fn sifs_replica_candidate_rank(
    graph: &network::ClusterConnectivityGraph,
    local_node_id: &NodeId,
    node_id: &NodeId,
) -> (u8, u64, String) {
    if node_id == local_node_id {
        return (0, 0, node_id.to_string());
    }
    if let Some(endpoint) = graph.best_healthy_endpoint(local_node_id, node_id) {
        return (
            1,
            endpoint
                .last_observed_latency_ms
                .map(u64::from)
                .unwrap_or(u64::MAX),
            node_id.to_string(),
        );
    }
    if graph.reachable_targets(local_node_id).contains(node_id) {
        return (2, u64::MAX, node_id.to_string());
    }
    (3, u64::MAX, node_id.to_string())
}

fn block_on_sifs_network_rpc<F, T>(
    rpc_runtime: &SifsRpcRuntime,
    future: F,
) -> Result<T, network::NetworkError>
where
    F: Future<Output = Result<T, network::NetworkError>>,
{
    if let Ok(current) = tokio::runtime::Handle::try_current() {
        if matches!(
            current.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        ) {
            return tokio::task::block_in_place(|| rpc_runtime.runtime.block_on(future));
        }
        return Err(network::NetworkError::Io {
            operation: "materialize SIFS cluster KV response".to_string(),
            detail: "cannot block a current-thread Tokio runtime; use the async transport"
                .to_string(),
        });
    }
    rpc_runtime.runtime.block_on(future)
}

fn block_on_sifs_posix_future<F, T>(
    rpc_runtime: &SifsRpcRuntime,
    future: F,
) -> Result<T, DfsPosixError>
where
    F: Future<Output = Result<T, DfsPosixError>>,
{
    if let Ok(current) = tokio::runtime::Handle::try_current() {
        if matches!(
            current.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        ) {
            return tokio::task::block_in_place(|| rpc_runtime.runtime.block_on(future));
        }
        return Err(DfsError::Network {
            message:
                "SIFS streamed read cannot block a current-thread Tokio runtime; use the async POSIX stream API"
                    .to_string(),
        }
        .into());
    }
    rpc_runtime.runtime.block_on(future)
}

fn request_sifs_daemon_maintenance_refresh(data_dir: &SinomoDataDir, timeout: Duration) -> bool {
    let paths = sinomo_runtime::daemon::DaemonPaths::new(data_dir);
    if !paths.lock.exists() {
        return false;
    }
    let Ok(status) = sinomo_runtime::daemon::read_daemon_status(&paths) else {
        return false;
    };
    sinomo_runtime::daemon::send_daemon_cluster_maintenance_refresh(&status.address, timeout)
        .is_ok()
}

fn sifs_write_options(
    service: &mut NetworkedDfsService<DfsNodeTransport>,
    path: &str,
    replica_candidates: &[NodeId],
) -> Result<DfsWriteOptions, String> {
    let mut candidates = replica_candidates.to_vec();
    if !candidates.contains(service.node_id()) {
        candidates.insert(0, service.node_id().clone());
    }
    let object_policy = service
        .posix_existing_object_policy(path)
        .map_err(|error| error.to_string())?
        .unwrap_or(sinomo_runtime::core::DfsObjectPolicy::ReplicatedEventual);
    let (_, advertisements, policy) = service
        .managed_replication_policy_for_path(path, object_policy, candidates.len())
        .map_err(|error| error.to_string())?;
    let advertised_ids = advertisements
        .into_iter()
        .filter(|candidate| candidate.accepts_content)
        .map(|candidate| candidate.node_id)
        .collect::<BTreeSet<_>>();
    candidates.retain(|node_id| advertised_ids.contains(node_id));
    for required in &policy.required_node_ids {
        if !candidates.contains(required) {
            candidates.push(required.clone());
        }
    }
    let mut options = DfsWriteOptions {
        policy,
        replica_candidates: candidates,
        wait_for_commit: true,
        foreground_replica_repair: false,
    };
    options.foreground_replica_repair = false;
    Ok(options)
}

fn sifs_write_receipt(stat: &DfsStat) -> sinomo_runtime::api::DaemonDfsBrowserWriteReceipt {
    sinomo_runtime::api::DaemonDfsBrowserWriteReceipt {
        object_id: stat.object_id.to_string(),
        version: stat.version.to_string(),
        content_hash: stat.content_hash.clone(),
        size_bytes: stat.size_bytes,
    }
}

fn sifs_conditional_write_error(
    error: DfsPosixError,
) -> sinomo_runtime::api::DaemonDfsBrowserReplaceFileIfVersionOutcome {
    use sinomo_runtime::api::DaemonDfsBrowserReplaceFileIfVersionOutcome as Outcome;

    match error {
        DfsPosixError::Conflict { path, reason } => Outcome::Conflict {
            detail: format!("write conflicted at {path}: {reason}"),
        },
        DfsPosixError::NotFound { path } => Outcome::NotFound {
            detail: format!("not found: {path}"),
        },
        error if sinomo_runtime::dfs::posix_error_outcome_is_unknown(&error) => Outcome::Unknown {
            detail: error.to_string(),
        },
        error => Outcome::Rejected {
            detail: error.to_string(),
        },
    }
}

fn sifs_deferred_publish_write_options(
    service: &mut NetworkedDfsService<DfsNodeTransport>,
    path: &str,
    replica_candidates: &[NodeId],
) -> Result<DfsWriteOptions, String> {
    let mut options = sifs_write_options(service, path, replica_candidates)?;
    options.wait_for_commit = false;
    Ok(options)
}

#[cfg(test)]
fn sifs_write_options_for_candidates(candidates: Vec<NodeId>) -> DfsWriteOptions {
    let mut options = DfsWriteOptions::replicated_eventual(candidates);
    options.foreground_replica_repair = false;
    options
}

#[cfg(test)]
fn sifs_deferred_publish_write_options_for_candidates(candidates: Vec<NodeId>) -> DfsWriteOptions {
    let mut options = sifs_write_options_for_candidates(candidates);
    options.wait_for_commit = false;
    options
}

fn ensure_sifs_parent_directory_for_write(
    service: &mut NetworkedDfsService<DfsNodeTransport>,
    parent: &str,
) -> Result<(), String> {
    match service.posix_stat_distributed(parent) {
        Ok(stat) if stat.kind == DfsObjectKind::Directory => Ok(()),
        Ok(stat) => Err(format!(
            "cannot create SIFS file under {parent}: parent is {:?}",
            stat.kind
        )),
        Err(DfsPosixError::NotFound { .. } | DfsPosixError::MissingParent { .. }) => service
            .posix_mkdir_all(parent)
            .map(|_| ())
            .map_err(|error| format!("cannot create SIFS directory {parent}: {error}")),
        Err(error) => Err(format!("cannot inspect SIFS directory {parent}: {error}")),
    }
}

fn sifs_write_error_needs_parent_create(error: &DfsPosixError) -> bool {
    matches!(error, DfsPosixError::MissingParent { .. })
}

fn sifs_operation_remaining(
    operation_deadline: Option<Instant>,
    operation: &str,
) -> Result<Option<Duration>, String> {
    let Some(deadline) = operation_deadline else {
        return Ok(None);
    };
    deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
        .map(Some)
        .ok_or_else(|| format!("SIFS operation deadline expired during {operation}"))
}


fn sifs_parent_path(path: &str) -> Option<String> {
    let (parent, name) = path.rsplit_once('/')?;
    if name.is_empty() {
        return None;
    }
    Some(if parent.is_empty() {
        "/".to_string()
    } else {
        parent.to_string()
    })
}

fn sifs_entry_kind(kind: &DfsObjectKind) -> FileManagerEntryKind {
    match kind {
        DfsObjectKind::Directory => FileManagerEntryKind::Directory,
        DfsObjectKind::File | DfsObjectKind::Artifact => FileManagerEntryKind::File,
        DfsObjectKind::Symlink => FileManagerEntryKind::Symlink,
        DfsObjectKind::Hardlink | DfsObjectKind::Mount | DfsObjectKind::Tombstone => {
            FileManagerEntryKind::Other
        }
    }
}

fn normalize_sifs_path(path: &str) -> Result<String, String> {
    let path = path.trim();
    let path = if path.is_empty() {
        "/".to_string()
    } else if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    };
    if path.bytes().any(|byte| byte == 0) {
        return Err(format!("invalid SIFS path: {path}"));
    }
    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            value => parts.push(value),
        }
    }
    if parts.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(format!("/{}", parts.join("/")))
    }
}

fn parent_sifs_path(path: &str) -> Option<String> {
    let path = normalize_sifs_path(path).ok()?;
    if path == "/" {
        return None;
    }
    let (parent, _) = path.rsplit_once('/')?;
    Some(if parent.is_empty() {
        "/".to_string()
    } else {
        parent.to_string()
    })
}

#[cfg(test)]
mod tests {
    mod cold_open_contract;
    mod native_owner_fixtures;
    use native_owner_fixtures::*;
    use super::*;
    use sinomo_runtime::api::{
        DAEMON_DFS_BROWSER_CREATE_DIR_ALL_ROUTE, DAEMON_DFS_BROWSER_DELETE_ROUTE,
        DAEMON_DFS_BROWSER_READ_FILE_ROUTE, DAEMON_DFS_BROWSER_RENAME_ROUTE,
        DAEMON_DFS_BROWSER_STATUS_ROUTE, DAEMON_DFS_BROWSER_WRITE_FILE_ROUTE,
        DaemonDfsBrowserCreateDirAllRequest, DaemonDfsBrowserCreateDirAllResponse,
        DaemonDfsBrowserDeleteRequest, DaemonDfsBrowserDeleteResponse,
        DaemonDfsBrowserReadFileRequest, DaemonDfsBrowserReadFileResponse,
        DaemonDfsBrowserRenameRequest, DaemonDfsBrowserRenameResponse,
        DaemonDfsBrowserStatusResponse, DaemonDfsBrowserWriteFileRequest,
        DaemonDfsBrowserWriteFileResponse,
    };

    fn resident_test_browser(
        data_dir: &SinomoDataDir,
        node_id: NodeId,
        calls: Arc<Mutex<Vec<String>>>,
        bytes: Arc<Mutex<Vec<u8>>>,
        reject_write: bool,
    ) -> crate::app_api::RemoteSifsBrowser {
        let runtime = SifsRpcRuntime::new().unwrap();
        crate::app_api::RemoteSifsBrowser::for_main_owner(
            data_dir.clone(),
            "127.0.0.1:1".into(),
            node_id.clone(),
            runtime.runtime.handle(),
        )
        .with_test_rpc(Arc::new(move |request, timeout| {
            assert!(!timeout.is_zero());
            calls.lock().unwrap().push(request.route.clone());
            match request.route.as_str() {
                DAEMON_DFS_BROWSER_STATUS_ROUTE => network::ObjectRpcResponse::encode_body(
                    &request.route,
                    &DaemonDfsBrowserStatusResponse {
                        node_id: node_id.to_string(),
                        health: None,
                        health_error: None,
                    },
                )
                .map_err(Into::into),
                DAEMON_DFS_BROWSER_WRITE_FILE_ROUTE if reject_write => {
                    // This caller supplied an operation deadline. Its remaining
                    // transport budget must also reach the executing browser.
                    let budgeted = sinomo_runtime::dfs::with_dfs_request_budget(request.clone(), timeout);
                    assert_eq!(request.metadata, budgeted.metadata);
                    Err(sinomo_runtime::api::DaemonApiError::NetworkDelivery {
                        detail: "successful response was lost".into(),
                        delivery_state: network::NetworkDeliveryState::PossiblyApplied,
                    })
                }
                DAEMON_DFS_BROWSER_WRITE_FILE_ROUTE => {
                    let write: DaemonDfsBrowserWriteFileRequest = request.decode_body().unwrap();
                    assert_eq!(write.path, "/services/owned.txt");
                    *bytes.lock().unwrap() = write.bytes;
                    network::ObjectRpcResponse::encode_body(
                        &request.route,
                        &DaemonDfsBrowserWriteFileResponse,
                    )
                    .map_err(Into::into)
                }
                DAEMON_DFS_BROWSER_READ_FILE_ROUTE
                | sinomo_runtime::api::DAEMON_DFS_BROWSER_READ_FILE_ROUTE => {
                    let read: DaemonDfsBrowserReadFileRequest = request.decode_body().unwrap();
                    assert_eq!(read.path, "/services/owned.txt");
                    network::ObjectRpcResponse::encode_body(
                        &request.route,
                        &DaemonDfsBrowserReadFileResponse::found(bytes.lock().unwrap().clone()),
                    )
                    .map_err(Into::into)
                }
                DAEMON_DFS_BROWSER_CREATE_DIR_ALL_ROUTE => {
                    let mkdir: DaemonDfsBrowserCreateDirAllRequest = request.decode_body().unwrap();
                    assert_eq!(mkdir.path, "/services/dir");
                    network::ObjectRpcResponse::encode_body(
                        &request.route,
                        &DaemonDfsBrowserCreateDirAllResponse,
                    )
                    .map_err(Into::into)
                }
                sinomo_runtime::api::DAEMON_DFS_BROWSER_READ_OBJECT_VERSION_ROUTE => {
                    let read: sinomo_runtime::api::DaemonDfsBrowserReadObjectVersionRequest =
                        request.decode_body().unwrap();
                    assert_eq!(
                        read.object_id,
                        sinomo_runtime::dfs::DfsObjectId::from_legacy_named(
                            "resident-retained-object"
                        )
                        .unwrap()
                        .to_string()
                    );
                    assert_eq!(
                        read.version,
                        sinomo_runtime::dfs::DfsVersion::from_legacy_named(
                            "resident-retained-version"
                        )
                        .unwrap()
                        .to_string()
                    );
                    assert_eq!(
                        read.content_hash,
                        format!("blake3:{}", blake3::hash(b"old bytes").to_hex())
                    );
                    assert_eq!(read.size_bytes, Some(9));
                    network::ObjectRpcResponse::encode_body(
                        &request.route,
                        &sinomo_runtime::api::DaemonDfsBrowserReadObjectVersionResponse {
                            bytes: b"old bytes".to_vec(),
                        },
                    )
                    .map_err(Into::into)
                }
                DAEMON_DFS_BROWSER_RENAME_ROUTE => {
                    let rename: DaemonDfsBrowserRenameRequest = request.decode_body().unwrap();
                    assert_eq!(
                        (rename.from.as_str(), rename.to.as_str()),
                        ("/services/owned.txt", "/services/renamed.txt")
                    );
                    network::ObjectRpcResponse::encode_body(
                        &request.route,
                        &DaemonDfsBrowserRenameResponse,
                    )
                    .map_err(Into::into)
                }
                DAEMON_DFS_BROWSER_DELETE_ROUTE => {
                    let delete: DaemonDfsBrowserDeleteRequest = request.decode_body().unwrap();
                    assert_eq!(delete.path, "/services/renamed.txt");
                    assert!(!delete.directory);
                    network::ObjectRpcResponse::encode_body(
                        &request.route,
                        &DaemonDfsBrowserDeleteResponse,
                    )
                    .map_err(Into::into)
                }
                route => panic!("unexpected resident request {route}"),
            }
        }))
    }

    fn resident_contract_backend(
        data_dir: &SinomoDataDir,
        respond: impl Fn(
            network::ObjectRpcRequest,
        )
            -> Result<network::ObjectRpcResponse, sinomo_runtime::api::DaemonApiError>
        + Send
        + Sync
        + 'static,
    ) -> SifsFileManagerBackend {
        seed_observation_cluster(data_dir);
        let state = cluster::read_cluster_state_without_kv(&ClusterPaths::new(data_dir)).unwrap();
        let node_id = state.local_node_id;
        let runtime = SifsRpcRuntime::new().unwrap();
        let response_node = node_id.clone();
        let client = crate::app_api::RemoteSifsBrowser::for_main_owner(
            data_dir.clone(),
            "127.0.0.1:1".into(),
            node_id.clone(),
            runtime.runtime.handle(),
        )
        .with_test_rpc(Arc::new(move |request, _| {
            if request.route == DAEMON_DFS_BROWSER_STATUS_ROUTE {
                return network::ObjectRpcResponse::encode_body(
                    &request.route,
                    &DaemonDfsBrowserStatusResponse {
                        node_id: response_node.to_string(),
                        health: None,
                        health_error: None,
                    },
                )
                .map_err(Into::into);
            }
            respond(request)
        }));
        SifsFileManagerBackend::from_resident_owner(data_dir, runtime, true, None, client, node_id)
            .unwrap()
    }

    fn resident_namespace_stat(
        path: &str,
        kind: sinomo_runtime::dfs::DfsObjectKind,
    ) -> sinomo_runtime::api::DaemonDfsBrowserStatResponse {
        sinomo_runtime::api::DaemonDfsBrowserStatResponse {
            file_system_id: sinomo_runtime::dfs::DfsFileSystemId::from_legacy_named(
                "resident-contract-fs",
            )
            .unwrap()
            .to_string(),
            object_id: sinomo_runtime::dfs::DfsObjectId::from_legacy_named(
                "resident-contract-object",
            )
            .unwrap()
            .to_string(),
            version: sinomo_runtime::dfs::DfsVersion::from_legacy_named(
                "resident-contract-version",
            )
            .unwrap()
            .to_string(),
            path: path.into(),
            kind,
            content_hash: None,
            size_bytes: None,
            link_count: 1,
            mode: 0o755,
            uid: 0,
            gid: 0,
            accessed_at_unix_nanos: 0,
            modified_at_unix_nanos: 0,
            created_at_unix_nanos: 0,
            changed_at_unix_nanos: 0,
            policy: sinomo_runtime::core::DfsObjectPolicy::ReplicatedEventual,
            current_locations: Vec::new(),
            local_pins: Vec::new(),
            health: None,
            metadata_shard: None,
            placement: None,
        }
    }

    #[test]
    fn resident_stat_decodes_typed_namespace_absence() {
        let root = temp_sifs_data_dir("resident-stat-typed-missing");
        let data_dir = SinomoDataDir::new(root.path());
        let backend = resident_contract_backend(&data_dir, |request| {
            assert_eq!(
                request.route,
                sinomo_runtime::api::DAEMON_DFS_BROWSER_STAT_ROUTE
            );
            let stat: sinomo_runtime::api::DaemonDfsBrowserStatRequest =
                request.decode_body().unwrap();
            assert_eq!(stat.path, "/services/missing");
            network::ObjectRpcResponse::encode_body(
                &request.route,
                &sinomo_runtime::api::DaemonDfsBrowserStatOutcomeResponse::not_found(stat.path),
            )
            .map_err(Into::into)
        });
        let error = backend.dfs_stat("services/missing").unwrap_err();
        assert!(error.starts_with("SIFS path not found:"), "{error}");
        assert!(backend.service.get().is_none());
    }

    #[test]
    fn resident_list_if_exists_distinguishes_namespace_absence_from_dangling_links() {
        use sinomo_runtime::api::{
            DAEMON_DFS_BROWSER_LIST_ROUTE, DAEMON_DFS_BROWSER_NAMESPACE_LSTAT_ROUTE,
            DaemonDfsBrowserListRequest, DaemonDfsBrowserListResponse,
            DaemonDfsBrowserStatOutcomeResponse, DaemonDfsBrowserStatRequest,
        };
        let root = temp_sifs_data_dir("resident-list-typed-absence");
        let data_dir = SinomoDataDir::new(root.path());
        let list_paths = Arc::new(Mutex::new(Vec::new()));
        let observed = list_paths.clone();
        let routes = Arc::new(Mutex::new(Vec::new()));
        let calls = routes.clone();
        let backend =
            resident_contract_backend(&data_dir, move |request| match request.route.as_str() {
                DAEMON_DFS_BROWSER_NAMESPACE_LSTAT_ROUTE => {
                    let stat: DaemonDfsBrowserStatRequest = request.decode_body().unwrap();
                    assert_eq!(stat.max_staleness_millis, 0);
                    calls.lock().unwrap().push("lstat");
                    let response = match stat.path.as_str() {
                        "/services/missing" => {
                            DaemonDfsBrowserStatOutcomeResponse::not_found(stat.path)
                        }
                        "/services/dangling" => {
                            DaemonDfsBrowserStatOutcomeResponse::found(resident_namespace_stat(
                                &stat.path,
                                sinomo_runtime::dfs::DfsObjectKind::Symlink,
                            ))
                        }
                        "/services/dir" => {
                            DaemonDfsBrowserStatOutcomeResponse::found(resident_namespace_stat(
                                &stat.path,
                                sinomo_runtime::dfs::DfsObjectKind::Directory,
                            ))
                        }
                        "/services/unsupported" => {
                            return Err(sinomo_runtime::api::DaemonApiError::UnknownRoute {
                                route: request.route,
                            });
                        }
                        path => panic!("unexpected namespace path {path}"),
                    };
                    network::ObjectRpcResponse::encode_body(&request.route, &response)
                        .map_err(Into::into)
                }
                DAEMON_DFS_BROWSER_LIST_ROUTE => {
                    let list: DaemonDfsBrowserListRequest = request.decode_body().unwrap();
                    assert!(!list.missing_is_empty);
                    observed.lock().unwrap().push(list.path.clone());
                    calls
                        .lock()
                        .unwrap()
                        .push(match (list.shallow, list.limit) {
                            (true, None) => "shallow",
                            (false, None) => "list",
                            (false, Some(0)) => "count",
                            other => panic!("unexpected list options {other:?}"),
                        });
                    if matches!(
                        list.path.as_str(),
                        "/services/dangling" | "/services/missing"
                    ) {
                        return Err(sinomo_runtime::api::DaemonApiError::RemoteService {
                            route: request.route,
                            detail: "SIFS path not found: /services/target".into(),
                        });
                    }
                    assert_eq!(list.path, "/services/dir");
                    network::ObjectRpcResponse::encode_body(
                        &request.route,
                        &DaemonDfsBrowserListResponse {
                            node_id: "resident-test-owner".into(),
                            entries: Vec::new(),
                            total_count: if list.limit == Some(0) { 73 } else { 0 },
                            offset: 0,
                            limit: list.limit,
                        },
                    )
                    .map_err(Into::into)
                }
                route => panic!("unexpected resident route {route}"),
            });
        assert!(backend.service.get().is_none());
        assert!(backend.list_dir("/services/dir").unwrap().is_empty());
        assert!(
            backend
                .list_dir_shallow("/services/dir")
                .unwrap()
                .is_empty()
        );
        assert_eq!(backend.directory_entry_count("/services/dir").unwrap(), 73);
        assert_eq!(*routes.lock().unwrap(), ["list", "shallow", "count"]);
        routes.lock().unwrap().clear();
        let missing = backend.list_dir("/services/missing").unwrap_err();
        assert_eq!(missing, "SIFS path not found: /services/missing");
        let dangling = backend.list_dir("/services/dangling").unwrap_err();
        assert!(
            dangling.starts_with("SIFS read failed at /services/dangling:"),
            "{dangling}"
        );
        assert!(dangling.contains("/services/target"));
        assert_eq!(*routes.lock().unwrap(), ["list", "lstat", "list", "lstat"]);
        routes.lock().unwrap().clear();
        list_paths.lock().unwrap().clear();

        let browser = crate::app_api::SifsBrowser::from_test_local_backend(backend);
        assert!(
            browser
                .list_if_exists("/services/missing")
                .unwrap()
                .is_empty()
        );
        let dangling = browser.list_if_exists("/services/dangling").unwrap_err();
        assert!(!dangling.starts_with("SIFS path not found:"), "{dangling}");
        assert!(dangling.contains("/services/target"));
        assert!(browser.list_if_exists("/services/dir").unwrap().is_empty());
        assert!(browser.list_if_exists("/services/unsupported").is_err());
        assert_eq!(
            *routes.lock().unwrap(),
            ["lstat", "lstat", "list", "lstat", "list", "lstat"]
        );
        assert_eq!(
            *list_paths.lock().unwrap(),
            ["/services/dangling", "/services/dir"]
        );
    }

    #[test]
    fn resident_batch_reads_partition_invalid_paths_and_preserve_slot_order() {
        use sinomo_runtime::api::{
            DAEMON_DFS_BROWSER_READ_FILES_ROUTE, DaemonDfsBrowserFileRead,
            DaemonDfsBrowserReadFilesRequest, DaemonDfsBrowserReadFilesResponse,
        };
        let root = temp_sifs_data_dir("resident-batch-invalid-paths");
        let data_dir = SinomoDataDir::new(root.path());
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = calls.clone();
        let backend = resident_contract_backend(&data_dir, move |request| {
            assert_eq!(request.route, DAEMON_DFS_BROWSER_READ_FILES_ROUTE);
            observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let read: DaemonDfsBrowserReadFilesRequest = request.decode_body().unwrap();
            assert_eq!(
                read.paths,
                ["/services/a", "/services/missing", "/services/a"]
            );
            network::ObjectRpcResponse::encode_body(
                &request.route,
                &DaemonDfsBrowserReadFilesResponse {
                    files: vec![
                        DaemonDfsBrowserFileRead::found("/services/a", b"a".to_vec()),
                        DaemonDfsBrowserFileRead::not_found("/services/missing"),
                        DaemonDfsBrowserFileRead::found("/services/a", b"a".to_vec()),
                    ],
                },
            )
            .map_err(Into::into)
        });
        let results = backend.read_files(&[
            "services/a".into(),
            "bad\0path".into(),
            "/services/missing".into(),
            "/services/a".into(),
        ]);
        assert_eq!(results.len(), 4);
        assert_eq!(results[0].as_ref().unwrap(), b"a");
        assert!(
            results[1]
                .as_ref()
                .unwrap_err()
                .starts_with("invalid SIFS path:")
        );
        assert!(
            results[2]
                .as_ref()
                .unwrap_err()
                .starts_with("SIFS path not found:")
        );
        assert_eq!(results[3].as_ref().unwrap(), b"a");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(backend.service.get().is_none());
    }

    #[test]
    fn resident_busy_read_keeps_the_original_deadline_without_a_late_rpc() {
        const BUSY: &str = "DFS browser service is busy after waiting 100ms; retry the read";
        let root = temp_sifs_data_dir("resident-busy-short-deadline");
        let data_dir = SinomoDataDir::new(root.path());
        let runtime = SifsRpcRuntime::new().unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = calls.clone();
        let client = crate::app_api::RemoteSifsBrowser::for_main_owner(
            data_dir,
            "127.0.0.1:1".into(),
            NodeId::from_legacy_named("resident-deadline-owner").unwrap(),
            runtime.runtime.handle(),
        );
        let deadline = Instant::now() + Duration::from_millis(100);
        let client = client
            .with_operation_deadline(Some(deadline))
            .with_test_rpc(Arc::new(move |_, _| {
                observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                std::thread::sleep(
                    deadline.saturating_duration_since(Instant::now()) + Duration::from_millis(1),
                );
                Err(sinomo_runtime::api::DaemonApiError::Network {
                    address: "127.0.0.1:1".into(),
                    detail: BUSY.into(),
                })
            }));
        let error = client
            .read_rpc::<_, DaemonDfsBrowserStatusResponse>(DAEMON_DFS_BROWSER_STATUS_ROUTE, &())
            .unwrap_err();
        assert!(error.contains(BUSY), "{error}");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn clustered_file_manager_ordinary_operations_keep_metadata_with_the_resident_owner() {
        let root = temp_sifs_data_dir("resident-file-manager-cold-client");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&ClusterPaths::new(&data_dir)).unwrap();
        // Opening this local metadata generation would fail. Ordinary client
        // operations must never touch it, even after a mutation and publish.
        let sentinel = default_dfs_metadata_shards_root(&data_dir)
            .join("root/records/tables/materialized.slog");
        std::fs::create_dir_all(sentinel.parent().unwrap()).unwrap();
        std::fs::write(&sentinel, b"invalid local metadata sentinel").unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let client = resident_test_browser(
            &data_dir,
            state.local_node_id.clone(),
            calls.clone(),
            bytes,
            false,
        );
        let backend = SifsFileManagerBackend::from_resident_owner(
            &data_dir,
            SifsRpcRuntime::new().unwrap(),
            true,
            None,
            client,
            state.local_node_id,
        )
        .unwrap();
        assert!(backend.service.get().is_none());
        backend
            .write_file_with_deadline(
                "/services/owned.txt",
                b"resident bytes",
                Instant::now() + Duration::from_secs(60),
            )
            .unwrap();
        assert_eq!(
            backend.read_file("/services/owned.txt").unwrap(),
            b"resident bytes"
        );
        assert_eq!(
            backend
                .read_object_version(
                    &sinomo_runtime::dfs::DfsObjectId::from_legacy_named(
                        "resident-retained-object"
                    )
                    .unwrap()
                    .to_string(),
                    &sinomo_runtime::dfs::DfsVersion::from_legacy_named(
                        "resident-retained-version"
                    )
                    .unwrap()
                    .to_string(),
                    &format!("blake3:{}", blake3::hash(b"old bytes").to_hex()),
                    9,
                )
                .unwrap(),
            b"old bytes"
        );
        backend.create_dir_all("/services/dir").unwrap();
        backend
            .rename_with_deadline(
                "/services/owned.txt",
                "/services/renamed.txt",
                Instant::now() + Duration::from_secs(60),
            )
            .unwrap();
        backend
            .delete_file_with_deadline(
                "/services/renamed.txt",
                Instant::now() + Duration::from_secs(60),
            )
            .unwrap();
        backend.publish_metadata_after_mutation().unwrap();
        assert!(backend.service.get().is_none());
        assert_eq!(
            std::fs::read(sentinel).unwrap(),
            b"invalid local metadata sentinel"
        );
        assert_eq!(
            *calls.lock().unwrap(),
            [
                DAEMON_DFS_BROWSER_STATUS_ROUTE,
                DAEMON_DFS_BROWSER_WRITE_FILE_ROUTE,
                sinomo_runtime::api::DAEMON_DFS_BROWSER_READ_FILE_ROUTE,
                sinomo_runtime::api::DAEMON_DFS_BROWSER_READ_OBJECT_VERSION_ROUTE,
                DAEMON_DFS_BROWSER_CREATE_DIR_ALL_ROUTE,
                DAEMON_DFS_BROWSER_RENAME_ROUTE,
                DAEMON_DFS_BROWSER_DELETE_ROUTE
            ]
        );
    }

    #[test]
    fn clustered_file_manager_ambiguous_write_never_retries_or_opens_a_local_owner() {
        let root = temp_sifs_data_dir("resident-file-manager-ambiguous");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&ClusterPaths::new(&data_dir)).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let client = resident_test_browser(
            &data_dir,
            state.local_node_id.clone(),
            calls.clone(),
            Arc::new(Mutex::new(Vec::new())),
            true,
        );
        let backend = SifsFileManagerBackend::from_resident_owner(
            &data_dir,
            SifsRpcRuntime::new().unwrap(),
            true,
            None,
            client,
            state.local_node_id,
        )
        .unwrap();
        let error = backend
            .write_file_with_deadline(
                "/services/owned.txt",
                b"value",
                Instant::now() + Duration::from_secs(60),
            )
            .unwrap_err();
        assert!(error.contains("PossiblyApplied"), "{error}");
        assert_eq!(
            *calls.lock().unwrap(),
            [
                DAEMON_DFS_BROWSER_STATUS_ROUTE,
                DAEMON_DFS_BROWSER_WRITE_FILE_ROUTE
            ]
        );
        assert!(backend.service.get().is_none());
    }

    #[test]
    fn stable_namespace_preflight_reuses_the_fallback_without_renaming_or_retaining_deadlines() {
        let root = temp_sifs_data_dir("stable-namespace-preflight-cache");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let mut backend = SifsFileManagerBackend::open(&data_dir).unwrap();
        let from = "/services/stable-preflight-source.txt";
        let to = "/services/stable-preflight-target.txt";
        backend.write_file(from, b"stable original").unwrap();
        let before = actual_stat(&_native_data_dir, from).unwrap();
        assert!(
            backend.service.get().is_none(),
            "ordinary Main write is metadata-less at the caller"
        );
        assert!(backend.service.get().is_none());
        let deadline = Instant::now() + Duration::from_secs(30);
        backend
            .prepare_stable_namespace_mutation_until(deadline)
            .unwrap();
        let first = std::ptr::from_ref(backend.service.get().unwrap());
        {
            // The preflight returned without retaining the service guard or its transport deadline.
            let mut service = backend.service.get().unwrap().try_lock().unwrap();
            let previous = service.set_transport_operation_deadline(Some(deadline));
            assert_eq!(previous, None);
            service.set_transport_operation_deadline(previous);
        }
        let after = actual_stat(&_native_data_dir, from).unwrap();
        assert_eq!(after.object_id, before.object_id);
        assert_eq!(after.version, before.version);
        assert_eq!(after.modified_at_unix_nanos, before.modified_at_unix_nanos);
        assert!(matches!(
            actual_stat(&_native_data_dir, to),
            Err(DfsPosixError::NotFound { .. })
        ));
        backend
            .prepare_stable_namespace_mutation_until(deadline)
            .unwrap();
        assert_eq!(std::ptr::from_ref(backend.service.get().unwrap()), first);
        let expired = Instant::now() - Duration::from_millis(1);
        let error = backend
            .rename_with_operation_id_and_deadline(
                from,
                to,
                "stable-preflight-expired-rename",
                expired,
            )
            .unwrap_err();
        assert!(error.contains("deadline"), "{error}");
        assert_eq!(backend.read_file(from).unwrap(), b"stable original");
        assert!(backend.stat(to).is_err());
    }

    #[test]
    fn expired_stable_namespace_preflight_does_not_initialize_or_submit_a_mutation() {
        let root = temp_sifs_data_dir("stable-namespace-preflight-expired");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let mut backend = SifsFileManagerBackend::open(&data_dir).unwrap();
        backend
            .write_file("/services/preflight-expired-source.txt", b"original")
            .unwrap();
        assert!(
            backend.service.get().is_none(),
            "ordinary Main write must not initialize the fallback"
        );
        let error = backend
            .prepare_stable_namespace_mutation_until(Instant::now() - Duration::from_millis(1))
            .unwrap_err();
        assert!(error.contains("deadline"), "{error}");
        assert!(backend.service.get().is_none());
        assert_eq!(
            backend
                .read_file("/services/preflight-expired-source.txt")
                .unwrap(),
            b"original"
        );
    }

    #[test]
    fn resident_file_manager_read_only_and_expired_deadlines_fail_before_sending_mutations() {
        let root = temp_sifs_data_dir("resident-file-manager-write-guards");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&ClusterPaths::new(&data_dir)).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let client = resident_test_browser(
            &data_dir,
            state.local_node_id.clone(),
            calls.clone(),
            Arc::new(Mutex::new(Vec::new())),
            false,
        );
        let backend = SifsFileManagerBackend::from_resident_owner(
            &data_dir,
            SifsRpcRuntime::new().unwrap(),
            false,
            None,
            client.clone(),
            state.local_node_id.clone(),
        )
        .unwrap();
        assert!(
            backend
                .write_file("/services/owned.txt", b"value")
                .unwrap_err()
                .contains("read-only")
        );
        let writable = SifsFileManagerBackend::from_resident_owner(
            &data_dir,
            SifsRpcRuntime::new().unwrap(),
            true,
            None,
            client,
            state.local_node_id,
        )
        .unwrap();
        let error = writable
            .write_file_with_deadline("/services/owned.txt", b"value", Instant::now())
            .unwrap_err();
        assert!(error.contains("deadline"), "{error}");
        assert_eq!(
            *calls.lock().unwrap(),
            [
                DAEMON_DFS_BROWSER_STATUS_ROUTE,
                DAEMON_DFS_BROWSER_STATUS_ROUTE
            ]
        );
        assert!(backend.service.get().is_none());
        assert!(writable.service.get().is_none());
    }

    #[test]
    fn resident_file_manager_rejects_an_unavailable_or_foreign_owner_without_local_fallback() {
        let root = temp_sifs_data_dir("resident-file-manager-owner-contract");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&ClusterPaths::new(&data_dir)).unwrap();
        let sentinel = default_dfs_metadata_shards_root(&data_dir)
            .join("root/records/tables/materialized.slog");
        std::fs::create_dir_all(sentinel.parent().unwrap()).unwrap();
        std::fs::write(&sentinel, b"invalid local metadata sentinel").unwrap();
        for unavailable in [false, true] {
            let client = crate::app_api::RemoteSifsBrowser::for_main_owner(
                data_dir.clone(),
                "127.0.0.1:1".into(),
                state.local_node_id.clone(),
                SifsRpcRuntime::new().unwrap().runtime.handle(),
            )
            .with_test_rpc(Arc::new(move |request, _| {
                assert_eq!(request.route, DAEMON_DFS_BROWSER_STATUS_ROUTE);
                if unavailable {
                    return Err(sinomo_runtime::api::DaemonApiError::UnknownRoute {
                        route: request.route,
                    });
                }
                network::ObjectRpcResponse::encode_body(
                    &request.route,
                    &DaemonDfsBrowserStatusResponse {
                        node_id: NodeId::from_legacy_named("another-resident-owner")
                            .unwrap()
                            .to_string(),
                        health: None,
                        health_error: None,
                    },
                )
                .map_err(Into::into)
            }));
            let error = SifsFileManagerBackend::from_resident_owner(
                &data_dir,
                SifsRpcRuntime::new().unwrap(),
                true,
                None,
                client,
                state.local_node_id.clone(),
            )
            .unwrap_err();
            assert!(
                if unavailable {
                    error.contains("unknown object rpc route")
                } else {
                    error.contains("another node identity")
                },
                "{error}"
            );
            assert_eq!(
                std::fs::read(&sentinel).unwrap(),
                b"invalid local metadata sentinel"
            );
        }
    }

    #[test]
    fn file_manager_deferred_publication_keeps_the_local_contract_with_a_resident_client() {
        let root = temp_sifs_data_dir("resident-file-manager-deferred-publication");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let mut backend = SifsFileManagerBackend::open(&data_dir).unwrap();
        let node_id = backend.lock_service().unwrap().node_id().clone();
        let calls = Arc::new(Mutex::new(Vec::new()));
        // A resident client and a local engine can coexist after a specialized
        // operation. A deferred publication request must still use that engine,
        // rather than the browser API whose response includes publication.
        backend.resident = Some(resident_test_browser(
            &data_dir,
            node_id,
            calls.clone(),
            Arc::new(Mutex::new(Vec::new())),
            false,
        ));
        backend
            .write_file_with_options(
                "/services/deferred.txt",
                b"deferred bytes",
                false,
                false,
                SifsWriteParentPolicy::MaterializeMissing,
                None,
            )
            .unwrap();
        assert!(calls.lock().unwrap().is_empty());
        match backend
            .lock_service()
            .unwrap()
            .posix_read_file_distributed_outcome("/services/deferred.txt")
            .unwrap()
        {
            DfsPosixDistributedFileReadOutcome::Found { bytes } => {
                assert_eq!(bytes, b"deferred bytes")
            }
            outcome => panic!("deferred local write was not readable: {outcome:?}"),
        }
    }
    use crate::file_manager::FileManagerState;
    use sinomo_runtime::dfs::DfsMetadataBackend as _;
    use std::fs;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    #[derive(Clone, Debug)]
    struct CanonicalPeerTransport {
        response: network::ObjectRpcResponse,
        attachment: Vec<u8>,
    }

    impl CanonicalPeerTransport {
        fn rpc_result(&self) -> network::ObjectRpcResult {
            network::ObjectRpcResult::new(
                self.response.clone(),
                network::ObjectRpcIncomingBody::bytes(self.attachment.clone()),
            )
        }
    }

    impl DfsPeerTransport for CanonicalPeerTransport {
        fn call_object_rpc(
            &self,
            _target_node_id: &NodeId,
            _call: network::ObjectRpcCall,
            _options: DfsObjectRpcSendOptions,
        ) -> Result<network::ObjectRpcResult, DfsPeerTransportError> {
            Ok(self.rpc_result())
        }
    }

    impl AsyncDfsPeerTransport for CanonicalPeerTransport {
        fn call_object_rpc_async<'a>(
            &'a self,
            _target_node_id: &'a NodeId,
            _call: network::ObjectRpcCall,
            _options: DfsObjectRpcSendOptions,
        ) -> DfsPeerTransportFuture<'a, Result<network::ObjectRpcResult, DfsPeerTransportError>>
        {
            let result = self.rpc_result();
            Box::pin(async move { Ok(result) })
        }
    }

    #[derive(Debug)]
    struct RecordingSifsKvDaemonTransport {
        exact_receipt: bool,
        local_node_id: NodeId,
        initial_revision: KvRevision,
        routes: Mutex<Vec<String>>,
        committed: AtomicBool,
        commit_after_next_entry_response: AtomicBool,
        fail_authoritative_entry_key_once: Mutex<Option<String>>,
        wrong_authoritative_entry_key_once: AtomicBool,
        out_of_prefix_authoritative_entry_once: AtomicBool,
        unknown_exact_set_route_once: AtomicBool,
        fail_exact_set_route_once: AtomicBool,
        exact_set_keys: Mutex<Vec<String>>,
        /// The seeded filesystem scope the daemon model publishes.
        configuration_entries: Vec<sinomo_runtime::kv::KvEntry>,
        unknown_configuration_route: AtomicBool,
    }

    impl RecordingSifsKvDaemonTransport {
        fn new(data_dir: &SinomoDataDir, local_node_id: NodeId) -> Self {
            // This transport is a DATA model of the response sequence. Start at
            // the actual native fixture's published floor, rather than assuming
            // how many commits current formation/genesis required.
            let seeded = read_sifs_materialized_cluster_kv_snapshot(&ClusterPaths::new(data_dir))
                .expect("read actual seeded catalog revision")
                .expect("actual fixture published its catalog");
            let initial_revision = seeded.revision;
            let configuration_entries = seeded
                .entries
                .iter()
                .filter(|entry| entry.key.starts_with("/dfs/filesystems/"))
                .cloned()
                .collect();
            Self {
                exact_receipt: false,
                local_node_id,
                initial_revision,
                routes: Mutex::new(Vec::new()),
                committed: AtomicBool::new(false),
                commit_after_next_entry_response: AtomicBool::new(false),
                fail_authoritative_entry_key_once: Mutex::new(None),
                wrong_authoritative_entry_key_once: AtomicBool::new(false),
                out_of_prefix_authoritative_entry_once: AtomicBool::new(false),
                unknown_exact_set_route_once: AtomicBool::new(false),
                fail_exact_set_route_once: AtomicBool::new(false),
                exact_set_keys: Mutex::new(Vec::new()),
                configuration_entries,
                unknown_configuration_route: AtomicBool::new(false),
            }
        }

        fn revision(&self, committed: bool) -> KvRevision {
            KvRevision(self.initial_revision.0.checked_add(u64::from(committed))
                .expect("model transition revision fits"))
        }

        fn authority(revision: KvRevision) -> sinomo_runtime::kv::KvAuthorityProof {
            sinomo_runtime::kv::KvAuthorityProof {
                term: 3,
                commit_index: revision.0.saturating_add(10),
                revision,
                basis: sinomo_runtime::kv::KvAuthorityBasis::CurrentTermQuorum {
                    voter_acks: 2,
                    required_quorum: 2,
                },
            }
        }

        fn routes(&self) -> Vec<String> {
            self.routes.lock().expect("recorded routes").clone()
        }

        fn commit_after_next_entry_response(&self) {
            self.commit_after_next_entry_response
                .store(true, Ordering::SeqCst);
        }

        fn return_wrong_authoritative_entry_key_once(&self) {
            self.wrong_authoritative_entry_key_once
                .store(true, Ordering::SeqCst);
        }

        fn return_out_of_prefix_authoritative_entry_once(&self) {
            self.out_of_prefix_authoritative_entry_once
                .store(true, Ordering::SeqCst);
        }

        fn return_unknown_exact_set_route_once(&self) {
            self.unknown_exact_set_route_once
                .store(true, Ordering::SeqCst);
        }

        fn fail_exact_set_route_once(&self) {
            self.fail_exact_set_route_once.store(true, Ordering::SeqCst);
        }

    }

    impl DfsPeerTransport for RecordingSifsKvDaemonTransport {
        fn call_object_rpc(
            &self,
            target_node_id: &NodeId,
            call: network::ObjectRpcCall,
            _options: DfsObjectRpcSendOptions,
        ) -> Result<network::ObjectRpcResult, DfsPeerTransportError> {
            assert_eq!(target_node_id, &self.local_node_id);
            let route = call.request.route.clone();
            self.routes
                .lock()
                .expect("record route")
                .push(route.clone());
            if route == sinomo_runtime::dfs::DFS_CONFIGURATION_SNAPSHOT_ROUTE {
                if self.unknown_configuration_route.load(Ordering::SeqCst) {
                    return Err(DfsPeerTransportError::from_network(
                        network::NetworkError::UnknownRoute { route },
                    ));
                }
                let response = sinomo_runtime::dfs::DfsConfigurationSnapshotResponse::Published {
                    snapshot: sinomo_runtime::dfs::DfsConfigurationSnapshotWire {
                        publication: sinomo_runtime::dfs::DfsConfigurationPublication {
                            generation: 1,
                            projection_generation: 1,
                            storage_generation: 1,
                            revision: Some(self.initial_revision),
                        },
                        filesystem_entries: self.configuration_entries.clone(),
                        write: None,
                    },
                };
                return Ok(network::ObjectRpcResult::value(
                    network::ObjectRpcResponse::encode_body(route, &response)
                        .expect("encode published configuration"),
                ));
            }
            let payload = match route.as_str() {
                sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRIES_ROUTE => {
                    assert!(
                        call.request.body.is_empty(),
                        "exact-key-set values must remain outside the bounded RPC request head"
                    );
                    let runtime = SifsRpcRuntime::new().expect("exact-key-set fixture runtime");
                    let encoded = block_on_sifs_network_rpc(
                        &runtime,
                        call.body.collect_to_vec(
                            sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRIES_MAX_PAYLOAD_BYTES
                                .saturating_add(1024 * 1024),
                        ),
                    )
                    .expect("collect streamed bounded SIFS exact-key-set request");
                    let request = sinomo_runtime::kv::decode_cluster_kv_authoritative_entries_rpc_request_body(
                        &encoded,
                    )
                    .expect("decode streamed bounded SIFS exact-key-set request");
                    *self.exact_set_keys.lock().expect("exact-set keys") = request.keys.clone();
                    if self
                        .unknown_exact_set_route_once
                        .swap(false, Ordering::SeqCst)
                    {
                        return Err(DfsPeerTransportError::from_network(
                            network::NetworkError::UnknownRoute {
                                route: route.clone(),
                            },
                        ));
                    }
                    if self.fail_exact_set_route_once.swap(false, Ordering::SeqCst) {
                        return Err(DfsPeerTransportError::new(
                            "injected exact-key-set transport failure",
                        ));
                    }
                    let fail_key = {
                        let mut pending = self
                            .fail_authoritative_entry_key_once
                            .lock()
                            .expect("entry failure key");
                        match pending.as_deref() {
                            Some(key) if request.keys.iter().any(|requested| requested == key) => {
                                pending.take()
                            }
                            _ => None,
                        }
                    };
                    if let Some(key) = fail_key {
                        return Err(DfsPeerTransportError::new(format!(
                            "injected authority-read failure for {key}"
                        )));
                    }
                    let mut committed = self.committed.load(Ordering::SeqCst);
                    if self
                        .commit_after_next_entry_response
                        .swap(false, Ordering::SeqCst)
                    {
                        // The authority selects one coherent post-transition
                        // view for the complete set even when the transition
                        // races request arrival.
                        self.committed.store(true, Ordering::SeqCst);
                        committed = true;
                    }
                    let revision = self.revision(committed);
                    let mut values = request
                        .keys
                        .iter()
                        .map(|key| match key.as_str() {
                            "/dfs/test/daemon-projection" => Some(sinomo_runtime::kv::KvEntry {
                                key: key.clone(),
                                value: b"fresh".to_vec(),
                                create_revision: self.initial_revision,
                                modify_revision: self.initial_revision,
                                version: sinomo_runtime::kv::KvVersion(1),
                                lease_id: None,
                            }),
                            "/dfs/test/committed" if committed => {
                                Some(sinomo_runtime::kv::KvEntry {
                                    key: key.clone(),
                                    value: b"value".to_vec(),
                                    create_revision: self.revision(true),
                                    modify_revision: self.revision(true),
                                    version: sinomo_runtime::kv::KvVersion(1),
                                    lease_id: None,
                                })
                            }
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    if self
                        .wrong_authoritative_entry_key_once
                        .swap(false, Ordering::SeqCst)
                    {
                        values[0] = Some(sinomo_runtime::kv::KvEntry {
                            key: "/dfs/foreign/entry".to_string(),
                            value: b"foreign".to_vec(),
                            create_revision: revision,
                            modify_revision: revision,
                            version: sinomo_runtime::kv::KvVersion(1),
                            lease_id: None,
                        });
                    }
                    sinomo_runtime::kv::cluster_kv_authoritative_entries_response_rpc_payload(
                        &request.keys,
                        &sinomo_runtime::kv::KvAuthoritativeRead {
                            value: values,
                            authority: Self::authority(revision),
                        },
                    )
                    .expect("encode bounded SIFS exact-key-set response")
                }
                sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_SNAPSHOT_ROUTE => {
                    let _request = sinomo_runtime::kv::decode_cluster_kv_authoritative_snapshot_rpc_request_body(
                        &call.request.body,
                    )
                    .expect("decode SIFS authoritative snapshot request");
                    let keys = self.exact_set_keys.lock().expect("exact-set keys").clone();
                    let mut snapshot = empty_sifs_kv_snapshot(self.revision(true));
                    snapshot.entries = keys
                        .iter()
                        .map(|key| sinomo_runtime::kv::KvEntry {
                            key: key.clone(),
                            value: format!("authoritative:{key}").into_bytes(),
                            create_revision: self.revision(true),
                            modify_revision: self.revision(true),
                            version: sinomo_runtime::kv::KvVersion(1),
                            lease_id: None,
                        })
                        .collect();
                    snapshot.canonicalize();
                    sinomo_runtime::kv::cluster_kv_authoritative_snapshot_response_rpc_payload(
                        &sinomo_runtime::kv::KvAuthoritativeRead {
                            value: snapshot,
                            authority: Self::authority(self.revision(true)),
                        },
                    )
                    .expect("encode SIFS authoritative snapshot response")
                }
                sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRY_ROUTE => {
                    let request =
                        sinomo_runtime::kv::decode_cluster_kv_authoritative_entry_rpc_request_body(
                            &call.request.body,
                        )
                        .expect("decode bounded SIFS entry request");
                    let fail = {
                        let mut pending = self
                            .fail_authoritative_entry_key_once
                            .lock()
                            .expect("entry failure key");
                        if pending.as_deref() == Some(request.key.as_str()) {
                            pending.take();
                            true
                        } else {
                            false
                        }
                    };
                    if fail {
                        return Err(DfsPeerTransportError::new(format!(
                            "injected authority-read failure for {}",
                            request.key
                        )));
                    }
                    let committed = self.committed.load(Ordering::SeqCst);
                    if self
                        .commit_after_next_entry_response
                        .swap(false, Ordering::SeqCst)
                    {
                        // Keep this response on the selected pre-transition
                        // revision, then expose the transition to the next
                        // exact-key request in the same attempted set.
                        self.committed.store(true, Ordering::SeqCst);
                    }
                    let (mut value, revision) = match request.key.as_str() {
                        "/dfs/test/daemon-projection" => (
                            Some(sinomo_runtime::kv::KvEntry {
                                key: request.key,
                                value: b"fresh".to_vec(),
                                create_revision: self.initial_revision,
                                modify_revision: self.initial_revision,
                                version: sinomo_runtime::kv::KvVersion(1),
                                lease_id: None,
                            }),
                            self.revision(committed),
                        ),
                        "/dfs/test/committed" if committed => (
                            Some(sinomo_runtime::kv::KvEntry {
                                key: request.key,
                                value: b"value".to_vec(),
                                create_revision: self.revision(true),
                                modify_revision: self.revision(true),
                                version: sinomo_runtime::kv::KvVersion(1),
                                lease_id: None,
                            }),
                            self.revision(true),
                        ),
                        _ => (None, self.revision(committed)),
                    };
                    if self
                        .wrong_authoritative_entry_key_once
                        .swap(false, Ordering::SeqCst)
                    {
                        value = Some(sinomo_runtime::kv::KvEntry {
                            key: "/dfs/foreign/entry".to_string(),
                            value: b"foreign".to_vec(),
                            create_revision: revision,
                            modify_revision: revision,
                            version: sinomo_runtime::kv::KvVersion(1),
                            lease_id: None,
                        });
                    }
                    sinomo_runtime::kv::cluster_kv_authoritative_entry_response_rpc_payload(
                        &sinomo_runtime::kv::KvAuthoritativeRead {
                            value,
                            authority: Self::authority(revision),
                        },
                    )
                    .expect("encode bounded SIFS entry response")
                }
                sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_RANGE_PREFIX_ROUTE => {
                    let request = sinomo_runtime::kv::decode_cluster_kv_authoritative_range_prefix_rpc_request_body(
                        &call.request.body,
                    )
                    .expect("decode bounded SIFS projection request");
                    assert_eq!(request.prefix, "/dfs/test/");
                    let committed = self.committed.load(Ordering::SeqCst);
                    let mut value = vec![sinomo_runtime::kv::KvEntry {
                        key: "/dfs/test/daemon-projection".to_string(),
                        value: b"fresh".to_vec(),
                        create_revision: self.initial_revision,
                        modify_revision: self.initial_revision,
                        version: sinomo_runtime::kv::KvVersion(1),
                        lease_id: None,
                    }];
                    if committed {
                        value.push(sinomo_runtime::kv::KvEntry {
                            key: "/dfs/test/committed".to_string(),
                            value: b"value".to_vec(),
                            create_revision: self.revision(true),
                            modify_revision: self.revision(true),
                            version: sinomo_runtime::kv::KvVersion(1),
                            lease_id: None,
                        });
                    }
                    if self
                        .out_of_prefix_authoritative_entry_once
                        .swap(false, Ordering::SeqCst)
                    {
                        let revision = self.revision(committed);
                        value.push(sinomo_runtime::kv::KvEntry {
                            key: "/dfs/test-sibling".to_string(),
                            value: b"foreign".to_vec(),
                            create_revision: revision,
                            modify_revision: revision,
                            version: sinomo_runtime::kv::KvVersion(1),
                            lease_id: None,
                        });
                    }
                    sinomo_runtime::kv::cluster_kv_authoritative_range_prefix_response_rpc_payload(
                        &sinomo_runtime::kv::KvAuthoritativeRead {
                            value,
                            authority: Self::authority(self.revision(committed)),
                        },
                    )
                    .expect("encode bounded SIFS projection response")
                }
                sinomo_runtime::kv::CLUSTER_KV_TXN_ROUTE => {
                    let request = sinomo_runtime::kv::decode_cluster_kv_txn_rpc_request_body(
                        &call.request.body,
                    )
                    .expect("decode SIFS transaction request");
                    let command = sinomo_runtime::kv::KvCommand::Txn(request.txn.clone());
                    let digest = sinomo_runtime::kv::kv_command_digest(&command)
                        .expect("transaction digest");
                    self.committed.store(true, Ordering::SeqCst);
                    let snapshot = sinomo_runtime::kv::InProcessKvStore::new()
                        .try_snapshot()
                        .expect("empty compact-response snapshot");
                    sinomo_runtime::kv::cluster_kv_txn_response_rpc_payload(
                        &sinomo_runtime::kv::ClusterKvTxnCommitResult {
                            request_id: request.request_id,
                            command_digest: digest,
                            snapshot,
                            txn_response: Some(KvTxnResponse {
                                succeeded: true,
                                revision: self.revision(true),
                                responses: Vec::new(),
                            }),
                            authority: sinomo_runtime::kv::KvAuthorityProof {
                                basis: if self.exact_receipt {
                                    sinomo_runtime::kv::KvAuthorityBasis::ExactCommittedRequest
                                } else {
                                    Self::authority(self.revision(true)).basis
                                },
                                ..Self::authority(self.revision(true))
                            },
                            replayed_committed_request: self.exact_receipt,
                        },
                    )
                    .expect("encode compact SIFS transaction response")
                }
                _ => panic!("SIFS control plane used unexpected daemon route {route}"),
            };
            assert!(
                payload.body.len() < 64 * 1024,
                "routine SIFS control-plane RPC returned an unbounded snapshot payload"
            );
            Ok(network::ObjectRpcResult::value(
                network::ObjectRpcResponse::from_encoded_body(payload.route, payload.body),
            ))
        }
    }

    #[test]
    fn conditional_write_expected_failures_remain_typed() {
        assert!(matches!(
            sifs_conditional_write_error(DfsPosixError::Conflict {
                path: "/notes.txt".to_string(),
                reason: "stale base".to_string(),
            }),
            sinomo_runtime::api::DaemonDfsBrowserReplaceFileIfVersionOutcome::Conflict { .. }
        ));
        assert!(matches!(
            sifs_conditional_write_error(DfsPosixError::NotFound {
                path: "/notes.txt".to_string(),
            }),
            sinomo_runtime::api::DaemonDfsBrowserReplaceFileIfVersionOutcome::NotFound { .. }
        ));
        assert!(matches!(
            sifs_conditional_write_error(DfsPosixError::IsDirectory {
                path: "/notes.txt".to_string(),
            }),
            sinomo_runtime::api::DaemonDfsBrowserReplaceFileIfVersionOutcome::Rejected { .. }
        ));
        // A durable body whose commit is unconfirmed may have applied.
        assert!(matches!(
            sifs_conditional_write_error(DfsPosixError::Dfs(
                sinomo_runtime::dfs::DfsError::MetadataCommitOutcomeUnknown {
                    file_system_id: sinomo_runtime::dfs::sifs_file_system_id(),
                    shard_id: "root".to_string(),
                    epoch: 1,
                    operation_id: "write:dfs_write_op_1".to_string(),
                    cause: sinomo_runtime::dfs::DfsCommitOutcomeUnknownCause::Deadline,
                    current_primary_node_id: None,
                }
            )),
            sinomo_runtime::api::DaemonDfsBrowserReplaceFileIfVersionOutcome::Unknown { .. }
        ));
    }

    #[test]
    fn normalize_sifs_paths() {
        assert_eq!(normalize_sifs_path("").expect("root"), "/");
        assert_eq!(
            normalize_sifs_path("/services/../users").expect("path"),
            "/users"
        );
        assert_eq!(
            normalize_sifs_path("sinomo/nodes").expect("relative"),
            "/sinomo/nodes"
        );
    }

    #[test]
    fn typed_local_reads_distinguish_absence_from_content_unavailability() {
        let missing = sifs_distributed_read_outcome(DfsPosixDistributedFileReadOutcome::NotFound {
            path: "/channels/missing.json".to_string(),
        })
        .expect_err("missing local path");
        assert_eq!(missing, "SIFS path not found: /channels/missing.json");

        let unavailable =
            sifs_distributed_read_outcome(DfsPosixDistributedFileReadOutcome::ContentUnavailable {
                path: "/channels/present.json".to_string(),
                detail: "metadata exists but no replica is readable".to_string(),
            })
            .expect_err("unavailable local content");
        assert!(unavailable.starts_with("SIFS content is unavailable at "));
        assert!(!unavailable.starts_with("SIFS path not found:"));

        let prefix_unavailable = sifs_distributed_prefix_read_outcome(
            DfsPosixDistributedFilePrefixReadOutcome::ContentUnavailable {
                path: "/files/present.bin".to_string(),
                detail: "exact prefix version is not readable".to_string(),
            },
        )
        .expect_err("unavailable local prefix");
        assert!(prefix_unavailable.starts_with("SIFS content is unavailable at "));
        assert!(!prefix_unavailable.starts_with("SIFS path not found:"));
    }

    #[test]
    fn parallel_read_worker_count_preserves_bulk_batches() {
        assert_eq!(sifs_parallel_read_worker_count_for(0, 32), 1);
        assert_eq!(sifs_parallel_read_worker_count_for(1, 32), 1);
        assert_eq!(sifs_parallel_read_worker_count_for(2, 32), 1);
        assert_eq!(sifs_parallel_read_worker_count_for(64, 32), 4);
        assert_eq!(sifs_parallel_read_worker_count_for(1024, 32), 32);
        assert_eq!(sifs_parallel_read_worker_count_for(1024, 64), 64);
    }

    #[test]
    fn sifs_rpc_runtime_is_process_shared() {
        let first = SifsRpcRuntime::new().expect("runtime");
        let second = SifsRpcRuntime::new().expect("runtime");
        assert!(
            Arc::ptr_eq(&first.runtime, &second.runtime),
            "the SIFS RPC runtime must stay process-shared: per-open runtimes \
             deadlock whichever thread drops the last handle while a blocking \
             daemon probe or peer RPC is still in flight"
        );
    }

    #[test]
    fn one_shot_bulk_write_catalog_requires_daemon_and_no_local_primary() {
        let primary = NodeId::from_legacy_named("node_stateless_primary").expect("primary");
        let replica = NodeId::from_legacy_named("node_stateless_replica").expect("replica");
        let outsider = NodeId::from_legacy_named("node_stateless_outsider").expect("outsider");
        let shard = DfsMetadataShardConfig {
            file_system_id: sifs_file_system_id(),
            shard_id: "root".to_string(),
            primary_node_id: primary.clone(),
            replica_node_ids: vec![replica.clone()],
            epoch: 1,
            assignment: sinomo_runtime::dfs::DfsMetadataShardAssignment::Root,
            default_policy: sinomo_runtime::core::DfsObjectPolicy::ReplicatedEventual,
        };

        assert!(
            validate_one_shot_bulk_write_catalog(true, &outsider, std::slice::from_ref(&shard),)
                .is_ok()
        );
        assert!(
            validate_one_shot_bulk_write_catalog(false, &outsider, std::slice::from_ref(&shard),)
                .is_err()
        );
        assert!(
            validate_one_shot_bulk_write_catalog(true, &primary, std::slice::from_ref(&shard),)
                .is_err()
        );
        assert!(
            validate_one_shot_bulk_write_catalog(true, &replica, std::slice::from_ref(&shard),)
                .is_ok()
        );
        assert!(validate_one_shot_bulk_write_catalog(true, &outsider, &[]).is_err());

        let services = DfsMetadataShardConfig {
            shard_id: "services".to_string(),
            assignment: sinomo_runtime::dfs::DfsMetadataShardAssignment::PathPrefix {
                prefix: "/services".to_string(),
            },
            ..shard.clone()
        };
        let incomplete =
            validate_one_shot_bulk_write_catalog(true, &outsider, &[shard.clone(), services])
                .expect_err("a partial default SIFS split must not be treated as complete");
        assert!(
            incomplete.contains("cannot route /users"),
            "unexpected incomplete-catalog fence: {incomplete}"
        );

        let duplicate =
            validate_one_shot_bulk_write_catalog(true, &outsider, &[shard.clone(), shard])
                .expect_err("duplicate shard ids must be rejected");
        assert!(
            duplicate.contains("duplicate shard id"),
            "unexpected duplicate-catalog fence: {duplicate}"
        );
    }

    #[test]
    fn ordinary_sifs_backend_delegating_to_main_keeps_no_metadata_store() {
        let root = temp_sifs_data_dir("ordinary-open-metadata");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("ordinary SIFS backend");
        let mut service = backend.lock_service().expect("ordinary SIFS service");
        assert!(
            service.metadata_backend().is_none(),
            "a backend delegating to its Main keeps no local metadata store"
        );
        // This bare fixture publishes no materialized catalog; read the
        // authoritative one that routes the caller.
        assert!(
            !service
                .metadata_shard_authorities(&sifs_file_system_id())
                .expect("authoritative shard catalog")
                .is_empty()
        );
        assert_eq!(
            service
                .posix_stat_distributed("/services")
                .expect("directory through its authority")
                .kind,
            DfsObjectKind::Directory
        );
    }

    #[test]
    fn one_shot_bulk_write_catalog_fences_a_new_local_primary() {
        let root = temp_sifs_data_dir("one-shot-authority-refresh");
        let data_dir = SinomoDataDir::new(&root);
        let cuts = actual_replica_and_primary_catalogs("cli-one-shot-authority-refresh");
        install_actual_offline_catalog(&data_dir, &cuts.state, &cuts.replica_only.value);
        let cluster_paths = ClusterPaths::new(&data_dir);
        // Each operation holds the one configuration it was given.
        let operation = |catalog: &sinomo_runtime::kv::KvAuthoritativeRead<KvSnapshot>| {
            let control_plane = SifsOneShotBulkWriteControlPlaneKvClient::new(
                &data_dir,
                &cluster_paths,
                cuts.local.clone(),
            );
            assert!(control_plane.inner.install_configuration(
                sifs_configuration_from_authoritative_snapshot(&catalog.value, catalog.authority)
                    .expect("actual catalog configuration"),
            ));
            control_plane
        };
        operation(&cuts.replica_only)
            .validate_cached_catalog()
            .expect("actual replica-only catalog is eligible");
        let result = operation(&cuts.local_primary).validate_cached_catalog();
        evidence(
            &data_dir,
            "one-shot-actual-catalog-refresh.json",
            serde_json::json!({
                "qualification":"actual3-node member/capability + native handoff-produced catalogs; OFFLINE cached catalog validation only, no mutation authority claimed",
                "before":cuts.replica_shards,"after":cuts.primary_shards,
                "before_proof":cuts.replica_only.authority,"after_proof":cuts.local_primary.authority,
                "result":result.as_ref().map(|_| "accepted").map_err(ToString::to_string),
            }),
        );
        let error = result.expect_err("new local primary must fence the metadata-less requester");
        assert!(
            error.to_string().contains("is primary for metadata shard"),
            "unexpected authority fence: {error}"
        );
    }

    #[test]
    fn one_shot_bulk_write_reuses_the_validated_installed_catalog() {
        let root = temp_sifs_data_dir("one-shot-installed-catalog");
        let data_dir = SinomoDataDir::new(&root);
        let cuts = actual_replica_and_primary_catalogs("cli-one-shot-installed-catalog");
        install_actual_offline_catalog(&data_dir, &cuts.state, &cuts.replica_only.value);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let control_plane =
            SifsOneShotBulkWriteControlPlaneKvClient::new(&data_dir, &cluster_paths, cuts.local);
        assert!(control_plane.inner.install_configuration(
            sifs_configuration_from_authoritative_snapshot(
                &cuts.replica_only.value,
                cuts.replica_only.authority,
            )
            .expect("actual catalog configuration"),
        ));
        let snapshot_path = cluster_paths.kv_paths().snapshot;
        fs::remove_file(&snapshot_path).unwrap();
        let catalog = control_plane.validated_cached_catalog();
        evidence(
            &data_dir,
            "one-shot-actual-installed-catalog.json",
            serde_json::json!({
                "qualification":"actual native catalog copied into OFFLINE observational cache; file absence verifies installed-generation reuse, not live authority",
                "actual_expected":cuts.replica_shards,
                "result":catalog.as_ref().map(|v| serde_json::to_value(v).unwrap()).map_err(ToString::to_string),
                "checkpoint_exists":snapshot_path.exists(),
            }),
        );
        assert_eq!(
            catalog.unwrap(),
            cuts.replica_shards,
            "all operations share exact installed generation"
        );
        assert!(
            !snapshot_path.exists(),
            "cached validation must not rematerialize native state"
        );
    }

    #[test]
    fn one_shot_bulk_write_rejects_authority_from_another_data_dir() {
        let root = temp_sifs_data_dir("one-shot-foreign-authority");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let snapshot = read_sifs_materialized_cluster_kv_snapshot(&cluster_paths)
            .expect("read fixture snapshot")
            .expect("fixture snapshot");
        let authority = sinomo_runtime::kv::KvAuthorityProof {
            term: 4,
            commit_index: 12,
            revision: snapshot.revision,
            basis: sinomo_runtime::kv::KvAuthorityBasis::CurrentTermQuorum {
                voter_acks: 2,
                required_quorum: 2,
            },
        };
        let token = sinomo_runtime::test::SinomoTestContext::new(&root)
            .try_with_authoritative_cluster_snapshot(
                sinomo_runtime::kv::KvAuthoritativeRead {
                    value: (*snapshot).clone(),
                    authority,
                },
                root.join("another-cluster/kv-snapshot.sobj"),
            )
            .expect("valid but foreign authoritative snapshot")
            .authoritative_cluster_snapshot()
            .expect("authoritative token");
        let error = SifsOneShotBulkWriteRequester::open(&data_dir, Some(token))
            .expect_err("foreign authority source must fail before transport open");
        assert!(
            error.contains("does not match local cluster snapshot"),
            "unexpected foreign authority error: {error}"
        );
    }

    #[test]
    fn clustered_sifs_inspection_uses_only_the_exact_main_daemon_owner() {
        let root = temp_sifs_data_dir("inspection-daemon-owner");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .expect("read fixture cluster state");
        let local_member = state
            .members
            .iter()
            .find(|member| member.node_id == state.local_node_id)
            .expect("local member");
        let daemon_paths = sinomo_runtime::daemon::DaemonPaths::new(&data_dir);
        let status = sinomo_runtime::daemon::DaemonStatus::new(
            &sinomo_runtime::daemon::DaemonRunOptions::default(),
            &daemon_paths,
            Some(sinomo_runtime::daemon::DaemonClusterStatus {
                cluster_id: state.cluster_id.clone(),
                node_id: state.local_node_id.clone(),
                process: sinomo_runtime::node::DAEMON_MAIN_CLUSTER_ROLE.to_string(),
                member_role: local_member.role.clone(),
                member_state: local_member.state.clone(),
            }),
        );

        assert!(
            sifs_clustered_daemon_client_from_probe(
                &state,
                &data_dir,
                sinomo_runtime::daemon::DaemonProbeStatus::Running(status.clone()),
            )
            .expect("exact main daemon")
            .is_some()
        );

        let mut shadow_status = status.clone();
        shadow_status
            .cluster
            .as_mut()
            .expect("cluster status")
            .process = sinomo_runtime::node::DAEMON_SHADOW_CLUSTER_ROLE.to_string();
        let shadow_error = sifs_clustered_daemon_client_from_probe(
            &state,
            &data_dir,
            sinomo_runtime::daemon::DaemonProbeStatus::Running(shadow_status),
        )
        .expect_err("shadow must not own clustered SIFS inspection");
        assert!(shadow_error.contains("expected"), "{shadow_error}");

        let locked_error = sifs_clustered_daemon_client_from_probe(
            &state,
            &data_dir,
            sinomo_runtime::daemon::DaemonProbeStatus::Locked {
                status: Some(status),
            },
        )
        .expect_err("a locked owner must not fall back to process-local storage");
        assert!(locked_error.contains("owns clustered SIFS storage"));

        assert!(
            sifs_clustered_daemon_client_from_probe(
                &state,
                &data_dir,
                sinomo_runtime::daemon::DaemonProbeStatus::NotRunning,
            )
            .expect("standalone inspection")
            .is_none(),
            "a genuinely offline standalone inspector may use its own resident fixture"
        );
    }

    #[test]
    fn sifs_observation_backend_does_not_advance_metadata_journal_heads() {
        let root = temp_sifs_data_dir("observation-journal-heads");
        let data_dir = SinomoDataDir::new(&root);
        let shards = seed_observation_cluster(&data_dir);
        let before = metadata_journal_heads(&data_dir, &shards);

        let observation = SifsFileManagerObservation::open(&data_dir).expect("observation");
        for (path, expected_shard) in [
            ("/cluster-tests/layout-probe", "root"),
            ("/services/cluster-tests/layout-probe", "services"),
            ("/users/cluster-tests/layout-probe", "users"),
        ] {
            let shard = observation
                .metadata_shard_for_path(path)
                .expect("observe shard layout")
                .expect("configured shard");
            assert_eq!(shard.shard_id, expected_shard);
        }
        let snapshot = observation
            .operational_snapshot()
            .expect("observe DFS invariants");
        assert_eq!(snapshot.operator_status.metadata_shards.len(), 3);
        assert!(
            observation
                .object_by_path("/absent")
                .expect("observe absent path")
                .is_none()
        );

        assert_eq!(
            metadata_journal_heads(&data_dir, &shards),
            before,
            "layout, invariant, and path observations must not append metadata"
        );
    }

    #[test]
    fn sifs_observation_uses_invocation_authority_over_stale_materialized_topology() {
        let root = temp_sifs_data_dir("observation-authoritative-topology");
        let data_dir = SinomoDataDir::new(&root);
        let cuts =
            actual_replica_and_primary_catalogs_for("cli-observation-current-users", "users");
        install_actual_offline_catalog(&data_dir, &cuts.state, &cuts.replica_only.value);
        let paths = ClusterPaths::new(&data_dir);
        let before = cuts
            .replica_shards
            .iter()
            .find(|shard| shard.shard_id == "users")
            .expect("users shard")
            .clone();
        let current_users = cuts
            .primary_shards
            .iter()
            .find(|s| s.shard_id == "users")
            .unwrap()
            .clone();
        assert_ne!(before, current_users);
        let token = sinomo_runtime::test::SinomoTestContext::new(&root)
            .try_with_authoritative_cluster_snapshot(
                cuts.local_primary,
                paths.kv_paths().snapshot.clone(),
            )
            .expect("valid authoritative context")
            .authoritative_cluster_snapshot()
            .unwrap();
        let observation = SifsFileManagerObservation::open(&data_dir).unwrap();
        let old = observation
            .metadata_shard_for_path("/users/layout-probe")
            .unwrap();
        let current = observation
            .metadata_shard_for_path_at_authority("/users/layout-probe", &token)
            .unwrap();
        evidence(
            &data_dir,
            "actual-users-catalog-invocation.json",
            serde_json::json!({
                "qualification":"normal3-node native handoff produced both cuts; offline read-only invocation-token consumer, not live mutation/current-owner authority",
                "old":old,"current":current,"expected_old":before,"expected_current":current_users,
            }),
        );
        assert_eq!(
            old,
            Some(before),
            "observational checkpoint stays deliberately old"
        );
        assert_eq!(current, Some(current_users));
        assert_eq!(
            read_sifs_metadata_shard_configs(&paths).unwrap(),
            cuts.replica_shards
        );
    }

    #[test]
    fn activated_handoff_marker_is_not_a_cold_observation_invariant() {
        let root = temp_sifs_data_dir("observation-activated-handoff-marker");
        let data_dir = SinomoDataDir::new(&root);
        let shards = seed_observation_cluster(&data_dir);
        let root_shard = sinomo_runtime::dfs::DfsMetadataShardId::new("root");
        let mut retiring =
            sinomo_runtime::dfs::open_local_metadata_shard_backend(&data_dir, root_shard.clone())
                .expect("retiring metadata backend");
        retiring
            .freeze_metadata_shard_for_membership_handoff(
                &root_shard,
                "observation-activated-handoff",
                1,
            )
            .expect("install handoff marker")
            .expect("matching local shard");
        assert!(
            retiring
                .mark_metadata_shard_membership_handoff_activated(
                    &root_shard,
                    "observation-activated-handoff",
                    2,
                )
                .expect("activate handoff marker")
        );
        let activated_marker = retiring
            .metadata_shard_write_freeze(&root_shard)
            .expect("read activated marker")
            .expect("durable activated marker");
        drop(retiring);

        let before = metadata_journal_heads(&data_dir, &shards);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let inspection =
            open_cluster_aware_dfs_metadata_backend_for_inspection(&data_dir, &cluster_paths)
                .expect("fresh inspection backend");
        assert!(
            inspection
                .metadata_shard_authoritative_writes_frozen(&root_shard)
                .expect("inspect process-local authority fence"),
            "a fresh inspection backend has no process-local authority binding"
        );
        drop(inspection);

        let snapshot = SifsFileManagerObservation::open(&data_dir)
            .expect("observation")
            .operational_snapshot()
            .expect("activated markers are not durable invariant failures");
        assert_eq!(snapshot.metrics.cross_shard_namespace_lock_count, 0);
        assert_eq!(snapshot.metrics.pending_metadata_replication_count, 0);

        let inspection =
            open_cluster_aware_dfs_metadata_backend_for_inspection(&data_dir, &cluster_paths)
                .expect("reopen inspection backend");
        assert_eq!(
            inspection
                .metadata_shard_write_freeze(&root_shard)
                .expect("read marker after observation"),
            Some(activated_marker),
            "observation must not rebind or rewrite the durable handoff marker"
        );
        assert_eq!(
            metadata_journal_heads(&data_dir, &shards),
            before,
            "observing an activated handoff marker must not append metadata"
        );
    }

    #[test]
    fn sifs_service_backed_reader_open_does_not_advance_metadata_journal_heads() {
        let root = temp_sifs_data_dir("read-only-journal-heads");
        let data_dir = SinomoDataDir::new(&root);
        let shards = seed_observation_cluster(&data_dir);
        let before = metadata_journal_heads(&data_dir, &shards);

        let _reader = SifsFileManagerBackend::open_read_only(&data_dir).expect("read-only reader");

        assert_eq!(
            metadata_journal_heads(&data_dir, &shards),
            before,
            "opening a data reader must not bootstrap or recover metadata"
        );
    }

    #[test]
    fn cold_mutation_backend_uses_authoritative_catalog_without_rewriting_checkpoint() {
        let (fixture, data_dir, caller, old, stale) =
            live_replica_cli_fixture("cli-cold-actual-authority");
        let paths = ClusterPaths::new(&data_dir);
        let runtime = SifsRpcRuntime::new().unwrap();
        let mut cold = open_sifs_service_with_hydration(&data_dir, &runtime, false).unwrap();
        // A caller delegating to its Main keeps no metadata store; its
        // routing view is the authoritative shard catalog.
        assert!(cold.metadata_backend().is_none());
        let cold_authorities = cold
            .metadata_shard_authorities(&sifs_file_system_id())
            .unwrap();
        evidence(
            &data_dir,
            "cold-actual-catalog-before.json",
            serde_json::json!({
                "actual_assignments":stale,"cold_authorities":cold_authorities,
            }),
        );
        for shard in &stale {
            assert!(
                cold_authorities
                    .iter()
                    .any(|s| s.shard_id == shard.shard_id && s.epoch == shard.epoch)
            );
        }
        drop(cold);
        let fresh = fixture.with_native(|native, _| {
            let state = cluster::read_cluster_state_without_kv(&paths).unwrap();
            for shard in &stale {
                native
                    .reassign_metadata_shard(
                        &sifs_file_system_id(),
                        &shard.shard_id,
                        caller.clone(),
                        state
                            .members
                            .iter()
                            .map(|m| m.node_id.clone())
                            .filter(|n| *n != caller)
                            .collect(),
                    )
                    .unwrap();
            }
            publish_actual_native_catalog(native, &caller)
        });
        let current = snapshot_metadata_shards(&fresh.value);
        assert_ne!(current, stale);
        // Preserve an EXACT genuinely captured older observational checkpoint.
        // This DATA never grants native mutation permission or overrides KV.
        sinomo_runtime::kv::write_cluster_kv_snapshot(&paths.kv_paths(), &old.value).unwrap();
        let before_checkpoint = fs::read(&paths.kv_paths().snapshot).unwrap();
        let before = metadata_journal_heads(&data_dir, &current);
        let peer = crate::native_test_fixture::peer_transports(&data_dir)
            .unwrap()
            .0;
        let client = SifsControlPlaneKvClient::new(&data_dir, &paths).with_peer_transport(peer);
        let mut result =
            open_sifs_service_with_authoritative_catalog_until(&data_dir, &runtime, client, None);
        let authorities = result
            .as_mut()
            .map(|s| s.metadata_shard_authorities(&sifs_file_system_id()).unwrap())
            .map_err(|error| error.to_string());
        evidence(
            &data_dir,
            "cold-actual-catalog-after.json",
            serde_json::json!({
                "qualification":"real same3-owner handoffs + actual current range read; old file is prior real captured DATA, no row/proof synthesis",
                "stale":stale,"current":current,"result":authorities.as_ref().map(|v| serde_json::to_value(v).unwrap()).map_err(ToString::to_string),
                "checkpoint_unchanged":fs::read(&paths.kv_paths().snapshot).unwrap()==before_checkpoint,
                "heads_before":before,"heads_after":metadata_journal_heads(&data_dir,&current),
            }),
        );
        let service = result.unwrap();
        assert!(service.metadata_backend().is_none());
        let authorities = authorities.unwrap();
        for shard in &current {
            assert!(
                authorities
                    .iter()
                    .any(|s| s.shard_id == shard.shard_id && s.epoch == shard.epoch)
            );
        }
        assert_eq!(read_sifs_metadata_shard_configs(&paths).unwrap(), stale);
        assert_eq!(
            fs::read(&paths.kv_paths().snapshot).unwrap(),
            before_checkpoint
        );
        assert_eq!(metadata_journal_heads(&data_dir, &current), before);
    }

    /// A CLI operation is its own requester: its control plane watches the
    /// daemon's configuration announcements, so a shard record that changes
    /// while the operation waits reaches it as an event.
    #[test]
    fn cli_control_plane_client_watches_its_daemons_configuration_for_a_record_change() {
        let (fixture, data_dir, caller, _old, shards) =
            live_replica_cli_fixture("cli-configuration-watch");
        let paths = ClusterPaths::new(&data_dir);
        let mut client = SifsControlPlaneKvClient::new(&data_dir, &paths);
        let shard = shards.first().cloned().expect("the fixture has a shard");
        let read = |client: &mut SifsControlPlaneKvClient| {
            DfsControlPlaneStore::new(client)
                .get_metadata_shard(&shard.file_system_id, &shard.shard_id)
                .unwrap()
                .expect("the shard has a record")
        };
        assert_eq!(read(&mut client), shard);
        // A requester creates its watch before it reads the record it waits on.
        let mut watch = DfsControlPlaneKvClient::watch_configuration_changes(&client)
            .expect("a CLI operation watches its daemon's configuration");
        assert_eq!(read(&mut client), shard);
        let moved = fixture.with_native(|native, _| {
            let state = cluster::read_cluster_state_without_kv(&paths).unwrap();
            native
                .reassign_metadata_shard(
                    &sifs_file_system_id(),
                    &shard.shard_id,
                    caller.clone(),
                    state
                        .members
                        .iter()
                        .map(|member| member.node_id.clone())
                        .filter(|node| *node != caller)
                        .collect(),
                )
                .unwrap()
        });
        assert!(moved.epoch > shard.epoch);
        let deadline = Instant::now() + sinomo_runtime::network::DEFAULT_NETWORK_TIMEOUT * 8;
        let mut announced = false;
        loop {
            if read(&mut client) == moved {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the operation's projection shows the record its daemon published"
            );
            announced |= watch
                .wait_for_change(sinomo_runtime::network::DEFAULT_NETWORK_TIMEOUT)
                .unwrap();
        }
        // A publication announced before the first wait is still this watch's.
        assert!(
            announced || watch.wait_for_change(Duration::ZERO).unwrap(),
            "an announced publication, not a timer, showed the record"
        );
    }

    #[test]
    fn sifs_open_reads_and_txn_stay_off_daemon_owned_raft() {
        let root = temp_sifs_data_dir("control-plane-compact-daemon-routes");
        let data_dir = SinomoDataDir::new(&root);
        let shards = seed_observation_cluster(&data_dir);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .expect("cluster state without KV");
        let mut oversized_materialized = read_sifs_materialized_cluster_kv_snapshot(&cluster_paths)
            .expect("read materialized snapshot")
            .expect("materialized snapshot")
            .as_ref()
            .clone();
        for index in 0..=sinomo_runtime::kv::CLUSTER_KV_RANGE_PREFIX_MAX_ENTRIES {
            oversized_materialized
                .entries
                .push(sinomo_runtime::kv::KvEntry {
                    key: format!("/dfs/noise/{index:08}"),
                    value: Vec::new(),
                    create_revision: oversized_materialized.revision,
                    modify_revision: oversized_materialized.revision,
                    version: sinomo_runtime::kv::KvVersion(1),
                    lease_id: None,
                });
        }
        oversized_materialized.canonicalize();
        sinomo_runtime::kv::write_cluster_kv_snapshot(
            &cluster_paths.kv_paths(),
            &oversized_materialized,
        )
        .expect("write oversized materialized DFS namespace");
        assert!(
            oversized_materialized
                .entries
                .iter()
                .filter(|entry| entry.key.starts_with("/dfs/"))
                .count()
                > sinomo_runtime::kv::CLUSTER_KV_RANGE_PREFIX_MAX_ENTRIES,
            "fixture must exceed the global DFS range cardinality limit"
        );
        let _daemon_owned_raft =
            cluster::open_cluster_raft_kv_node(&cluster_paths, &state.local_node_id)
                .expect("hold canonical Raft node as the daemon owner");
        assert_eq!(
            read_sifs_metadata_shard_configs(&cluster_paths)
                .expect("open-path metadata catalog from materialized projection"),
            shards,
        );
        assert!(
            sifs_replica_candidates(&data_dir, &state.local_node_id, None)
                .contains(&state.local_node_id),
            "open-path replica discovery must remain available with daemon-owned Raft locked"
        );

        let transport = Arc::new(RecordingSifsKvDaemonTransport::new(&data_dir, state.local_node_id.clone(),
        ));
        let mut client = SifsControlPlaneKvClient::new(&data_dir, &cluster_paths)
            .with_peer_transport(transport.clone());

        let materialized_key =
            sinomo_runtime::dfs::metadata_shard_key(&shards[0].file_system_id, &shards[0].shard_id);
        assert!(
            client
                .get(&materialized_key)
                .expect("published-scope point read")
                .is_some(),
            "a published-scope point read uses the daemon's published configuration"
        );
        assert!(
            !client
                .range_prefix("/dfs/filesystems/")
                .expect("published-scope range read")
                .is_empty(),
            "a published-scope range read uses the same publication"
        );
        client.refresh_latest().expect("refresh is not a read edge");
        assert_eq!(
            client
                .get("/dfs/test/daemon-projection")
                .expect("read point entry outside the published scopes")
                .expect("point entry")
                .value,
            b"fresh"
        );
        assert_eq!(
            client
                .range_prefix("/dfs/test/")
                .expect("read prefix outside the published scopes")
                .len(),
            1
        );
        let txn = client
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![KvOp::Put {
                    key: "/dfs/test/committed".to_string(),
                    value: b"value".to_vec(),
                    lease_id: None,
                }],
                failure: Vec::new(),
            })
            .expect("commit through resident daemon route");
        assert_eq!(txn.revision, transport.revision(true));
        assert!(
            read_sifs_materialized_cluster_kv_snapshot(&cluster_paths)
                .expect("read intentionally stale materialized projection")
                .expect("materialized projection")
                .get("/dfs/test/committed")
                .is_none(),
            "fixture must prove read-your-write without waiting for daemon materialization"
        );
        assert_eq!(
            client
                .get("/dfs/test/committed")
                .expect("read the committed key")
                .expect("committed key is visible after txn returns")
                .value,
            b"value",
        );
        assert_eq!(
            transport.routes(),
            vec![
                sinomo_runtime::dfs::DFS_CONFIGURATION_SNAPSHOT_ROUTE.to_string(),
                sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRY_ROUTE.to_string(),
                sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_RANGE_PREFIX_ROUTE.to_string(),
                sinomo_runtime::kv::CLUSTER_KV_TXN_ROUTE.to_string(),
                sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRY_ROUTE.to_string(),
            ],
            "SIFS reads use one configuration fetch and exact bounded routes, never a global DFS/full snapshot route"
        );
    }

    #[test]
    fn sifs_txn_exact_receipt_preserves_native_commit_and_fresh_reads() {
        let root = temp_sifs_data_dir("control-plane-exact-receipt");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let paths = ClusterPaths::new(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&paths).expect("cluster state");
        let mut transport = RecordingSifsKvDaemonTransport::new(&data_dir, state.local_node_id);
        transport.exact_receipt = true;
        let transport = Arc::new(transport);
        let mut client =
            SifsControlPlaneKvClient::new(&data_dir, &paths).with_peer_transport(transport.clone());
        let (response, native) = client
            .txn_with_native_authority(KvTxn {
                compares: Vec::new(),
                success: vec![KvOp::Put {
                    key: "/dfs/test/committed".into(),
                    value: b"value".to_vec(),
                    lease_id: None,
                }],
                failure: Vec::new(),
            })
            .expect("bound exact receipt is a transaction result");
        let native = native.expect("original native receipt");
        assert_eq!(native.request.request_id, native.result.request_id);
        assert_eq!(native.result.txn_response.as_ref(), Some(&response));
        assert!(native.result.replayed_committed_request);
        assert_eq!(
            native.result.authority.basis,
            sinomo_runtime::kv::KvAuthorityBasis::ExactCommittedRequest
        );
        assert!(
            sinomo_runtime::kv::validate_cluster_kv_current_term_authority_proof(
                &native.result.authority
            )
            .is_err(),
            "receipt is not read authority"
        );
        assert_eq!(
            client.get("/dfs/test/committed").unwrap().unwrap().value,
            b"value"
        );
        assert_eq!(
            transport.routes(),
            vec![
                sinomo_runtime::kv::CLUSTER_KV_TXN_ROUTE.to_string(),
                sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRY_ROUTE.to_string(),
            ],
            "post-commit data still crosses a fresh authority read"
        );
    }

    #[test]
    fn sifs_operation_fetches_its_configuration_once_and_reads_other_keys_each_time() {
        let root = temp_sifs_data_dir("control-plane-operation-configuration");
        let data_dir = SinomoDataDir::new(&root);
        let shards = seed_observation_cluster(&data_dir);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .expect("cluster state without KV");
        let transport = Arc::new(RecordingSifsKvDaemonTransport::new(
            &data_dir,
            state.local_node_id.clone(),
        ));
        let client = SifsControlPlaneKvClient::new(&data_dir, &cluster_paths)
            .with_peer_transport(transport.clone());
        let shard_key =
            sinomo_runtime::dfs::metadata_shard_key(&shards[0].file_system_id, &shards[0].shard_id);
        for _ in 0..4 {
            assert!(client.get(&shard_key).unwrap().is_some());
            client.get("/dfs/test/daemon-projection").unwrap();
            client.range_prefix("/dfs/test/").unwrap();
        }
        let routes = transport.routes();
        assert_eq!(
            routes
                .iter()
                .filter(|route| *route == sinomo_runtime::dfs::DFS_CONFIGURATION_SNAPSHOT_ROUTE)
                .count(),
            1,
            "one operation fetches the published configuration once"
        );
        assert_eq!(
            routes.len(),
            9,
            "keys outside the published scopes cross ReadIndex on every read"
        );
    }

    #[test]
    fn sifs_operation_reports_an_older_daemon_as_a_typed_error() {
        let root = temp_sifs_data_dir("control-plane-configuration-unsupported");
        let data_dir = SinomoDataDir::new(&root);
        let shards = seed_observation_cluster(&data_dir);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .expect("cluster state without KV");
        let transport = Arc::new(RecordingSifsKvDaemonTransport::new(
            &data_dir,
            state.local_node_id.clone(),
        ));
        transport
            .unknown_configuration_route
            .store(true, Ordering::SeqCst);
        let client = SifsControlPlaneKvClient::new(&data_dir, &cluster_paths)
            .with_peer_transport(transport.clone());
        let shard_key =
            sinomo_runtime::dfs::metadata_shard_key(&shards[0].file_system_id, &shards[0].shard_id);
        for _ in 0..2 {
            let error = client
                .get(&shard_key)
                .expect_err("an older daemon cannot answer a published scope");
            assert!(sinomo_runtime::dfs::is_dfs_configuration_snapshot_unsupported(&error));
        }
        assert_eq!(
            transport.routes(),
            vec![sinomo_runtime::dfs::DFS_CONFIGURATION_SNAPSHOT_ROUTE.to_string()],
            "no fallback configuration read and no second fetch"
        );
        client.get("/dfs/test/daemon-projection").unwrap();
    }

    #[test]
    fn sifs_consistent_exact_reads_use_one_exact_set_authority_read() {
        let root = temp_sifs_data_dir("control-plane-consistent-transition-race");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .expect("cluster state without KV");
        let transport = Arc::new(RecordingSifsKvDaemonTransport::new(&data_dir, state.local_node_id.clone(),
        ));
        let client = SifsControlPlaneKvClient::new(&data_dir, &cluster_paths)
            .with_peer_transport(transport.clone());
        transport.commit_after_next_entry_response();

        let keys = vec![
            "/dfs/test/daemon-projection".to_string(),
            "/dfs/test/committed".to_string(),
        ];
        let values = client
            .get_consistent(&keys)
            .expect("replan exact reads which straddle a transition");
        assert_eq!(
            values[0].as_ref().map(|entry| entry.value.as_slice()),
            Some(b"fresh".as_slice())
        );
        assert_eq!(
            values[1].as_ref().map(|entry| entry.value.as_slice()),
            Some(b"value".as_slice())
        );
        assert_eq!(
            transport.routes(),
            vec![sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRIES_ROUTE.to_string()],
            "the complete transition view must use one exact-key-set authority read"
        );
    }

    #[test]
    fn sifs_exact_set_rejects_incompatible_routes_and_transport_failure() {
        for unknown_route in [false, true] {
            let root = temp_sifs_data_dir("control-plane-current-exact-set");
            let data_dir = SinomoDataDir::new(&root);
            seed_observation_cluster(&data_dir);
            let cluster_paths = ClusterPaths::new(&data_dir);
            let state = cluster::read_cluster_state_without_kv(&cluster_paths).unwrap();
            let transport = Arc::new(RecordingSifsKvDaemonTransport::new(&data_dir, state.local_node_id));
            if unknown_route {
                transport.return_unknown_exact_set_route_once();
            } else {
                transport.fail_exact_set_route_once();
            }
            let mut client = SifsControlPlaneKvClient::new(&data_dir, &cluster_paths)
                .with_peer_transport(transport.clone());
            client.refresh_latest().unwrap();
            assert!(
                client
                    .get_consistent(&["/dfs/test/current".into()])
                    .is_err()
            );
            assert_eq!(
                transport.routes(),
                vec![sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRIES_ROUTE.to_string()]
            );
        }
    }

    #[test]
    fn sifs_exact_set_larger_than_the_rpc_head_uses_a_streamed_value() {
        let root = temp_sifs_data_dir("control-plane-streamed-exact-set");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .expect("cluster state without KV");
        let transport = Arc::new(RecordingSifsKvDaemonTransport::new(&data_dir, state.local_node_id));
        let mut client = SifsControlPlaneKvClient::new(&data_dir, &cluster_paths)
            .with_peer_transport(transport.clone());
        client
            .refresh_latest()
            .expect("start streamed exact-key authority generation");

        let keys = (0..1024)
            .map(|index| format!("/dfs/test/streamed-exact-key-{index:04}"))
            .collect::<Vec<_>>();
        assert!(
            keys.iter().map(String::len).sum::<usize>() > 16 * 1024,
            "the regression request must exceed the RPC control-head bound"
        );
        let values = client
            .get_consistent(&keys)
            .expect("streamed exact-key-set authority read");

        assert_eq!(values.len(), keys.len());
        assert!(values.iter().all(Option::is_none));
        assert_eq!(
            transport.routes(),
            vec![sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_ENTRIES_ROUTE.to_string()],
            "one streamed exact-key-set request must cover the complete bounded set"
        );
    }

    #[test]
    fn sifs_service_reads_after_an_authoritative_topology_read_use_the_published_snapshot() {
        let root = temp_sifs_data_dir("control-plane-topology-client-reuse");
        let data_dir = SinomoDataDir::new(&root);
        let shards = seed_observation_cluster(&data_dir);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .expect("cluster state without KV");
        let transport = Arc::new(RecordingSifsKvDaemonTransport::new(&data_dir, state.local_node_id));
        let mut client = SifsControlPlaneKvClient::new(&data_dir, &cluster_paths)
            .with_peer_transport(transport.clone());
        let prefix = "/dfs/test/";

        client
            .range_prefix_authoritative(prefix)
            .expect("certify the read-only service topology");
        assert_eq!(
            transport.routes(),
            vec![sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_RANGE_PREFIX_ROUTE.to_string()]
        );

        let shards_prefix = format!("{}/", metadata_shards_prefix(&shards[0].file_system_id));
        for _ in 0..4 {
            assert!(
                !client
                    .range_prefix(&shards_prefix)
                    .expect("service shard-catalog read")
                    .is_empty()
            );
        }
        assert_eq!(
            transport.routes(),
            vec![
                sinomo_runtime::kv::CLUSTER_KV_AUTHORITATIVE_RANGE_PREFIX_ROUTE.to_string(),
                sinomo_runtime::dfs::DFS_CONFIGURATION_SNAPSHOT_ROUTE.to_string(),
            ],
            "service catalog reads use the operation's one published configuration"
        );
    }

    #[test]
    fn sifs_authority_rejects_entries_outside_the_requested_scope() {
        let root = temp_sifs_data_dir("control-plane-authority-containment");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let state = cluster::read_cluster_state_without_kv(&cluster_paths)
            .expect("cluster state without KV");
        let transport = Arc::new(RecordingSifsKvDaemonTransport::new(&data_dir, state.local_node_id.clone(),
        ));
        let client = SifsControlPlaneKvClient::new(&data_dir, &cluster_paths)
            .with_peer_transport(transport.clone());

        transport.return_wrong_authoritative_entry_key_once();
        let error = client
            .get("/dfs/requested/entry")
            .expect_err("a mismatched exact-key reply must be rejected");
        assert!(error.to_string().contains("returned entry"));
        assert_eq!(client.observed_revision.load(Ordering::Acquire), 0);

        transport.return_out_of_prefix_authoritative_entry_once();
        let error = client
            .range_prefix("/dfs/test/")
            .expect_err("an out-of-prefix reply must be rejected");
        assert!(error.to_string().contains("returned entry"));
        assert_eq!(
            client.observed_revision.load(Ordering::Acquire),
            0,
            "a rejected reply is not observed"
        );
    }

    #[test]
    fn peer_target_refresh_uses_published_membership_without_materializing_cluster_kv() {
        let root = temp_sifs_data_dir("peer-target-published-membership");
        let data_dir = SinomoDataDir::new(&root);
        // Peers come from the resident Main's published configuration: its
        // members and provider offers. Neither the open nor the refresh reads
        // cluster KV, so neither may recreate its materialization.
        let _native = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let cluster_paths = ClusterPaths::new(&data_dir);
        let kv_snapshot = cluster_paths.kv_paths().snapshot;
        if kv_snapshot.exists() {
            fs::remove_file(&kv_snapshot).expect("remove materialized KV snapshot");
        }
        let backend = SifsFileManagerBackend::open(&data_dir).expect("SIFS backend");

        let mut service = backend.lock_service().expect("SIFS service");
        let state = cluster::read_cluster_state_without_kv(&cluster_paths).unwrap();
        let configuration = service
            .published_configuration_snapshot()
            .expect("operation configuration")
            .expect("the open fetched the published configuration");
        let peers = sinomo_runtime::dfs::dfs_peer_node_ids_from_configuration(&configuration, &state)
            .unwrap()
            .expect("the publication carries membership and provider offers");
        assert!(peers.contains(&state.local_node_id));
        assert!(
            backend.refresh_service_peer_targets_now(&mut service, None),
            "peer refresh uses the operation's published membership"
        );
        assert!(
            !kv_snapshot.exists(),
            "opening and refreshing peers must not recreate the cluster KV materialization"
        );
    }

    #[test]
    fn clustered_backend_cold_open_does_not_probe_kv_authority() {
        let root = temp_sifs_data_dir("cold-open-local-projection");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let root_shard = sinomo_runtime::dfs::DfsMetadataShardId::new("root");
        let mut metadata =
            sinomo_runtime::dfs::open_local_metadata_shard_backend(&data_dir, root_shard.clone())
                .expect("root metadata backend");
        metadata
            .freeze_metadata_shard_for_membership_handoff(
                &root_shard,
                "cold-open-activated-marker",
                1,
            )
            .expect("install cold-open marker")
            .expect("root shard");
        assert!(
            metadata
                .mark_metadata_shard_membership_handoff_activated(
                    &root_shard,
                    "cold-open-activated-marker",
                    2,
                )
                .expect("activate cold-open marker")
        );
        drop(metadata);

        let cluster_paths = ClusterPaths::new(&data_dir);
        let mut state =
            cluster::read_cluster_state_without_kv(&cluster_paths).expect("cluster state");
        let now = time::OffsetDateTime::now_utc();
        let local_node_id = state.local_node_id.clone();
        let remote_node_id =
            NodeId::from_legacy_named("node_sifs_cold_open_remote").expect("remote node");
        let local = sinomo_runtime::core::ClusterMemberRecord::local_non_voting(
            state.cluster_id.clone(),
            local_node_id,
            "local non-voter",
            "local-public-key",
            now,
        );
        let mut remote = sinomo_runtime::core::ClusterMemberRecord::local_voter(
            state.cluster_id.clone(),
            remote_node_id.clone(),
            "remote voter",
            "remote-public-key",
            now,
        );
        remote.capabilities.push(
            sinomo_runtime::core::CapabilityName::new(
                sinomo_runtime::core::DAEMON_MAIN_RUN_CAPABILITY,
            )
            .expect("daemon capability"),
        );

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("blackhole listener");
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let mut endpoint = sinomo_runtime::core::ClusterEndpointRecord::loopback(
            remote_node_id,
            listener.local_addr().expect("listener address").to_string(),
        );
        endpoint.transport = sinomo_runtime::core::ClusterTransportKind::LanTcp;
        endpoint.privacy = sinomo_runtime::core::ClusterEndpointPrivacy::Lan;
        remote.endpoints.push(endpoint);
        state.members = vec![local, remote];
        cluster::write_cluster_state(&cluster_paths, &state).expect("non-voter cluster state");

        let authority_probed = Arc::new(AtomicBool::new(false));
        let authority_probed_from_listener = Arc::clone(&authority_probed);
        std::thread::spawn(move || {
            let accept_deadline = Instant::now() + Duration::from_secs(2);
            while Instant::now() < accept_deadline {
                match listener.accept() {
                    Ok((_stream, _address)) => {
                        authority_probed_from_listener.store(true, Ordering::SeqCst);
                        break;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let _backend = SifsFileManagerBackend::open_with_deadline(
            &data_dir,
            Instant::now() + Duration::from_secs(1),
        )
        .expect("cold SIFS open from the daemon-projected snapshot");
        std::thread::sleep(Duration::from_millis(20));
        assert!(
            !authority_probed.load(Ordering::SeqCst),
            "cold SIFS hydration must not initiate an authoritative cluster-KV network read"
        );
    }

    #[test]
    fn writable_backend_defers_clustered_bootstrap_attempt_until_first_mutation() {
        let root = temp_sifs_data_dir("deferred-mutation-bootstrap");
        let data_dir = SinomoDataDir::new(&root);
        seed_observation_cluster(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("writable backend");

        assert_eq!(
            *backend
                .mutation_bootstrapped
                .lock()
                .expect("mutation bootstrap state"),
            Some(false),
            "opening a writable backend must stay observational"
        );

        let error = backend
            .create_dir_all("/services/deferred-bootstrap")
            .expect_err("clustered mutation must fail closed without the local daemon");
        assert!(
            error.contains("cannot prepare SIFS mutation authority")
                && error.contains("daemon is not running"),
            "{error}"
        );
        assert_eq!(
            *backend
                .mutation_bootstrapped
                .lock()
                .expect("mutation bootstrap state"),
            Some(false),
            "failed authority bootstrap must remain retryable"
        );

        let read_only =
            SifsFileManagerBackend::open_read_only(&data_dir).expect("read-only backend");
        assert_eq!(
            *read_only
                .mutation_bootstrapped
                .lock()
                .expect("read-only mutation bootstrap state"),
            None
        );
        let error = read_only
            .create_dir_all("/services/read-only-mutation")
            .expect_err("read-only backend must reject mutations");
        assert!(error.contains("read-only"), "{error}");
    }

    #[test]
    fn shared_peer_transport_preserves_response_value_and_attachment() {
        let route = "/dfs/test/session-preserving";
        let encoded_head = "encoded-response-head".to_string();
        let attachment = b"streamed-response-attachment".to_vec();
        let transport = CanonicalPeerTransport {
            response: network::ObjectRpcResponse::encode_body(route, &encoded_head)
                .expect("response head"),
            attachment: attachment.clone(),
        };
        let (sync_transport, async_transport) = shared_sifs_peer_transports(transport);
        let target = NodeId::from_legacy_named("node_sifs_session_target").expect("target node");
        let request = || {
            network::ObjectRpcRequest::encode_body(route, "dfs", &"request-head")
                .expect("request head")
        };
        let runtime = SifsRpcRuntime::new().expect("runtime");

        let sync_result = sync_transport
            .call_object_rpc(
                &target,
                network::ObjectRpcCall::value(request()),
                DfsObjectRpcSendOptions::default(),
            )
            .expect("sync RPC result");
        assert_eq!(
            sync_result
                .response
                .decode_body::<String>()
                .expect("sync encoded response head"),
            encoded_head
        );
        assert_eq!(
            runtime
                .runtime
                .block_on(sync_result.body.collect_to_vec(1024))
                .expect("sync response attachment"),
            attachment
        );

        let async_result = runtime
            .runtime
            .block_on(async_transport.call_object_rpc_async(
                &target,
                network::ObjectRpcCall::value(request()),
                DfsObjectRpcSendOptions::default(),
            ))
            .expect("async RPC result");
        assert_eq!(
            async_result
                .response
                .decode_body::<String>()
                .expect("async encoded response head"),
            encoded_head
        );
        assert_eq!(
            runtime
                .runtime
                .block_on(async_result.body.collect_to_vec(1024))
                .expect("async response attachment"),
            attachment
        );
    }

    #[test]
    fn wait_for_commit_write_rejects_an_already_expired_deadline() {
        let root = temp_sifs_data_dir("expired-wait-for-commit");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("backend");
        let path = "/services/expired-wait-for-commit.txt";

        let error = backend
            .write_file_wait_for_commit_with_deadline(
                path,
                b"must not be written",
                Instant::now() - Duration::from_millis(1),
            )
            .expect_err("expired write must fail before mutating DFS");

        assert!(error.contains("operation deadline expired"));
        assert!(
            backend.dfs_stat(path).is_err(),
            "expired write became visible"
        );
    }

    #[test]
    fn existing_parent_wait_for_commit_write_does_not_recreate_a_removed_parent() {
        let root = temp_sifs_data_dir("wait-for-commit-removed-parent");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("backend");
        let parent = "/services/wait-for-commit-removed-parent";
        let child = "/services/wait-for-commit-removed-parent/child.txt";
        backend.create_dir(parent).expect("create parent");
        backend.delete_dir(parent).expect("remove parent");

        let error = backend
            .write_file_with_existing_parent_wait_for_commit_with_deadline(
                child,
                b"must not resurrect parent",
                Instant::now() + Duration::from_secs(5),
            )
            .expect_err("write below a removed parent must fail");

        assert!(
            error.contains("parent directory does not exist")
                || error.contains("not found")
                || error.contains("without parent directory"),
            "unexpected write error: {error}"
        );
        assert!(
            backend.dfs_stat(parent).is_err(),
            "strict child write resurrected removed parent"
        );
        assert!(
            backend.dfs_stat(child).is_err(),
            "strict child write published an orphan"
        );
    }

    #[test]
    fn wait_for_commit_write_bounds_service_lock_contention() {
        let root = temp_sifs_data_dir("contended-wait-for-commit");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = Arc::new(SifsFileManagerBackend::open(&data_dir).expect("backend"));
        let contended = Arc::clone(&backend);
        let main_guard = _native_data_dir
            .with_native(|native, node| native.hold_main_mutation_admission(node).unwrap());
        let started_at = Instant::now();
        let writer = std::thread::spawn(move || {
            contended.write_file_wait_for_commit_with_deadline(
                "/services/contended-wait-for-commit.txt",
                b"must not be written",
                Instant::now() + Duration::from_millis(30),
            )
        });

        let error = writer
            .join()
            .expect("writer thread")
            .expect_err("contended lock must respect the write deadline");
        let completed_after = started_at.elapsed();
        drop(main_guard);
        evidence(
            &data_dir,
            "actual-main-write-deadline.json",
            serde_json::json!({
                "qualification":"actual existing Main GlobalExclusive admission held, not a private caller mutex",
                "error":error,"elapsed_nanos":completed_after.as_nanos(),
            }),
        );
        assert!(
            error.contains("operation deadline expired")
                || error.contains("native fixture RPC deadline expired; PossiblyApplied")
                || (error.starts_with("network error at actual native Main registry: network timeout during shared DFS native RPC overall deadline in Overall after ")
                    && error.ends_with(" (PossiblyApplied)")),
            "{error}"
        );
        assert!(matches!(
            actual_stat(&_native_data_dir, "/services/contended-wait-for-commit.txt"),
            Err(DfsPosixError::NotFound { .. })
        ));
        assert!(
            completed_after < Duration::from_millis(500),
            "actual Main contention exceeded the caller deadline"
        );
    }

    #[test]
    fn deadline_named_deferred_helpers_bound_service_lock_contention() {
        type ContendedOperation = Box<
            dyn FnOnce(Arc<SifsFileManagerBackend>, Instant) -> Result<(), String> + Send + 'static,
        >;

        let root = temp_sifs_data_dir("contended-deadline-helpers");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let seed = SifsFileManagerBackend::open(&data_dir).expect("actual Main seed backend");
        seed.write_file("/services/contended-rename-source.txt", b"rename subject")
            .unwrap();
        seed.write_file("/services/contended-delete.txt", b"delete subject")
            .unwrap();
        seed.create_dir_all("/services/contended-remove.txt").unwrap();
        drop(seed);
        // Exercise the existing local fallback's service-lock deadline. A
        // resident browser RPC may already own a running blocking operation
        // when its caller returns PossiblyApplied; that is a different cut.
        let service = _native_data_dir.with_native(|native, node| {
            native.client(node).expect("actual current native Core owner")
        });
        let backend = Arc::new(SifsFileManagerBackend::from_service(
            &data_dir,
            SifsRpcRuntime::new().unwrap(),
            service,
            true,
            None,
        ).expect("configured native local fallback"));
        assert!(backend.resident_client(None, true).unwrap().is_none(),
            "the tested helpers must use this exact fallback service mutex");
        let rename_before =
            actual_stat(&_native_data_dir, "/services/contended-rename-source.txt").unwrap();
        let delete_before =
            actual_stat(&_native_data_dir, "/services/contended-delete.txt").unwrap();
        let remove_before =
            actual_stat(&_native_data_dir, "/services/contended-remove.txt").unwrap();
        let service_guard = backend.lock_service().expect("service lock");
        let run_contended = |label: &str, operation: ContendedOperation| {
            let contended = Arc::clone(&backend);
            let started_at = Instant::now();
            let worker = std::thread::spawn(move || {
                operation(contended, Instant::now() + Duration::from_millis(30))
            });
            let error = worker
                .join()
                .expect("deadline helper thread")
                .expect_err("contended helper must respect its deadline");
            assert!(
                error.contains("operation deadline expired"),
                "unexpected {label} error: {error}"
            );
            assert!(
                started_at.elapsed() < Duration::from_millis(500),
                "{label} exceeded its caller deadline"
            );
        };

        run_contended(
            "directory create",
            Box::new(|backend, deadline| {
                backend.create_dir_all_deferred_publish_until("/services/contended-dir", deadline)
            }),
        );
        run_contended(
            "bulk write",
            Box::new(|backend, deadline| {
                backend.write_files_with_known_parents_deferred_publish_until(
                    &[("/services/contended-bulk.txt".to_string(), b"bulk".to_vec())],
                    deadline,
                )
            }),
        );
        run_contended(
            "known-parent write",
            Box::new(|backend, deadline| {
                backend.write_file_with_known_parent_no_publish_until(
                    "/services/contended-known.txt",
                    b"known",
                    deadline,
                )
            }),
        );
        run_contended(
            "deferred known-parent write",
            Box::new(|backend, deadline| {
                backend.write_file_with_known_parent_deferred_publish_until(
                    "/services/contended-deferred.txt",
                    b"deferred",
                    deadline,
                )
            }),
        );
        run_contended(
            "rename",
            Box::new(|backend, deadline| {
                backend.rename_with_deadline(
                    "/services/contended-rename-source.txt",
                    "/services/contended-rename-target.txt",
                    deadline,
                )
            }),
        );
        run_contended(
            "file delete",
            Box::new(|backend, deadline| {
                backend.delete_file_with_deadline("/services/contended-delete.txt", deadline)
            }),
        );
        run_contended(
            "path remove",
            Box::new(|backend, deadline| {
                backend.remove_with_deadline("/services/contended-remove.txt", deadline)
            }),
        );
        drop(service_guard);
        let rename_after = actual_stat(&_native_data_dir, "/services/contended-rename-source.txt");
        let delete_after = actual_stat(&_native_data_dir, "/services/contended-delete.txt");
        let remove_after = actual_stat(&_native_data_dir, "/services/contended-remove.txt");
        let target_after = actual_stat(&_native_data_dir, "/services/contended-rename-target.txt");
        let raw = _native_data_dir.with_native(|native, _| {
            let raw = native.rpc_observations();
            native.checkpoint_rpc_observation_window().unwrap();
            raw
        });
        evidence(&data_dir, "actual-main-deadline-helpers-no-effect.json", serde_json::json!({
            "qualification":"actual native Core local fallback; exact service mutex held before all7helpers;30ms/500ms/no-effect oracles unchanged; not a resident-RPC cancellation claim",
            "rename_before_debug":format!("{rename_before:?}"),"delete_before_debug":format!("{delete_before:?}"),"remove_before_debug":format!("{remove_before:?}"),
            "rename_after_debug":format!("{rename_after:?}"),"delete_after_debug":format!("{delete_after:?}"),
            "remove_after_debug":format!("{remove_after:?}"),"target_after_debug":format!("{target_after:?}"),
            "raw_native_carriers_debug":format!("{raw:#?}"),
        }));
        assert_eq!(rename_after.unwrap(), rename_before);
        assert_eq!(delete_after.unwrap(), delete_before);
        assert_eq!(remove_after.unwrap(), remove_before);
        assert!(matches!(target_after, Err(DfsPosixError::NotFound { .. })));
    }

    #[test]
    fn sifs_backend_manages_local_sifs_without_cluster() {
        let root = temp_sifs_data_dir("local");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("backend");
        let mut manager = FileManagerState::open(Arc::new(backend), "/services").expect("manager");

        manager.create_dir("tui-test").expect("create dir");
        assert!(manager.entries.iter().any(|entry| entry.name == "tui-test"));
        manager.open_selected().expect("open dir");
        manager.create_file("alpha.txt").expect("create file");
        manager.rename_selected("beta.txt").expect("rename file");
        assert!(manager.entries.iter().any(|entry| entry.name == "beta.txt"));
        manager.delete_selected("DELETE").expect("delete file");
        manager.go_parent().expect("parent");
        manager.delete_selected("DELETE").expect("delete dir");
    }

    #[test]
    fn private_posix_directory_bootstrap_is_idempotent_and_never_steals_owner() {
        let root = temp_sifs_data_dir("private-posix-directory");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("backend");
        let path = "/sinomo/agents/test-session/home";

        let created = backend
            .ensure_posix_directory_with_attrs(path, 1001, 1002, 0o700)
            .expect("create private directory");
        assert_eq!(created.kind, DfsObjectKind::Directory);
        assert_eq!(
            (created.uid, created.gid, created.mode),
            (1001, 1002, 0o700)
        );
        let reopened = backend
            .ensure_posix_directory_with_attrs(path, 1001, 1002, 0o700)
            .expect("reopen private directory");
        assert_eq!(
            (reopened.uid, reopened.gid, reopened.mode),
            (1001, 1002, 0o700)
        );

        let mismatch = backend
            .ensure_posix_directory_with_attrs(path, 2001, 2002, 0o700)
            .expect_err("existing owner must not be replaced");
        assert!(mismatch.contains("has owner 1001:1002"), "{mismatch}");
        let unchanged = backend.dfs_stat(path).expect("unchanged private directory");
        assert_eq!((unchanged.uid, unchanged.gid), (1001, 1002));

        let file_path = "/sinomo/agents/not-a-directory";
        backend.write_file(file_path, b"file").expect("create file");
        let wrong_kind = backend
            .ensure_posix_directory_with_attrs(file_path, 1001, 1002, 0o700)
            .expect_err("file must not be accepted as a directory");
        assert!(wrong_kind.contains("not a directory"), "{wrong_kind}");

        let target_path = "/sinomo/agents/symlink-target-home";
        backend
            .ensure_posix_directory_with_attrs(target_path, 1001, 1002, 0o700)
            .expect("create matching symlink target");
        let link_path = "/sinomo/agents/symlink-home";
        let link_before = {
            let mut service = backend.lock_service().expect("lock service");
            let node_id = service.node_id().clone();
            service
                .posix_symlink(
                    target_path,
                    link_path,
                    DfsWriteOptions::replicated_eventual(vec![node_id]),
                )
                .expect("create home symlink")
        };
        let target_before = backend.dfs_stat(target_path).expect("inspect home target");
        let symlink_error = backend
            .ensure_posix_directory_with_attrs(link_path, 1001, 1002, 0o700)
            .expect_err("a symlink leaf must never be accepted as a private home");
        assert_eq!(
            symlink_error,
            format!("cannot provision SIFS directory {link_path}: invalid DFS path: {link_path}")
        );
        let link_after = backend
            .lock_service()
            .expect("lock service")
            .posix_namespace_lstat_distributed(link_path)
            .expect("home symlink remains present");
        let target_after = backend
            .dfs_stat(target_path)
            .expect("home target remains present");
        // Background replica receipts may add locations without changing either object.
        for (before, after) in [(link_before, link_after), (target_before, target_after)] {
            assert_eq!(before.object_id, after.object_id);
            assert_eq!(before.version, after.version);
            assert_eq!(before.kind, after.kind);
            assert_eq!(before.content_hash, after.content_hash);
            assert_eq!(before.size_bytes, after.size_bytes);
            assert_eq!(
                (before.uid, before.gid, before.mode),
                (after.uid, after.gid, after.mode)
            );
            assert_eq!(before.accessed_at_unix_nanos, after.accessed_at_unix_nanos);
            assert_eq!(before.modified_at_unix_nanos, after.modified_at_unix_nanos);
            assert_eq!(before.created_at_unix_nanos, after.created_at_unix_nanos);
            assert_eq!(before.changed_at_unix_nanos, after.changed_at_unix_nanos);
        }
    }

    #[test]
    fn sifs_remove_with_deadline_handles_files_and_empty_directories() {
        let root = temp_sifs_data_dir("remove-with-deadline");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("backend");
        let file = "/services/remove-with-deadline.txt";
        let directory = "/services/remove-with-deadline-dir";

        backend.write_file(file, b"remove me").expect("write file");
        backend.create_dir(directory).expect("create directory");

        backend
            .remove_with_deadline(file, Instant::now() + Duration::from_secs(2))
            .expect("remove file");
        backend
            .remove_with_deadline(directory, Instant::now() + Duration::from_secs(2))
            .expect("remove directory");

        assert!(backend.stat(file).is_err(), "removed file must be absent");
        assert!(
            backend.stat(directory).is_err(),
            "removed directory must be absent"
        );
    }

    #[test]
    fn sifs_read_only_backend_refreshes_visible_overwrite() {
        let root = temp_sifs_data_dir("current-read-refresh");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let writer = SifsFileManagerBackend::open(&data_dir).expect("writer");
        let path = "/services/current-read-refresh.txt";
        let old = b"old visible payload";
        let new = b"new visible payload";

        writer.write_file(path, old).expect("write old payload");
        let reader = SifsFileManagerBackend::open_read_only(&data_dir).expect("reader");
        assert_eq!(reader.read_file(path).expect("read old payload"), old);

        writer.write_file(path, new).expect("write new payload");

        assert_eq!(reader.read_file(path).expect("read new payload"), new);
    }

    #[test]
    fn bulk_write_mode_preserves_create_exclusivity_and_can_overwrite_existing_files() {
        let root = temp_sifs_data_dir("bulk-write-overwrite-existing");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("backend");
        let parent = "/services/bulk-write-overwrite-existing";
        let path = format!("{parent}/payload.bin");
        let initial = vec![(path.clone(), b"initial payload".to_vec())];
        let replacement = vec![(path.clone(), b"replacement payload".to_vec())];

        backend.create_dir_all(parent).expect("create bulk parent");
        backend
            .write_files_with_known_parents_deferred_publish_until(
                &initial,
                Instant::now() + Duration::from_secs(5),
            )
            .expect("create bulk file");
        assert_eq!(
            backend.read_file(&path).expect("read initial bulk file"),
            initial[0].1
        );

        let create_error = backend
            .write_files_with_known_parents_deferred_publish_until(
                &replacement,
                Instant::now() + Duration::from_secs(5),
            )
            .expect_err("default bulk mode must retain create exclusivity");
        assert!(
            create_error.contains("already exists"),
            "unexpected create-only bulk error: {create_error}"
        );

        backend
            .write_files_with_known_parents_deferred_publish_mode_until(
                &replacement,
                true,
                Instant::now() + Duration::from_secs(5),
            )
            .expect("overwrite existing bulk file");
        assert_eq!(
            backend
                .read_file(&path)
                .expect("read replacement bulk file"),
            replacement[0].1
        );
    }

    #[test]
    fn sifs_write_parent_preflight_accepts_local_directory() {
        let root = temp_sifs_data_dir("local-parent-preflight");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("backend");
        backend
            .create_dir_all("/services/local-parent-preflight")
            .expect("create parent");

        let mut service = _native_data_dir.with_native(|native, _| {
            native
                .metadata_primary_service("/services/local-parent-preflight")
                .unwrap()
        });
        let parent_before = service
            .posix_stat("/services/local-parent-preflight")
            .unwrap();
        ensure_sifs_parent_directory_for_write(&mut service, "/services/local-parent-preflight")
            .expect("local directory parent should not require distributed inspection");
        assert_eq!(
            service
                .posix_stat("/services/local-parent-preflight")
                .unwrap(),
            parent_before
        );
    }

    #[test]
    fn sifs_write_parent_preflight_rejects_local_file_parent() {
        let root = temp_sifs_data_dir("local-file-parent-preflight");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("backend");
        backend
            .write_file(
                "/services/local-file-parent-preflight.txt",
                b"not a directory",
            )
            .expect("create file");

        let mut service = _native_data_dir.with_native(|native, _| {
            native
                .metadata_primary_service("/services/local-file-parent-preflight.txt")
                .unwrap()
        });
        let parent_before = service
            .posix_stat("/services/local-file-parent-preflight.txt")
            .unwrap();
        let error = ensure_sifs_parent_directory_for_write(
            &mut service,
            "/services/local-file-parent-preflight.txt",
        )
        .expect_err("file parent should be rejected locally");
        assert!(
            error.contains("parent is File"),
            "unexpected parent preflight error: {error}"
        );
        assert_eq!(
            service
                .posix_stat("/services/local-file-parent-preflight.txt")
                .unwrap(),
            parent_before
        );
        assert_eq!(
            backend
                .read_file("/services/local-file-parent-preflight.txt")
                .unwrap(),
            b"not a directory"
        );
    }

    #[test]
    fn replica_candidate_rank_prefers_near_healthy_peer_over_lexicographic_peer() {
        let local = NodeId::from_legacy_named("node_z_local").expect("node");
        let far = NodeId::from_legacy_named("node_a_far").expect("node");
        let near = NodeId::from_legacy_named("node_y_near").expect("node");
        let graph = network::ClusterConnectivityGraph::from_records(
            local.clone(),
            vec![
                healthy_connectivity_record(&local, &far, 50),
                healthy_connectivity_record(&local, &near, 1),
            ],
        );
        let mut candidates = vec![far.clone(), near.clone()];

        candidates.sort_by_key(|node_id| sifs_replica_candidate_rank(&graph, &local, node_id));

        assert_eq!(
            candidates,
            vec![near, far],
            "replica selection should prefer the lower-latency healthy peer, not lexical order"
        );
    }

    #[test]
    fn placement_reachability_requires_explicit_unreachable_observations() {
        let local = NodeId::from_legacy_named("node_placement_reachability_local").expect("node");
        let reachable =
            NodeId::from_legacy_named("node_placement_reachability_reachable").expect("node");
        let unreachable_required =
            NodeId::from_legacy_named("node_placement_reachability_required").expect("node");
        let unreachable_desired =
            NodeId::from_legacy_named("node_placement_reachability_desired").expect("node");
        let unknown =
            NodeId::from_legacy_named("node_placement_reachability_unknown").expect("node");
        let reachable_record = healthy_connectivity_record(&local, &reachable, 3);
        let required_record = connectivity_record(
            &local,
            &unreachable_required,
            network::ClusterConnectivityState::Unreachable,
            None,
        );
        let desired_record = connectivity_record(
            &local,
            &unreachable_desired,
            network::ClusterConnectivityState::Unreachable,
            None,
        );
        let endpoints = vec![
            connectivity_endpoint(&reachable_record),
            connectivity_endpoint(&required_record),
            connectivity_endpoint(&desired_record),
            connectivity_endpoint(&healthy_connectivity_record(&local, &unknown, 5)),
        ];
        let graph = network::ClusterConnectivityGraph::from_records(
            local.clone(),
            vec![reachable_record, required_record, desired_record],
        );
        let snapshot = SifsPlacementConnectivitySnapshot {
            local_node_id: Some(local.clone()),
            graph: Some(graph),
            advertised_endpoints: endpoints,
        };

        assert_eq!(
            snapshot.reachability(&local),
            DfsPlacementNodeReachability::Local
        );
        assert_eq!(
            snapshot.reachability(&reachable),
            DfsPlacementNodeReachability::Reachable
        );
        assert_eq!(
            snapshot.reachability(&unreachable_required),
            DfsPlacementNodeReachability::Unreachable
        );
        assert_eq!(
            snapshot.reachability(&unknown),
            DfsPlacementNodeReachability::Unknown,
            "an advertised endpoint without a connectivity observation must remain unknown"
        );
        assert_eq!(
            snapshot.explicitly_unavailable_node_ids(),
            BTreeSet::from([unreachable_desired.clone(), unreachable_required.clone(),]),
            "only positively unreachable nodes should be excluded from planning"
        );

        let mut nodes = vec![
            {
                let mut node = placement_node_preview(unreachable_required.clone(), true);
                node.desired_replica = true;
                node
            },
            {
                let mut node = placement_node_preview(unreachable_desired.clone(), false);
                node.desired_replica = true;
                node.explanation = "selected by dry run".to_string();
                node
            },
            placement_node_preview(unknown.clone(), true),
        ];
        for node in &mut nodes {
            node.reachability = snapshot.reachability(&node.node_id);
        }
        let mut diagnostics = Vec::new();
        enrich_sifs_placement_nodes_from_reachability(&mut nodes, &mut diagnostics);
        enrich_sifs_placement_nodes_from_reachability(&mut nodes, &mut diagnostics);
        assert_eq!(
            nodes[0].reachability,
            DfsPlacementNodeReachability::Unreachable
        );
        assert_eq!(nodes[2].reachability, DfsPlacementNodeReachability::Unknown);
        assert!(nodes[0].explanation.contains("explicitly unreachable"));
        assert!(nodes[1].explanation.contains("explicitly unreachable"));
        assert_eq!(
            diagnostics,
            vec![
                DfsPlacementBlockingDiagnostic::RequiredNodeUnavailable {
                    node_id: unreachable_required.clone(),
                },
                DfsPlacementBlockingDiagnostic::DesiredNodeUnavailable {
                    node_id: unreachable_required,
                },
                DfsPlacementBlockingDiagnostic::DesiredNodeUnavailable {
                    node_id: unreachable_desired,
                },
            ],
            "required or selected unavailable nodes should block without duplicates"
        );
    }

    #[test]
    fn placement_activity_rejects_an_empty_cursor_before_cluster_access() {
        let root = temp_sifs_data_dir("placement-activity-empty-cursor");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("backend");
        let error = backend
            .placement_activity(
                &[],
                None,
                Some(&DfsPlacementReconciliationActivityCursor {
                    created_at_unix_nanos: 1,
                    job_id: "  ".to_string(),
                }),
                50,
            )
            .expect_err("empty activity cursor must be rejected");
        assert!(error.contains("empty job id"));
    }

    #[test]
    fn placement_activity_local_browser_reads_compact_filtered_state() {
        use sinomo_runtime::dfs::test_support::{
            DfsTestFaultAction, DfsTestFaultRule, DfsTestRpcPhase,
        };
        let (fixture, data_dir, caller, _, _) =
            live_replica_cli_fixture("cli-real-placement-activity");
        let backend = SifsFileManagerBackend::open(&data_dir).unwrap();
        let path = "/team/report.txt";
        backend
            .write_file(path, b"actual native placement subject")
            .unwrap();
        let (accepted, runner, denied) = fixture.with_native(|native, _| {
            let root = native
                .metadata_shards()
                .unwrap()
                .into_iter()
                .find(|s| s.shard_id == "root")
                .unwrap();
            let denied = root.replica_node_ids.first().unwrap().clone();
            native.install_fault(DfsTestFaultRule {
                source: Some(root.primary_node_id.clone()),
                target: Some(denied.clone()),
                route: None,
                call_id: None,
                origin: None,
                remaining_hits: 32,
                action: DfsTestFaultAction::BudgetExhausted,
            });
            let mut policy = DfsPlacementPolicy::new(
                sinomo_runtime::core::DfsObjectPolicy::ReplicatedEventual,
                1,
                1,
            )
            .unwrap();
            policy.required_node_ids = vec![denied.clone()];
            let job = native
                .apply_placement_policy(&caller, path, DfsPlacementScope::SelfOnly, policy)
                .unwrap();
            (job, root.primary_node_id, denied)
        });
        let (run, recorded, raw) = fixture.with_native(|native, _| {
            let mut actual = native.metadata_primary_service("/").unwrap();
            assert_eq!(actual.node_id(), &runner);
            let outcome = actual.run_placement_reconciliation_bounded(16);
            drop(actual);
            let mut kv = native.configuration_publisher(&caller);
            let recorded = DfsControlPlaneStore::new(kv.as_mut())
                .placement_reconciliation(&sifs_file_system_id(), &accepted.job_id)
                .unwrap()
                .unwrap();
            let raw = native.rpc_observations();
            native.checkpoint_rpc_observation_window().unwrap();
            // The CLI operation reads the caller daemon's publication; let it
            // reach the recorded job first.
            native.wait_published_configuration_current(&caller).unwrap();
            (outcome, recorded, raw)
        });
        let page = backend.placement_activity(
            &[DfsPlacementReconciliationActivityStatus::Retrying],
            Some("/team/../team"),
            None,
            10,
        );
        evidence(
            &data_dir,
            "actual-placement-activity.json",
            serde_json::json!({
                "qualification":"normal Main KV Apply/actual job/current3-node caps; a real metadata-follower carrier denial produces durable retry cause; no synthetic job/cache rows",
                "accepted":accepted,"recorded":recorded,"runner":runner,"denied":denied,
                "run_result":run.as_ref().map(|v|serde_json::to_value(v).unwrap()).map_err(ToString::to_string),
                "page":page,"raw_native_carriers_debug":format!("{raw:#?}"),
            }),
        );
        assert!(
            raw.iter().any(|event| event.source == runner
                && event.target == denied
                && event.route.contains("metadata/journal-batch")
                && event.phase == DfsTestRpcPhase::EndedWithoutResponse),
            "Retrying must follow an actual original native metadata carrier failure"
        );
        assert_eq!(
            recorded.activity_status(),
            DfsPlacementReconciliationActivityStatus::Retrying
        );
        let page = page.unwrap();
        assert_eq!(page.activities.len(), 1);
        assert_eq!(page.activities[0].job_id, accepted.job_id);
        assert!(
            page.partial,
            "native activity index retains conservative historical completeness"
        );
        assert!(!page.history_truncated);
    }

    #[test]
    fn placement_impact_merge_is_saturating_and_preserves_incomplete_pages() {
        let mut aggregate = DfsPlacementImpact {
            affected_object_count: u64::MAX,
            affected_bytes: 10,
            unknown_size_object_count: 1,
            copies_added: 2,
            copies_removed: 3,
            metadata_snapshot_digest: String::new(),
            complete: true,
        };
        merge_sifs_placement_impact(
            &mut aggregate,
            &DfsPlacementImpact {
                affected_object_count: 1,
                affected_bytes: 20,
                unknown_size_object_count: 4,
                copies_added: 5,
                copies_removed: 6,
                metadata_snapshot_digest: String::new(),
                complete: false,
            },
        );

        assert_eq!(aggregate.affected_object_count, u64::MAX);
        assert_eq!(aggregate.affected_bytes, 30);
        assert_eq!(aggregate.unknown_size_object_count, 5);
        assert_eq!(aggregate.copies_added, 7);
        assert_eq!(aggregate.copies_removed, 9);
        assert!(!aggregate.complete);
    }

    #[test]
    fn placement_page_diagnostics_do_not_duplicate_the_anchor_failure() {
        let root_failure = DfsPlacementBlockingDiagnostic::InsufficientCandidates {
            available: 1,
            required: 2,
        };
        let nested_failure = DfsPlacementBlockingDiagnostic::InsufficientZones {
            available: 1,
            required: 2,
        };
        let mut diagnostics = vec![root_failure.clone()];
        merge_sifs_scoped_placement_diagnostics(
            &mut diagnostics,
            "/services",
            DfsPlacementScope::Subtree,
            [
                DfsPlacementBlockingDiagnostic::ScopedPolicy {
                    path: "/services".to_string(),
                    scope: DfsPlacementScope::Subtree,
                    diagnostic: Box::new(root_failure),
                },
                DfsPlacementBlockingDiagnostic::ScopedPolicy {
                    path: "/services/nested".to_string(),
                    scope: DfsPlacementScope::Subtree,
                    diagnostic: Box::new(nested_failure),
                },
            ],
        );

        assert_eq!(diagnostics.len(), 2);
        assert!(matches!(
            &diagnostics[1],
            DfsPlacementBlockingDiagnostic::ScopedPolicy { path, .. }
                if path == "/services/nested"
        ));
    }

    #[test]
    fn placement_blocking_error_names_each_unsatisfied_constraint() {
        let required =
            NodeId::from_legacy_named("node_placement_required_unavailable").expect("node");
        let error = sifs_placement_blocking_error(&[
            DfsPlacementBlockingDiagnostic::InsufficientCandidates {
                available: 1,
                required: 2,
            },
            DfsPlacementBlockingDiagnostic::RequiredNodeUnavailable {
                node_id: required.clone(),
            },
        ]);

        assert!(error.contains("cannot apply unsatisfiable SIFS placement policy"));
        assert!(error.contains("only 1 eligible content nodes"));
        assert!(error.contains(&required.to_string()));
    }

    #[test]
    fn remote_replica_candidate_requires_healthy_peer() {
        let local = NodeId::from_legacy_named("node_replica_select_local").expect("node");
        let degraded = NodeId::from_legacy_named("node_replica_select_degraded").expect("node");
        let healthy = NodeId::from_legacy_named("node_replica_select_healthy").expect("node");
        let mut routable = BTreeSet::new();
        routable.insert(degraded.clone());
        routable.insert(healthy.clone());
        let degraded_graph = network::ClusterConnectivityGraph::from_records(
            local.clone(),
            vec![connectivity_record(
                &local,
                &degraded,
                network::ClusterConnectivityState::Degraded,
                Some(1),
            )],
        );

        assert_eq!(
            choose_sifs_remote_replica_candidate(
                &degraded_graph,
                &local,
                vec![degraded.clone()],
                &routable,
            ),
            None,
            "reachable but degraded peers must not be selected as synchronous replicas"
        );

        let healthy_graph = network::ClusterConnectivityGraph::from_records(
            local.clone(),
            vec![
                connectivity_record(
                    &local,
                    &degraded,
                    network::ClusterConnectivityState::Degraded,
                    Some(1),
                ),
                connectivity_record(
                    &local,
                    &healthy,
                    network::ClusterConnectivityState::Healthy,
                    Some(25),
                ),
            ],
        );

        assert_eq!(
            choose_sifs_remote_replica_candidate(
                &healthy_graph,
                &local,
                vec![degraded, healthy.clone()],
                &routable,
            ),
            Some(healthy)
        );
    }

    #[test]
    fn sifs_write_options_commit_after_local_receipt_and_repair_async() {
        let local = NodeId::from_legacy_named("node_sifs_write_policy_local").expect("node");
        let remote = NodeId::from_legacy_named("node_sifs_write_policy_remote").expect("node");

        let options = sifs_write_options_for_candidates(vec![local, remote]);

        assert_eq!(options.policy.min_commit_replicas, 1);
        assert_eq!(options.policy.desired_replicas, 2);
        assert!(options.wait_for_commit);
        assert!(
            !options.foreground_replica_repair,
            "normal SIFS writes should not wait for the async replica repair path"
        );
    }

    #[test]
    fn sifs_deferred_publish_write_options_do_not_wait_for_commit() {
        let local = NodeId::from_legacy_named("node_sifs_deferred_policy_local").expect("node");
        let remote = NodeId::from_legacy_named("node_sifs_deferred_policy_remote").expect("node");

        let options = sifs_deferred_publish_write_options_for_candidates(vec![local, remote]);

        assert_eq!(options.policy.min_commit_replicas, 1);
        assert_eq!(options.policy.desired_replicas, 2);
        assert!(!options.wait_for_commit);
        assert!(
            !options.foreground_replica_repair,
            "deferred publish writes should not block on the async replica repair path"
        );
    }

    #[test]
    fn sifs_browser_write_departure_releases_an_unbudgeted_call_to_the_shard_owner() {
        use sinomo_runtime::dfs::test_support::{
            DfsTestFaultAction, DfsTestFaultRule, DfsTestRpcPhase,
        };

        let (fixture, data_dir, caller, _, shards) =
            live_replica_cli_fixture("cli-browser-write-departure");
        let primary = shards
            .iter()
            .find(|shard| shard.shard_id == "services")
            .unwrap()
            .primary_node_id
            .clone();
        assert_ne!(caller, primary);
        let route = sinomo_runtime::dfs::DFS_DATA_NAMESPACE_ROUTE;
        let (runtime, host, observations) = fixture.with_native(|native, _| {
            native.checkpoint_rpc_observation_window().unwrap();
            native.install_fault(DfsTestFaultRule {
                source: Some(caller.clone()),
                target: Some(primary.clone()),
                route: Some(route.into()),
                call_id: None,
                origin: None,
                remaining_hits: 1,
                action: DfsTestFaultAction::PauseBeforeDispatch(Arc::new(
                    tokio::sync::Semaphore::new(0),
                )),
            });
            (
                native.runtime_handle(),
                native
                    .component_context(&caller)
                    .unwrap()
                    .object_rpc_transport()
                    .unwrap(),
                native.rpc_observation_reader(),
            )
        });
        let path = "/services/cancelled-browser-write";
        let write = network::ObjectRpcRequest::encode_body(
            sinomo_runtime::api::DAEMON_DFS_BROWSER_WRITE_FILE_ROUTE,
            sinomo_runtime::api::DAEMON_RPC_CATEGORY,
            &sinomo_runtime::api::DaemonDfsBrowserWriteFileRequest {
                path: path.into(),
                bytes: b"not dispatched".to_vec(),
            },
        )
        .unwrap();
        runtime.block_on(async {
            let mut browser_call = host.call_async(&caller, network::ObjectRpcCall::value(write),
                network::ClusterObjectRpcOptions::default(), true);
            let held = tokio::select! {
                _ = &mut browser_call => panic!("the shard call is still held"),
                observed = tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        if let Some(rpc) = observations().into_iter().find(|rpc| rpc.route == route && rpc.source == caller
                            && rpc.target == primary && rpc.phase == DfsTestRpcPhase::BeforeDispatch) {
                            break rpc;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }) => observed.expect("the browser dispatched to the shard owner"),
            };
            assert!(held.options.overall_timeout().is_none());
            drop(browser_call);
            // Leave the fault installed. Dropping the caller must end the exact inner RPC.
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if observations().iter().any(|rpc| rpc.call_id == held.call_id && rpc.phase == DfsTestRpcPhase::EndedWithoutResponse) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }).await.expect("caller departure cancelled the unbudgeted inner RPC");
        });
        drop(host);
        fixture.with_native(|native, _| {
            native.clear_faults();
            let authority = native.metadata_primary_service(path).unwrap();
            assert!(
                authority
                    .metadata_backend()
                    .unwrap()
                    .get_object_by_path(&sifs_file_system_id(), path)
                    .unwrap()
                    .is_none()
            );
        });
        let backend = SifsFileManagerBackend::open(&data_dir).unwrap();
        backend
            .write_file_with_deadline(
                path,
                b"next caller",
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(backend.read_file(path).unwrap(), b"next caller");
    }

    #[test]
    fn ordinary_sifs_write_cannot_succeed_before_its_receipt_threshold() {
        use sinomo_runtime::dfs::test_support::{DfsTestFaultAction, DfsTestFaultRule};
        for overwrite in [false, true] {
            let (fixture, data_dir, caller, _, _) = live_replica_cli_fixture(if overwrite {
                "cli-real-w2-overwrite"
            } else {
                "cli-real-w2-create"
            });
            let path = "/services/needs-two-receipts";
            let (configured, targets) = fixture.with_native(|native, _| {
                let state =
                    cluster::read_cluster_state_without_kv(&ClusterPaths::new(&data_dir)).unwrap();
                let targets = state
                    .members
                    .iter()
                    .map(|m| m.node_id.clone())
                    .filter(|n| *n != caller)
                    .collect::<Vec<_>>();
                assert_eq!(targets.len(), 2, "two real named desired providers");
                let mut kv = native.configuration_publisher(&caller);
                let mut store = DfsControlPlaneStore::new(kv.as_mut());
                let expected = store
                    .get_file_system_config(&sifs_file_system_id())
                    .unwrap()
                    .unwrap();
                let mut fs: sinomo_runtime::dfs::DfsFileSystem = expected.clone().into();
                sinomo_runtime::dfs_history::install_history_policy(
                    &mut fs,
                    sinomo_runtime::dfs::DfsFileHistoryPolicy {
                        rules: vec![sinomo_runtime::dfs::DfsFileHistoryRule {
                            path: path.into(),
                            retention: sinomo_runtime::dfs::DfsFileHistoryRetention {
                                keep_last: 1,
                                keep_for_seconds: 0,
                            },
                        }],
                    },
                )
                .unwrap();
                let desired = DfsFileSystemConfig::from(&fs);
                assert!(
                    store
                        .compare_and_put_file_system_config(Some(&expected), &desired)
                        .unwrap()
                );
                drop(store);
                drop(kv);
                let mut policy = DfsPlacementPolicy::new(
                    sinomo_runtime::core::DfsObjectPolicy::ReplicatedEventual,
                    2,
                    2,
                )
                .unwrap();
                policy.required_node_ids = targets.clone();
                let job = native
                    .apply_placement_policy(&caller, path, DfsPlacementScope::SelfOnly, policy)
                    .unwrap();
                (job.accepted_config, targets)
            });
            fixture.with_native(|native, _| {
                // Applying the policy commits it to KV. Each node uses its own
                // published projection when admitting the write or its receipts.
                for node in std::iter::once(&caller).chain(&targets) {
                    native.wait_published_configuration_current(node).unwrap();
                }
                let projection = native
                    .control_plane_client()
                    .unwrap()
                    .write_configuration_projection()
                    .unwrap()
                    .expect("actual primary write configuration");
                let key = sinomo_runtime::dfs::file_system_config_key(&sifs_file_system_id());
                let entry = projection
                    .entries(&key)
                    .unwrap()
                    .iter()
                    .find(|entry| entry.key == key)
                    .expect("actual accepted filesystem configuration");
                let actual: DfsFileSystemConfig =
                    sinomo_runtime::kv::decode_kv_value(&entry.value).unwrap();
                assert_eq!(actual.file_system_id, configured.file_system_id);
                assert_eq!(actual.owner_node_id, configured.owner_node_id);
                let accepted_policy = configured
                    .subtree_policies
                    .iter()
                    .find(|rule| rule.path_prefix == path)
                    .expect("accepted policy for the tested path");
                assert_eq!(
                    actual
                        .subtree_policies
                        .iter()
                        .filter(|rule| rule.path_prefix == path)
                        .collect::<Vec<_>>(),
                    vec![accepted_policy],
                    "seed must use the exact committed managed policy for {path}"
                );
            });
            let backend = SifsFileManagerBackend::open(&data_dir).unwrap();
            // Read actual ordinary options before faulting any carrier; never
            // force supplied candidates/options as an authority substitute.
            let options = backend
                .ordinary_write_options_until(
                    path,
                    Instant::now() + sinomo_runtime::network::DEFAULT_NETWORK_TIMEOUT,
                )
                .unwrap();
            assert_eq!(options.policy.min_commit_replicas, 2);
            assert_eq!(options.policy.desired_replicas, 2);
            assert_eq!(
                options
                    .policy
                    .required_node_ids
                    .iter()
                    .cloned()
                    .collect::<BTreeSet<_>>(),
                targets.iter().cloned().collect()
            );
            // Healthy seed has W==N==2, so its exact head cannot later gain a
            // missing planned receipt while the failure no-effect cut is taken.
            if overwrite {
                backend.write_file(path, b"before").unwrap();
                assert_eq!(backend.read_file(path).unwrap(), b"before",
                    "healthy ordinary W2 seed must be readable before any fault");
            }
            let before =
                fixture.with_native(|native, _| {
                    let owner = native.metadata_primary_service(path).unwrap();
                    let metadata = owner.metadata_backend().unwrap();
                    let object = metadata
                        .get_object_by_path(&sifs_file_system_id(), path)
                        .unwrap();
                    if let Some(old) = &object {
                        let version = metadata
                            .get_version(&old.object_id, &old.version)
                            .unwrap()
                            .unwrap();
                        assert!(
                            version
                                .retention_grant(sinomo_runtime::dfs_history::HISTORY_MODULE_ID)
                                .is_none()
                        );
                        let durability = version.content_durability.as_ref().unwrap();
                        assert_eq!(durability.policy.min_commit_replicas, 2);
                        assert_eq!(durability.policy.desired_replicas, 2);
                        let receipts = metadata
                            .receipts_for_version(&old.object_id, &old.version)
                            .unwrap();
                        for target in &durability.desired_replica_node_ids {
                            assert!(old.current_locations.contains(target));
                            assert!(receipts.iter().any(|r| r.replica_node_id == *target
                                && r.content_hash == old.content_hash));
                        }
                    }
                    object
                });
            let denied = targets[1].clone();
            fixture.with_native(|native, _| {
                for route in [
                    sinomo_runtime::dfs::DFS_DATA_STAGE_BLOB_ROUTE,
                    sinomo_runtime::dfs::DFS_DATA_REPAIR_REPLICA_ROUTE,
                ] {
                    native.install_fault(DfsTestFaultRule {
                        source: None,
                        target: Some(denied.clone()),
                        route: Some(route.into()),
                        call_id: None,
                        origin: None,
                        remaining_hits: 32,
                        action: DfsTestFaultAction::BudgetExhausted,
                    });
                }
            });
            fixture.with_native(|native, _| {
                native.checkpoint_rpc_observation_window().unwrap();
            });
            // Content larger than one message is transferred to its named
            // holders before the change names them, on the routes denied here.
            let uncommitted =
                vec![0x5a_u8; sinomo_runtime::dfs::DFS_SINGLE_ROUND_CONTENT_MAX_BYTES as usize + 1];
            let started = Instant::now();
            let result = backend.write_file_with_deadline(
                path,
                &uncommitted,
                started + Duration::from_millis(300),
            );
            let completed_after = started.elapsed();
            // The real CLI adapter seals its RPC window before returning. Read
            // that exact verified checkpoint, not the now-empty current window.
            let (sealed_record_count, sealed_carriers) = fixture.with_native(|native, _| {
                let output = data_dir.root().join("ordinary-write-native-carriers.json");
                let count = native.export_latest_rpc_observation_checkpoint(&output).unwrap();
                let records: Vec<String> = serde_json::from_slice(&fs::read(output).unwrap()).unwrap();
                assert_eq!(records.len(), count);
                (count, records)
            });
            let (after, prior_version, new_intents, raw) = fixture.with_native(|native, _| {
                let owner = native.metadata_primary_service(path).unwrap();
                let metadata = owner.metadata_backend().unwrap();
                let after = metadata
                    .get_object_by_path(&sifs_file_system_id(), path)
                    .unwrap();
                let version = before.as_ref().map(|old| {
                    metadata
                        .get_version(&old.object_id, &old.version)
                        .unwrap()
                        .unwrap()
                });
                let intents = metadata
                    .all_intents()
                    .unwrap()
                    .into_iter()
                    .filter(|intent| {
                        intent
                            .object_metadata
                            .as_ref()
                            .is_some_and(|object| object.path == path)
                            && before
                                .as_ref()
                                .is_none_or(|old| intent.target_version != old.version)
                    })
                    .collect::<Vec<_>>();
                let raw = native.rpc_observations();
                native.checkpoint_rpc_observation_window().unwrap();
                (after, version, intents, raw)
            });
            // The admitted ambiguous write still owns the browser FIFO. Read
            // the old immutable content through each actual recorded N target,
            // rather than claiming a queued browser read can pass that writer.
            let immutable_targets = prior_version.as_ref()
                .and_then(|version| version.content_durability.as_ref())
                .map(|durability| durability.desired_replica_node_ids.clone())
                .unwrap_or_default();
            let immutable_reads = if let Some(old) = &before {
                fixture.with_native(|native, _| immutable_targets.iter().map(|node| {
                    let result = native.client(node).and_then(|client| {
                        client.content().read_object_version(old.object_id.as_str(), old.version.as_str())
                            .map_err(|error| error.to_string())
                    });
                    (node.clone(), result)
                }).collect::<Vec<_>>())
            } else {
                Vec::new()
            };
            evidence(
                &data_dir,
                "ordinary-real-w2-threshold.json",
                serde_json::json!({
                    "qualification":"actual3 native providers/configuration+history owner, real W2N2 target denial after formation; ordinary SIFS API once; no fake row/ACK/provider",
                    "overwrite":overwrite,"actual_configured":configured,"actual_options":options,"denied_target":denied,
                    "before":before,"after":after,"prior_version":prior_version,"actual_new_intents":new_intents,
                    "result":result,"original_action_elapsed_nanos":completed_after.as_nanos(),"raw_native_carriers_debug":format!("{raw:#?}"),
                    "actual_cli_sealed_record_count":sealed_record_count,"actual_cli_sealed_carriers_debug":sealed_carriers,
                    "actual_old_recorded_targets":immutable_targets,
                    "actual_old_immutable_reads_on_recorded_targets":immutable_reads,
                    "read_qualification":"normal healthy seed read completed before fault; post-ambiguity exact old content read physically on both named N targets, not queued browser-read availability",
                }),
            );
            assert!(result.is_err(), "single-file success must prove actual W2");
            assert_eq!(
                new_intents.len(),
                1,
                "the actual new native write intent must reach guarded W2 staging"
            );
            assert_eq!(new_intents[0].policy.min_commit_replicas, 2);
            assert_eq!(new_intents[0].policy.desired_replicas, 2);
            assert_ne!(
                new_intents[0].status,
                sinomo_runtime::dfs::DfsWriteIntentStatus::Committed
            );
            assert_eq!(
                new_intents[0]
                    .desired_replica_node_ids
                    .iter()
                    .cloned()
                    .collect::<BTreeSet<_>>(),
                targets.iter().cloned().collect()
            );
            let denied_target = format!("target: Id({:?})", denied.as_str());
            let data_routes = [sinomo_runtime::dfs::DFS_DATA_STAGE_BLOB_ROUTE,
                sinomo_runtime::dfs::DFS_DATA_REPAIR_REPLICA_ROUTE]
                .map(|route| format!("route: {route:?}"));
            assert!(sealed_carriers.iter().any(|event| event.contains(&denied_target)
                && data_routes.iter().any(|route| event.contains(route))
                && event.contains("phase: EndedWithoutResponse")
                && event.contains("outcome_error: Some(")
                && event.contains("shared DFS test before-dispatch fault")
                && event.contains("delivery_state: DefinitelyNotSent")
                && event.contains("bounded injected carrier failure")),
                "actual named-target data carrier must hit the bounded before-dispatch fault, not merely exhaust the caller budget");
            assert_eq!(
                after, before,
                "failure cannot create a head or replace any previous metadata"
            );
            if let Some(old) = &before {
                let after = after.as_ref().unwrap();
                assert_eq!(after.version, old.version);
                assert_eq!(after.content_hash, old.content_hash);
                assert_eq!(after.content_size_bytes, old.content_size_bytes);
                assert_eq!(immutable_targets.len(), 2);
                assert_eq!(immutable_targets.iter().cloned().collect::<BTreeSet<_>>(),
                    targets.iter().cloned().collect());
                assert_eq!(immutable_reads.len(), immutable_targets.len());
                assert_eq!(immutable_reads.iter().map(|(node, _)| node.clone()).collect::<BTreeSet<_>>(),
                    targets.iter().cloned().collect());
                for (node, read) in &immutable_reads {
                    let (manifest, bytes) = read.as_ref().unwrap_or_else(|error|
                        panic!("actual old immutable content on {node}: {error}"));
                    assert_eq!(manifest.object_id, old.object_id.as_str());
                    assert_eq!(Some(manifest.content_hash.as_str()), old.content_hash.as_deref());
                    assert_eq!(Some(manifest.size_bytes), old.content_size_bytes);
                    assert_eq!(bytes.as_slice(), b"before");
                }
                assert!(
                    prior_version
                        .unwrap()
                        .retention_grant(sinomo_runtime::dfs_history::HISTORY_MODULE_ID)
                        .is_none(),
                    "a failed overwrite cannot trigger its retention rule"
                );
            }
        }
    }

    #[test]
    fn expired_detached_send_budget_does_not_misreport_committed_mutation() {
        let root = temp_sifs_data_dir("committed-mutation-detached-send-deadline");
        let data_dir = SinomoDataDir::new(&root);
        let _native_data_dir = crate::native_test_fixture::NativeCliFixture::start(&data_dir);
        let backend = SifsFileManagerBackend::open(&data_dir).expect("SIFS backend");

        backend
            .publish_metadata_after_mutation_with_deadline(Some(
                Instant::now() - Duration::from_millis(1),
            ))
            .expect("expired follow-up budget must not fail a committed mutation");
    }

    fn healthy_connectivity_record(
        source: &NodeId,
        target: &NodeId,
        latency_ms: u64,
    ) -> network::ClusterConnectivityRecord {
        connectivity_record(
            source,
            target,
            network::ClusterConnectivityState::Healthy,
            Some(latency_ms),
        )
    }

    fn connectivity_record(
        source: &NodeId,
        target: &NodeId,
        state: network::ClusterConnectivityState,
        latency_ms: Option<u64>,
    ) -> network::ClusterConnectivityRecord {
        let now = time::OffsetDateTime::now_utc();
        network::ClusterConnectivityRecord {
            cluster_id: sinomo_runtime::node::ClusterId::from_legacy_named(
                "cluster_sifs_replica_rank",
            )
            .expect("cluster"),
            source_node_id: source.clone(),
            target_node_id: target.clone(),
            endpoint_id: network::ClusterEndpointId::from_legacy_named(format!(
                "endpoint_sifs_replica_rank_{target}"
            ))
            .expect("endpoint"),
            transport: sinomo_runtime::core::ClusterTransportKind::LanTcp,
            address: format!("{target}:21353"),
            state,
            latency_ms,
            consecutive_failures: 0,
            last_success_at: None,
            last_failure_at: None,
            failure_reason: None,
            observed_at: now,
            expires_at: now + time::Duration::seconds(600),
        }
    }

    fn connectivity_endpoint(
        record: &network::ClusterConnectivityRecord,
    ) -> sinomo_runtime::core::ClusterEndpointRecord {
        sinomo_runtime::core::ClusterEndpointRecord {
            endpoint_id: record.endpoint_id.clone(),
            node_id: record.target_node_id.clone(),
            transport: record.transport.clone(),
            address: record.address.clone(),
            source: sinomo_runtime::core::ClusterEndpointSource::Static,
            privacy: sinomo_runtime::core::ClusterEndpointPrivacy::Lan,
            priority: 0,
            last_observed_latency_ms: record
                .latency_ms
                .and_then(|latency| latency.try_into().ok()),
        }
    }

    fn placement_node_preview(node_id: NodeId, required: bool) -> DfsPlacementNodePreview {
        DfsPlacementNodePreview {
            node_id,
            zone: None,
            capacity_weight: 1,
            accepts_content: true,
            reachability: DfsPlacementNodeReachability::Unknown,
            current_replica: false,
            desired_replica: false,
            preferred_for_commit: false,
            required,
            forbidden: false,
            storage_health: None,
            storage_freshness: None,
            usable_capacity_bytes: None,
            reserved_free_bytes: None,
            path_state: None,
            path_latency_micros: None,
            path_throughput_bytes_per_second: None,
            path_metering: None,
            observation_freshness: None,
            explanation: String::new(),
        }
    }

    fn seed_observation_cluster(data_dir: &SinomoDataDir) -> Vec<DfsMetadataShardConfig> {
        let name = format!("cli-observation-{}", sinomo_runtime::core::Id::generate());
        let (runtime, node) =
            sinomo_runtime::dfs::test_support::DfsTestRuntime::start_single_node_in_data_dir(
                &name,
                data_dir.clone(),
            )
            .expect("normal current DFS owner and guarded genesis");
        let shards = runtime
            .metadata_shards()
            .expect("actual committed native assignments");
        let published = publish_actual_native_catalog(&runtime, &node);
        assert_eq!(snapshot_metadata_shards(&published.value), shards);
        runtime
            .close()
            .expect("actual current fixture closes and retains its durable volume");
        shards
    }

    fn metadata_journal_heads(
        data_dir: &SinomoDataDir,
        shards: &[DfsMetadataShardConfig],
    ) -> Vec<(String, sinomo_runtime::dfs::DfsMetadataPrefixProof)> {
        shards
            .iter()
            .map(|shard| {
                let id = sinomo_runtime::dfs::DfsMetadataShardId::new(&shard.shard_id);
                let backend = sinomo_runtime::dfs::LocalSobjMetadataBackend::open_for_inspection(
                    id.clone(),
                    sinomo_runtime::dfs::local_dfs_metadata_shard_path(data_dir, &id),
                )
                .expect("open current journal for observation");
                let head =
                    sinomo_runtime::dfs::DfsMetadataBackend::metadata_prefix_proof(&backend, &id)
                        .expect("read durable journal identity")
                        .expect("seeded shard has an exact journal prefix");
                (shard.shard_id.clone(), head)
            })
            .collect()
    }

    fn temp_sifs_data_dir(name: &str) -> sinomo_testdir::TestDir {
        sinomo_testdir::TestDir::new(&format!("sinomo-tui-sifs-file-manager-{name}"))
    }
}

#[cfg(test)]
#[path = "sifs_file_manager/damage_expectation_tests.rs"]
mod damage_expectation_tests;

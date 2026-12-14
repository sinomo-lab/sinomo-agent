//! Networked DFS service state, outcome, event, and pending-state types.

mod namespace;
mod writes;
pub(crate) use writes::{DfsSingleRoundSupport, DfsWriteState};
mod reads;
pub(crate) use reads::DfsReadState;
mod replication;
pub(crate) use replication::{DfsReplicationState, RoutedReplicaProjection};

pub(crate) use namespace::{DfsNamespaceExecution, NamespaceReadSet};

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sinomo_core::node::NodeId;

use crate::metadata_keys::normalize_posix_path as normalize_metadata_posix_path;
use crate::posix_path::parent_posix_path;
use crate::transfer::{PendingNetworkedRead, PendingNetworkedWrite};
use crate::{
    DfsBulkReadItemResponse, DfsControlPlaneKvClient, DfsDistributedWriteCommand,
    DfsDistributedWriteResult, DfsError, DfsFileSystemConfig, DfsFileSystemId, DfsMessageResponse,
    DfsMetadataBackend, DfsMetadataShardConfig, DfsMetadataShardId, DfsMetadataStore,
    DfsNamespaceRequestRecord, DfsNamespaceResult, DfsObjectId, DfsObjectMetadata,
    DfsOutboundAttachment, DfsPendingNamespaceRequestPageCursor, DfsPosixCoordinationResult,
    DfsReadData, DfsReadRangeData, DfsReadResult, DfsStableNamespaceOperationReconciliation,
    DfsStableWriteOperationReconciliation, DfsVersion, DistributedEventualCoordinator,
    DistributedRepairJob, LocalContentStore, ObjectVersionReader, ResidentLocalMetadataShardLease,
    ResidentLocalShardedMetadataBackendLease,
};

pub(crate) const DFS_REMOTE_READ_RETRY_DELAY: Duration = Duration::from_secs(1);
pub(crate) const DFS_METADATA_HYDRATE_OBJECT_PAGE_SIZE: usize = 4096;
pub(crate) const DFS_METADATA_OBJECT_VERSION_PAGE_SIZE: usize = 1024;
pub(crate) const DFS_METADATA_OBJECT_INTENT_PAGE_SIZE: usize = 1024;
pub(crate) const DFS_METADATA_OBJECT_RECEIPT_PAGE_SIZE: usize = 1024;

pub(crate) const DFS_DEFERRED_PARENT_TOUCH_DRAIN_LIMIT: usize = 8;

/// Transient namespace objects indexed by their direct parent directory.
///
/// Membership is established only after `add_transient_object_metadata` has
/// compared the object with durable metadata. Directory reads can therefore
/// decide whether an overlay merge is needed without scanning every in-flight
/// object or issuing another backend lookup for each candidate.
#[derive(Debug, Default)]
pub(crate) struct TransientMetadataObjectIndex {
    object_ids: BTreeSet<DfsObjectId>,
    parent_by_object_id: BTreeMap<DfsObjectId, (DfsFileSystemId, String)>,
    object_ids_by_parent: BTreeMap<DfsFileSystemId, BTreeMap<String, BTreeSet<DfsObjectId>>>,
}

impl TransientMetadataObjectIndex {
    pub(crate) fn insert_object(&mut self, object: &DfsObjectMetadata) {
        self.remove(&object.object_id);
        self.object_ids.insert(object.object_id.clone());
        let normalized_path = normalize_metadata_posix_path(&object.path);
        let Some(parent) = parent_posix_path(&normalized_path) else {
            return;
        };
        self.parent_by_object_id.insert(
            object.object_id.clone(),
            (object.file_system_id.clone(), parent.clone()),
        );
        self.object_ids_by_parent
            .entry(object.file_system_id.clone())
            .or_default()
            .entry(parent)
            .or_default()
            .insert(object.object_id.clone());
    }

    pub(crate) fn remove(&mut self, object_id: &DfsObjectId) -> bool {
        let removed = self.object_ids.remove(object_id);
        let Some((file_system_id, parent)) = self.parent_by_object_id.remove(object_id) else {
            return removed;
        };
        let remove_file_system = self
            .object_ids_by_parent
            .get_mut(&file_system_id)
            .is_some_and(|parents| {
                let remove_parent = parents.get_mut(&parent).is_some_and(|object_ids| {
                    object_ids.remove(object_id);
                    object_ids.is_empty()
                });
                if remove_parent {
                    parents.remove(&parent);
                }
                parents.is_empty()
            });
        if remove_file_system {
            self.object_ids_by_parent.remove(&file_system_id);
        }
        removed
    }

    pub(crate) fn clear(&mut self) {
        self.object_ids.clear();
        self.parent_by_object_id.clear();
        self.object_ids_by_parent.clear();
    }

    pub(crate) fn contains(&self, object_id: &DfsObjectId) -> bool {
        self.object_ids.contains(object_id)
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.object_ids.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.object_ids.len()
    }

    pub(crate) fn child_object_ids(
        &self,
        file_system_id: &DfsFileSystemId,
        parent: &str,
    ) -> Option<&BTreeSet<DfsObjectId>> {
        let parent = normalize_metadata_posix_path(parent);
        self.object_ids_by_parent.get(file_system_id)?.get(&parent)
    }
}

/// The budget of a request whose caller set none. DFS adds no deadline of its
/// own: such a request ends on its answer, a definite failure, the network's
/// verdict or cancellation. A caller that wants a bound passes its own budget,
/// which travels with the request to the node serving it.
pub const DFS_NO_CALLER_BUDGET: Option<Duration> = None;
/// Nested coordination depth (serving a namespace request while settling
/// another) beyond which new coordination rejects as Busy instead of growing
/// the stack.
pub(crate) const DFS_MAX_NESTED_NAMESPACE_COORDINATION_DEPTH: usize = 8;
/// Journal batches a primary ships in one routed-operation response.
pub const DFS_ROUTED_RESPONSE_JOURNAL_BATCH_LIMIT: usize = 16;
/// Journal batches a primary ships in one normal routed-write response.
///
/// Normal SIFS writes are on the app-visible critical path and must not turn a
/// commit response into a historical replica catch-up sweep. The batch remains
/// contiguous from the requester's cursor so replay stays correct; background
/// replication and explicit sync operations continue catch-up beyond it.
pub(crate) const DFS_ROUTED_WRITE_RESPONSE_JOURNAL_BATCH_LIMIT: usize = 1;
/// Journal batches a namespace primary ships in one foreground namespace
/// response. Replicas receive the rest through ordinary journal replication,
/// so keep the first response small enough to return promptly on deep
/// real-cluster journals.
pub const DFS_ROUTED_NAMESPACE_RESPONSE_JOURNAL_BATCH_LIMIT: usize = 1;
/// Maximum journal entries packed into one foreground namespace response
/// batch. Namespace catch-up is latency-sensitive and benefits from denser
/// packing than ordinary replication, while the encoded-byte cap below keeps
/// the response bounded.
pub(crate) const DFS_ROUTED_NAMESPACE_RESPONSE_JOURNAL_ENTRY_LIMIT: usize = 2048;
/// Maximum encoded bytes in one foreground namespace response journal batch.
pub(crate) const DFS_ROUTED_NAMESPACE_RESPONSE_JOURNAL_BYTE_LIMIT: usize =
    crate::DEFAULT_METADATA_JOURNAL_BATCH_BYTE_LIMIT;

pub(crate) const DFS_DATA_PLANE_MESSAGE_DRAIN_MAX_PASSES: usize = 64;

/// Process-local guard registry for paths owned by running cross-shard jobs.
///
/// Metadata backends remain the durable source of truth. This registry is the
/// live admission projection shared by every request shell borrowing the same
/// resident backend generation, so a global rename/hardlink job cannot become
/// invisible to an already-open exact-shard lane.
#[derive(Clone, Debug, Eq, PartialEq)]
struct DfsCrossShardNamespaceJobLock {
    shard_id: Option<DfsMetadataShardId>,
    file_system_id: DfsFileSystemId,
    paths: Vec<String>,
}

pub(crate) trait IntoCrossShardNamespaceLockPaths {
    fn into_lock_paths(self) -> Vec<String>;
}

impl IntoCrossShardNamespaceLockPaths for String {
    fn into_lock_paths(self) -> Vec<String> {
        vec![self]
    }
}

impl IntoCrossShardNamespaceLockPaths for Vec<String> {
    fn into_lock_paths(self) -> Vec<String> {
        self
    }
}

/// The paths a cross-shard namespace job fences while it runs, or `None` for
/// a job kind that fences no path.
pub(crate) fn cross_shard_namespace_job_guard_paths(
    job: &crate::DfsNamespaceJobRecord,
) -> Option<Vec<String>> {
    use crate::DfsNamespaceJobKind;
    if !matches!(
        job.kind,
        DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries
            | DfsNamespaceJobKind::HardlinkAcrossShardPrimaries
            | DfsNamespaceJobKind::HardlinkAliasMutationAcrossShardPrimaries
            | DfsNamespaceJobKind::HardlinkTargetFenceAcrossShardPrimary
            | DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries
    ) {
        return None;
    }
    let mut paths = vec![job.root_path.clone()];
    if job.kind == DfsNamespaceJobKind::HardlinkAliasMutationAcrossShardPrimaries
        && let Some(target_path) = job.target_path.as_ref()
        && target_path != &job.root_path
    {
        paths.push(target_path.clone());
    }
    Some(paths)
}

#[derive(Clone, Debug, Default)]
pub(crate) struct DfsCrossShardNamespaceLockRegistry {
    /// Job identity is the ownership boundary. A delayed terminal update for
    /// one job must not remove a newer job's guard merely because both jobs
    /// use the same path.
    locks_by_job: Arc<Mutex<BTreeMap<String, DfsCrossShardNamespaceJobLock>>>,
    /// The requests each lock refused that wait on another node for its end
    /// (see `maintenance/guard_waits.rs`). Taken only while `locks_by_job`
    /// is held, so a lock's end and a new record of it are ordered.
    refused: Arc<Mutex<BTreeMap<String, crate::maintenance::guard_waits::DfsRefusedRequests>>>,
}

impl DfsCrossShardNamespaceLockRegistry {
    pub(crate) fn replace_jobs<P>(
        &self,
        locks: impl IntoIterator<Item = (Option<DfsMetadataShardId>, String, DfsFileSystemId, P)>,
    ) where
        P: IntoCrossShardNamespaceLockPaths,
    {
        self.replace_jobs_keeping_shards(locks, &BTreeSet::new());
    }

    /// [`Self::replace_jobs`] for a scan that could not read the `kept`
    /// shards (their copies are closed for storage): their guards stay as
    /// replica ingest and snapshot install left them, and every other guard
    /// is replaced by `locks`.
    pub(crate) fn replace_jobs_keeping_shards<P>(
        &self,
        locks: impl IntoIterator<Item = (Option<DfsMetadataShardId>, String, DfsFileSystemId, P)>,
        kept: &BTreeSet<DfsMetadataShardId>,
    ) where
        P: IntoCrossShardNamespaceLockPaths,
    {
        let mut current = self
            .locks_by_job
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let before = current.keys().cloned().collect::<BTreeSet<_>>();
        current.retain(|_, lock| lock.shard_id.as_ref().is_some_and(|shard| kept.contains(shard)));
        current.extend(
            locks
                .into_iter()
                .map(|(shard_id, job_id, file_system_id, paths)| {
                    (
                        job_id,
                        DfsCrossShardNamespaceJobLock {
                            shard_id,
                            file_system_id,
                            paths: paths.into_lock_paths(),
                        },
                    )
                }),
        );
        let ended = self.take_refused_of_ended(&current, before);
        drop(current);
        crate::maintenance::guard_waits::guard_ended(ended);
    }

    /// The refused requests of the locks among `before` that `current` no
    /// longer holds. The caller holds `current`'s lock and reports them once
    /// it has released it.
    fn take_refused_of_ended(
        &self,
        current: &BTreeMap<String, DfsCrossShardNamespaceJobLock>,
        before: BTreeSet<String>,
    ) -> Vec<crate::maintenance::guard_waits::DfsRefusedRequest> {
        let mut refused = self
            .refused
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        before
            .into_iter()
            .filter(|job_id| !current.contains_key(job_id))
            .inspect(|_job_id| {
                #[cfg(test)]
                crate::maintenance::guard_waits::note_guard_end_for_test(format!("lock:{_job_id}"));
            })
            .filter_map(|job_id| refused.remove(&job_id))
            .flat_map(BTreeMap::into_values)
            .collect()
    }

    /// Record `request`, which the lock of `job_id` refused, so that lock's
    /// end reports it. A lock no longer held hands the request back: it has
    /// ended, and the caller reports it now.
    pub(crate) fn record_refused(
        &self,
        job_id: &str,
        request: crate::maintenance::guard_waits::DfsRefusedRequest,
    ) -> Result<(), crate::maintenance::guard_waits::DfsRefusedRequest> {
        let current = self
            .locks_by_job
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !current.contains_key(job_id) {
            return Err(request);
        }
        self.refused
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entry(job_id.to_owned())
            .or_default()
            .insert(request.key(), request);
        Ok(())
    }

    pub(crate) fn replace_shard_jobs<P>(
        &self,
        shard_id: &DfsMetadataShardId,
        locks: impl IntoIterator<Item = (String, DfsFileSystemId, P)>,
    ) where
        P: IntoCrossShardNamespaceLockPaths,
    {
        let mut current = self
            .locks_by_job
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let before = current.keys().cloned().collect::<BTreeSet<_>>();
        current.retain(|_, lock| lock.shard_id.as_ref() != Some(shard_id));
        current.extend(locks.into_iter().map(|(job_id, file_system_id, paths)| {
            (
                job_id,
                DfsCrossShardNamespaceJobLock {
                    shard_id: Some(shard_id.clone()),
                    file_system_id,
                    paths: paths.into_lock_paths(),
                },
            )
        }));
        let ended = self.take_refused_of_ended(&current, before);
        drop(current);
        crate::maintenance::guard_waits::guard_ended(ended);
    }

    pub(crate) fn upsert_job<P>(
        &self,
        shard_id: Option<DfsMetadataShardId>,
        job_id: String,
        file_system_id: DfsFileSystemId,
        paths: P,
    ) where
        P: IntoCrossShardNamespaceLockPaths,
    {
        self.locks_by_job
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(
                job_id,
                DfsCrossShardNamespaceJobLock {
                    shard_id,
                    file_system_id,
                    paths: paths.into_lock_paths(),
                },
            );
    }

    pub(crate) fn remove_job(&self, job_id: &str) {
        let mut current = self
            .locks_by_job
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if current.remove(job_id).is_none() {
            return;
        }
        let ended = self.take_refused_of_ended(&current, BTreeSet::from([job_id.to_owned()]));
        drop(current);
        crate::maintenance::guard_waits::guard_ended(ended);
    }

    /// Apply one durable job record: a running guarded job holds its paths,
    /// and any later status releases them.
    pub(crate) fn observe_job(
        &self,
        shard_id: Option<DfsMetadataShardId>,
        job: &crate::DfsNamespaceJobRecord,
    ) {
        let Some(paths) = cross_shard_namespace_job_guard_paths(job) else {
            return;
        };
        if job.status == crate::DfsNamespaceJobStatus::Running {
            self.upsert_job(
                shard_id,
                job.job_id.clone(),
                job.file_system_id.clone(),
                paths,
            );
        } else {
            self.remove_job(&job.job_id);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.locks_by_job
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        let current = self
            .locks_by_job
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        current
            .values()
            .flat_map(|lock| {
                lock.paths
                    .iter()
                    .map(|path| (&lock.file_system_id, path.as_str()))
            })
            .collect::<BTreeSet<_>>()
            .len()
    }

    /// Existing reservation identities overlapping an admitted mutation path.
    /// Callers must verify any exemption against the original durable job;
    /// this query grants neither a writer nor a generic guard bypass.
    pub(crate) fn overlapping_job_ids(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
    ) -> Vec<String> {
        self.locks_by_job
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .filter(|(_, lock)| {
                lock.file_system_id == *file_system_id && lock.paths.iter().any(|locked| {
                    crate::posix_path::posix_path_is_at_or_under_prefix(path, locked)
                        || crate::posix_path::posix_path_is_at_or_under_prefix(locked, path)
                })
            })
            .map(|(job_id, _)| job_id.clone())
            .collect()
    }

    pub(crate) fn blocks(&self, file_system_id: &DfsFileSystemId, path: &str) -> bool {
        self.blocks_except_verified_job(file_system_id, path, None)
    }

    /// The guard rule for a lookup of one path: `LookupPath`, `LookupPaths`
    /// and the stat queries path resolution uses. A lookup at or under a
    /// moving path is refused. A lookup of a directory that merely contains a
    /// moving entry passes: the move publishes that directory's times and
    /// counts as whole committed rows, so the reader sees the row before or
    /// after such a publication and never the moving entry itself. Listings
    /// and mutations keep the two-way rule of [`Self::blocks`], which also
    /// refuses an ancestor of a moving path.
    pub(crate) fn blocks_lookup(&self, file_system_id: &DfsFileSystemId, path: &str) -> bool {
        self.blocks_lookup_except_verified_job(file_system_id, path, None)
    }

    /// [`Self::blocks_lookup`] with the read exemption of
    /// [`Self::blocks_except_verified_job`].
    pub(crate) fn blocks_lookup_except_verified_job(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
        verified: Option<(&str, &DfsMetadataShardId, &str)>,
    ) -> bool {
        self.blocks_with(file_system_id, path, verified, false)
    }

    /// The caller has authenticated the current coordinator and checked the
    /// recorded Running job and read footprint. This filters only that job's
    /// read reservation; every other guard and every mutation check remains.
    pub(crate) fn blocks_except_verified_job(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
        verified: Option<(&str, &DfsMetadataShardId, &str)>,
    ) -> bool {
        self.blocks_with(file_system_id, path, verified, true)
    }

    fn blocks_with(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
        verified: Option<(&str, &DfsMetadataShardId, &str)>,
        ancestors: bool,
    ) -> bool {
        !self
            .blocking_with(file_system_id, path, verified, ancestors)
            .is_empty()
    }

    /// The jobs whose locks [`Self::blocks`] finds on `path`, with the shard
    /// of each.
    pub(crate) fn blocking_jobs(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
        lookup: bool,
    ) -> Vec<(String, Option<DfsMetadataShardId>)> {
        self.blocking_with(file_system_id, path, None, !lookup)
    }

    fn blocking_with(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
        verified: Option<(&str, &DfsMetadataShardId, &str)>,
        ancestors: bool,
    ) -> Vec<(String, Option<DfsMetadataShardId>)> {
        self.locks_by_job
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .filter(|(job_id, lock)| {
                lock.file_system_id == *file_system_id
                    && !verified.is_some_and(|(expected_job, shard, root)| {
                        job_id.as_str() == expected_job
                            && lock.shard_id.as_ref() == Some(shard)
                            && lock.paths.len() == 1
                            && lock.paths[0] == root
                            && crate::posix_path::posix_path_is_at_or_under_prefix(path, root)
                    })
                    && lock.paths.iter().any(|locked_path| {
                        crate::posix_path::posix_path_is_at_or_under_prefix(path, locked_path)
                            || (ancestors
                                && crate::posix_path::posix_path_is_at_or_under_prefix(
                                    locked_path,
                                    path,
                                ))
                    })
            })
            .map(|(job_id, lock)| (job_id.clone(), lock.shard_id.clone()))
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn shares_state_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.locks_by_job, &other.locks_by_job)
    }
}

/// Immutable control-plane inputs reused by the local planning portion of one
/// routed namespace command.
///
/// The request has already compared its sender's shard stamps with the
/// receiver's current committed view. Keeping that exact view through path
/// planning, placement resolution, and prepare avoids repeatedly collecting
/// and decoding cluster-KV state during the same operation. General authority
/// lookups deliberately do not consult this context: explicit refresh and
/// reentrant routed requests must always begin from a fresh committed view.
#[derive(Clone, Debug)]
pub(crate) struct DfsNamespaceOperationContext {
    pub(crate) file_system_id: DfsFileSystemId,
    pub(crate) shards: Vec<DfsMetadataShardConfig>,
    pub(crate) placement_config: Option<DfsFileSystemConfig>,
}

/// Wakes one blocked wait when a cancellation source it registered on fires.
/// It may run more than once and on any thread, so it must be cheap.
pub(crate) type DfsCancellationWaker = Arc<dyn Fn() + Send + Sync>;

/// The waits currently registered on one cancellation source.
#[derive(Default)]
pub(crate) struct DfsCancellationWakers {
    registered: Mutex<(u64, BTreeMap<u64, DfsCancellationWaker>)>,
}

impl std::fmt::Debug for DfsCancellationWakers {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let registered = self
            .registered
            .lock()
            .map(|registered| registered.1.len())
            .unwrap_or_default();
        formatter
            .debug_struct("DfsCancellationWakers")
            .field("registered", &registered)
            .finish()
    }
}

impl DfsCancellationWakers {
    fn register(self: &Arc<Self>, waker: &DfsCancellationWaker) -> (Arc<Self>, u64) {
        let mut registered = self
            .registered
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        registered.0 = registered.0.wrapping_add(1);
        let id = registered.0;
        registered.1.insert(id, Arc::clone(waker));
        (Arc::clone(self), id)
    }

    fn unregister(&self, id: u64) {
        self.registered
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .1
            .remove(&id);
    }

    /// Wake every registered wait. Wakers run after the registry lock drops.
    fn wake_all(&self) {
        let wakers = self
            .registered
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .1
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for waker in wakers {
            waker();
        }
    }
}

/// An owner-advanced generation. A flag created from an older value is
/// cancelled once the owner advances it.
#[derive(Debug, Default)]
pub(crate) struct DfsCancellationGeneration {
    value: AtomicU64,
    wakers: Arc<DfsCancellationWakers>,
}

impl DfsCancellationGeneration {
    pub(crate) fn current(&self) -> u64 {
        self.value.load(Ordering::Acquire)
    }

    /// Advance the generation, then wake every wait registered on a flag that
    /// observes it.
    pub(crate) fn advance(&self) {
        self.value.fetch_add(1, Ordering::AcqRel);
        self.wakers.wake_all();
    }
}

/// Keeps one waker registered on every source of a flag until dropped.
#[must_use = "dropping the registration unregisters the waker"]
pub(crate) struct DfsCancellationWakerRegistration(Vec<(Arc<DfsCancellationWakers>, u64)>);

impl Drop for DfsCancellationWakerRegistration {
    fn drop(&mut self) {
        for (wakers, id) in self.0.drain(..) {
            wakers.unregister(id);
        }
    }
}

/// Cooperative cancellation handle for a [`NetworkedDfsService`]. Cloneable and
/// thread-safe: a caller keeps one clone, hands the service the other, and flips
/// it when a budgeted operation gives up (e.g. a degraded cluster link on a
/// mobile device — a normal operating state, not an exceptional one). The
/// service's distributed wait/retry loops observe the flag and return
/// [`DfsError::Cancelled`] instead of running out their full network timeouts.
/// A blocking wait can also register a waker, so cancellation ends that wait
/// at once instead of at its next flag check.
#[derive(Clone, Debug, Default)]
pub struct DfsCancellationFlag {
    local: Arc<AtomicBool>,
    local_wakers: Arc<DfsCancellationWakers>,
    inherited: Arc<[DfsCancellationFlag]>,
    generation: Option<(Arc<DfsCancellationGeneration>, u64)>,
}

impl DfsCancellationFlag {
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a cancellation source which also observes every supplied source.
    ///
    /// The returned handle retains its own independently cancellable bit. This
    /// lets a mount add lifecycle cancellation without discarding a caller's
    /// pre-existing operation cancellation source.
    pub fn linked(inherited: impl IntoIterator<Item = DfsCancellationFlag>) -> DfsCancellationFlag {
        Self {
            local: Arc::new(AtomicBool::new(false)),
            local_wakers: Arc::default(),
            inherited: inherited.into_iter().collect::<Vec<_>>().into(),
            generation: None,
        }
    }

    /// Observe the existing owner's generation directly, including while a
    /// synchronous protocol wait prevents its async caller from being polled.
    pub(crate) fn after_generation_change(
        source: Arc<DfsCancellationGeneration>,
        observed: u64,
    ) -> Self {
        Self {
            generation: Some((source, observed)),
            ..Self::default()
        }
    }

    /// Request cancellation. Idempotent; already-running local work finishes,
    /// distributed waits and retries stop at their next flag check, and
    /// registered waits wake now.
    pub fn cancel(&self) {
        self.local.store(true, Ordering::Release);
        self.local_wakers.wake_all();
    }

    pub fn is_cancelled(&self) -> bool {
        self.local.load(Ordering::Acquire)
            || self.inherited.iter().any(DfsCancellationFlag::is_cancelled)
            || self
                .generation
                .as_ref()
                .is_some_and(|(source, observed)| source.current() != *observed)
    }

    /// Resolves once this flag or a source it observes is cancelled.
    pub(crate) async fn cancelled(&self) {
        let notify = Arc::new(tokio::sync::Notify::new());
        let wake = Arc::clone(&notify);
        let waker: DfsCancellationWaker = Arc::new(move || wake.notify_one());
        let _registration = self.register_waker(&waker);
        if self.is_cancelled() {
            return;
        }
        notify.notified().await;
    }

    /// Run `waker` whenever this flag or a source it observes is cancelled,
    /// until the returned registration drops.
    ///
    /// Register before a wait's final [`Self::is_cancelled`] check: a
    /// cancellation after registration always runs `waker`, and one before it
    /// is visible to that check.
    pub(crate) fn register_waker(
        &self,
        waker: &DfsCancellationWaker,
    ) -> DfsCancellationWakerRegistration {
        let mut registrations = Vec::new();
        self.register_waker_into(waker, &mut registrations);
        DfsCancellationWakerRegistration(registrations)
    }

    fn register_waker_into(
        &self,
        waker: &DfsCancellationWaker,
        registrations: &mut Vec<(Arc<DfsCancellationWakers>, u64)>,
    ) {
        registrations.push(self.local_wakers.register(waker));
        for inherited in self.inherited.iter() {
            inherited.register_waker_into(waker, registrations);
        }
        if let Some((source, _)) = &self.generation {
            registrations.push(source.wakers.register(waker));
        }
    }
}

/// One metadata capability temporarily attached to a DFS service.
///
/// Ordinary callers retain an owned backend. Daemon request lanes instead
/// attach a lease from the process-resident shard pool for the bounded request
/// which is about to run. Keeping that distinction behind `Deref` preserves
/// the existing backend call sites while making it impossible to open a second
/// authority-bearing backend merely to execute another shard concurrently.
pub(crate) enum DfsMetadataBackendOwner {
    Owned(Box<dyn DfsMetadataBackend>),
    ResidentShard(ResidentLocalMetadataShardLease),
    ResidentSharded(ResidentLocalShardedMetadataBackendLease),
}

impl std::fmt::Debug for DfsMetadataBackendOwner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Owned(backend) => formatter
                .debug_tuple("OwnedMetadataBackend")
                .field(backend)
                .finish(),
            Self::ResidentShard(lease) => lease.fmt(formatter),
            Self::ResidentSharded(lease) => lease.fmt(formatter),
        }
    }
}

impl Deref for DfsMetadataBackendOwner {
    type Target = dyn DfsMetadataBackend;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Owned(backend) => backend.as_ref(),
            Self::ResidentShard(lease) => &**lease,
            Self::ResidentSharded(lease) => &**lease,
        }
    }
}

impl DerefMut for DfsMetadataBackendOwner {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Owned(backend) => backend.as_mut(),
            Self::ResidentShard(lease) => &mut **lease,
            Self::ResidentSharded(lease) => &mut **lease,
        }
    }
}

impl AsRef<dyn DfsMetadataBackend> for DfsMetadataBackendOwner {
    fn as_ref(&self) -> &(dyn DfsMetadataBackend + 'static) {
        &**self
    }
}

impl AsMut<dyn DfsMetadataBackend> for DfsMetadataBackendOwner {
    fn as_mut(&mut self) -> &mut (dyn DfsMetadataBackend + 'static) {
        &mut **self
    }
}

impl DfsMetadataBackendOwner {
    /// The shards a several-shard resident lease holds. A service on such a
    /// lease treats every other shard as a node without its copy does.
    pub(crate) fn resident_selected_shard_ids(&self) -> Option<&BTreeSet<DfsMetadataShardId>> {
        match self {
            Self::ResidentSharded(lease) => lease.selected_shard_ids(),
            Self::Owned(_) | Self::ResidentShard(_) => None,
        }
    }

    pub(crate) fn resident_exact_shard_id(&self) -> Option<&DfsMetadataShardId> {
        match self {
            Self::ResidentShard(lease) => Some(lease.shard_id()),
            Self::Owned(_) | Self::ResidentSharded(_) => None,
        }
    }
}

/// Who runs a holder of admission's work again once a read it hands to the
/// host comes back. Without one, the read is sent and waited for in place.
#[derive(Debug, Default)]
pub(crate) struct DfsReadHandoff {
    /// The host runs this work again with the read's answer: a served
    /// namespace request, or a pending request maintenance recovers.
    pub(crate) host_reruns: bool,
    /// Maintenance sends the reads its work hands off, each as its owner's
    /// pending item: a job step's keyed by its job, a recovered pending
    /// request's by that request.
    pub(crate) maintenance_sends: bool,
    /// The job whose step maintenance runs now: a read the step hands off is
    /// that job's own, and the job runs again with its answer.
    pub(crate) job: Option<String>,
    /// The request maintenance recovers met its job claimed by another
    /// driver's step, or another request's running job at its paths: the
    /// request stays pending, and the claim's release, or a job's end on the
    /// node, marks it due.
    pub(crate) awaits_job_claim: bool,
    /// The job step that ran parked on a shard whose storage activated before
    /// the park was recorded: the job runs again first.
    pub(crate) rerun: bool,
    /// The reads this pass's work handed off, by owner, for the host to send
    /// once the pass has released admission.
    pub(crate) reads: Vec<(
        crate::read_handoff::DfsReadOwner,
        Box<crate::source_adoption::RemoteNamespacePhase>,
    )>,
}

/// Stateful networked DFS data-plane and metadata coordinator.
#[derive(Debug)]
pub struct NetworkedDfsService<T> {
    pub(crate) node_id: NodeId,
    pub(crate) metadata: DfsMetadataStore,
    pub(crate) tombstones_by_metadata_path: BTreeMap<(DfsFileSystemId, String), DfsObjectMetadata>,
    pub(crate) transient_metadata_object_ids: TransientMetadataObjectIndex,
    pub(crate) transient_metadata_predecessor_object_ids: BTreeMap<DfsObjectId, DfsObjectId>,
    pub(crate) content: LocalContentStore,
    pub(crate) coordinator: DistributedEventualCoordinator,
    pub(crate) control_plane: Option<Box<dyn DfsControlPlaneKvClient>>,
    /// Daemon-owned immutable placement evidence shared by request shells.
    /// Reads clone one `Arc`; collectors and filesystem probes never run here.
    pub(crate) placement_snapshot_cache: crate::DfsPlacementSnapshotCache,
    /// Object-scoped manual content pins known to this service generation.
    /// Pins are hard retention/placement constraints but remain distinct from
    /// the filesystem's configured W/N durability policy.
    pub(crate) content_pin_node_ids: BTreeMap<DfsObjectId, BTreeSet<NodeId>>,
    pub(crate) metadata_backend: Option<DfsMetadataBackendOwner>,
    pub(crate) metadata_lookup_cache:
        Mutex<BTreeMap<(DfsFileSystemId, String), Option<DfsObjectMetadata>>>,
    pub(crate) metadata_lookup_cache_depth: Mutex<usize>,
    /// Exact-path answers a shard authority gave this service during the
    /// active lookup-cache scope. It is kept apart from
    /// `metadata_lookup_cache`, which also holds this service's own store and
    /// planning overlay: a local row must never answer for the authority.
    /// Both maps share one scope and are cleared together.
    pub(crate) routed_lookup_cache:
        Mutex<BTreeMap<(DfsFileSystemId, String), Option<DfsObjectMetadata>>>,
    /// The shard routing cut of the read in progress, so its path walk
    /// resolves every component against the same snapshot as the read.
    pub(crate) read_shard_snapshot: Option<Vec<DfsMetadataShardConfig>>,
    /// Wall-clock starts for passive repair/fetch throughput observations.
    /// Retry ticks remain the durable scheduling clock; these instants are
    /// deliberately process-local measurement evidence only.
    pub(crate) passive_fetch_started_at: BTreeMap<(String, NodeId), Instant>,
    pub(crate) pending_routed_namespace_ops: BTreeMap<String, PendingRoutedNamespaceOp>,
    pub(crate) stable_namespace_reconciliation_results:
        BTreeMap<String, DfsStableNamespaceOperationReconciliation>,
    pub(crate) stable_namespace_reconciliation_targets: BTreeMap<String, NodeId>,
    pub(crate) namespace_execution: DfsNamespaceExecution,
    pub(crate) remote_namespace_phase: Option<Box<crate::source_adoption::RemoteNamespacePhase>>,
    /// SAME durable request retained across the existing host's remote-phase yield.
    pub(crate) pending_namespace_request_recovery: Option<Box<crate::DfsNamespaceRequestRecord>>,
    /// The job whose step yielded the remote phase that request carries: a
    /// failure of that phase runs the job again.
    pub(crate) pending_namespace_job_continuation: Option<String>,
    pub(crate) completed_remote_namespace_phases: BTreeMap<String, PendingRoutedNamespaceResult>,
    /// While a job phase is being sent: the record of the job's coordinator
    /// shard as this node holds it, which the phase's request carries.
    pub(crate) job_phase_coordinator_shard: Option<DfsMetadataShardConfig>,
    /// The request id of the phase or read whose answer, taken by this run,
    /// refused it as busy on another node: the run's park waits for that
    /// node's notice (see `maintenance/phase_resends.rs`).
    pub(crate) remote_busy_refusal: Option<String>,
    /// The job whose step claim this run's request waited for another
    /// driver to release: its re-run answers from that job's final state.
    pub(crate) awaited_namespace_job: Option<String>,
    /// The job step this service runs parked on an event that wakes its job.
    pub(crate) namespace_job_step_parked: bool,
    /// Answers to the reads a holder of admission sent to other nodes'
    /// primaries with its lanes and admission released, keyed by the request
    /// or job and the read; its re-run takes each in place of sending that
    /// read.
    pub(crate) answered_remote_reads: BTreeMap<
        String,
        std::result::Result<crate::source_adoption::CompletedRemoteTargetNamespacePhase, DfsError>,
    >,
    /// Answers to the source adoption calls this service's work handed to
    /// the host, keyed like `answered_remote_reads`; the re-run takes each.
    pub(crate) answered_source_adoption_calls: BTreeMap<
        String,
        std::result::Result<crate::source_adoption::DfsSourceAdoptionRpcResponse, DfsError>,
    >,
    /// Who runs this service's work again when a read it makes on another
    /// node's primary is handed to the host instead of waited for.
    pub(crate) read_handoff: DfsReadHandoff,
    /// Requests whose runs so far only yielded reads: their re-run is still
    /// the request's first execution.
    pub(crate) read_yield_fresh_requests: BTreeSet<(NodeId, String)>,
    /// The deadline a file sync's repair wait yielded with, for its re-run.
    pub(crate) file_sync_wait_deadline: Option<(
        crate::DfsObjectId,
        crate::DfsVersion,
        Option<std::time::Instant>,
    )>,
    pub(crate) prepared_remote_sources:
        BTreeMap<String, crate::source_adoption::PreparedSourceAdoption>,
    pub(crate) publication_execution: crate::publication_guard::DfsPublicationContextSlot,
    pub(crate) publication_provider: crate::publication_guard::DfsPublicationProviderSlot,
    pub(crate) source_adoption: crate::publication_guard::DfsSourceAdoptionContextSlot,
    /// In-memory round-robin cursor for bounded pending-request maintenance.
    /// Durable request status remains the recovery source of truth.
    pub(crate) pending_namespace_request_recovery_cursor:
        Option<DfsPendingNamespaceRequestPageCursor>,
    /// Advisory physical-page progress shared with the daemon cache owner so
    /// preemption or shell destruction cannot repeatedly rewind a settled prefix.
    pub(crate) write_intent_maintenance_scan:
        Arc<crate::metadata_intent_maintenance::DfsWriteIntentMaintenanceScanState>,
    /// Write intents another service of this node still serves: a shard
    /// lane's write service owns an unfinished routed write. This service's
    /// intent recovery leaves them to that service.
    pub(crate) foreign_live_write_intents: BTreeSet<String>,
    pub(crate) maintenance_progress: Arc<crate::maintenance::DfsMaintenanceProgressState>,
    pub(crate) routed_namespace_settle_depth: usize,
    pub(crate) cross_shard_namespace_locks: DfsCrossShardNamespaceLockRegistry,
    pub(crate) last_events: Vec<NetworkedDfsServiceEvent>,
    pub(crate) message_committed_work: DfsMessageCommittedWork,
    pub(crate) committed_work_tracker: Option<DfsCommittedWorkTracker>,
    pub(crate) transport: T,
    pub(crate) repair_retry_tick: u64,
    /// Request-local transports retain one sequence with their originating service.
    pub(crate) next_frame_id: Arc<AtomicU64>,
    pub(crate) next_message_id: Arc<AtomicU64>,
    pub(crate) next_request_id: u64,
    pub(crate) cancellation: Option<DfsCancellationFlag>,
    /// The mounted adapter call running on this service, which waits for a
    /// newer shard record with its mount's lock released.
    pub(crate) mounted_call: Option<Box<crate::mounted_call_replay::DfsMountedCallScope>>,
    /// A background pass runs on this service: a read that would wait for a
    /// newer shard record is parked instead.
    pub(crate) record_waits_parked: bool,
    /// An attribute read is in progress that plans again when a shard
    /// record it reads changes: its metadata queries follow their records.
    pub(crate) attribute_read_replans: bool,
    /// The re-send timer of that attribute read, carried across its runs
    /// while it waits for a shard whose answer it needs.
    pub(crate) attribute_read_resend: Option<crate::service_record_follow::DfsRecordFollowResend>,
    /// The node this requester runs on, for the network verdicts its held
    /// writes watch. `None` for a service that is not a node's requester.
    pub(crate) node_data_dir: Option<sinomo_core::local::SinomoDataDir>,
    /// The node whose maintenance sends this service's refused stages again
    /// (see `maintenance/stage_wakes.rs`). `None` for a service that serves
    /// no routed write on a shard lane.
    pub(crate) stage_wake_data_dir: Option<sinomo_core::local::SinomoDataDir>,
    /// Names this service's own membership-handoff acknowledgements when it
    /// names no node to share them with (see `service_sync/handoff_acks.rs`).
    pub(crate) handoff_ack_service: u64,
    /// The routed write a settle that is not a mounted call holds, and what
    /// watches it (see [`crate::held_write_watch`]).
    pub(crate) held_write: Option<(String, crate::held_write_watch::DfsHeldWriteWatch)>,
    /// For a client outside Main: Main's announcements of answers no owner
    /// claimed (see [`crate::held_write_watch`]).
    pub(crate) unclaimed_answers:
        Option<std::sync::Arc<dyn crate::held_write_watch::DfsUnclaimedAnswerSource>>,
    pub(crate) writes: DfsWriteState,
    pub(crate) reads: DfsReadState,
    pub(crate) replication: DfsReplicationState,
}

/// Result from serving one DFS message command through a networked service.
#[derive(Debug)]
pub struct DfsMessageProcessResult {
    pub response: DfsMessageResponse,
    pub attachment: Option<DfsOutboundAttachment>,
    pub events: Vec<NetworkedDfsServiceEvent>,
}

/// Durable work created while processing a DFS mutation scope.
///
/// This receipt is intentionally separate from response/observation events:
/// metadata may already be committed when response journal construction or
/// delivery fails. The daemon consumes these coalesced bits before unwrapping
/// an operation outcome, so every durable edge retains an owner.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DfsCommittedWork {
    pub publish_metadata: bool,
    pub repair_maintenance: bool,
    pub namespace_maintenance: bool,
    /// Durable namespace changes that semantic consumers can replay.
    pub semantic_changes: bool,
    pub metadata_replica_progress: bool,
    /// A replica ACK advanced the durable journal beyond its rebuildable table
    /// cursor. The daemon consumes this edge on the same resident shard and
    /// coalesces asynchronous materialization behind the response.
    pub metadata_materialization: bool,
}

impl DfsCommittedWork {
    /// Add the work edges `work` records to these.
    pub fn merge(&mut self, work: Self) {
        self.publish_metadata |= work.publish_metadata;
        self.repair_maintenance |= work.repair_maintenance;
        self.namespace_maintenance |= work.namespace_maintenance;
        self.semantic_changes |= work.semantic_changes;
        self.metadata_replica_progress |= work.metadata_replica_progress;
        self.metadata_materialization |= work.metadata_materialization;
    }
}

/// Backwards-compatible name for committed work produced by a served message.
pub type DfsMessageCommittedWork = DfsCommittedWork;

const DFS_COMMITTED_WORK_PUBLISH_METADATA: u8 = 1 << 0;
const DFS_COMMITTED_WORK_REPAIR_MAINTENANCE: u8 = 1 << 1;
const DFS_COMMITTED_WORK_NAMESPACE_MAINTENANCE: u8 = 1 << 2;
const DFS_COMMITTED_WORK_METADATA_REPLICA_PROGRESS: u8 = 1 << 3;
const DFS_COMMITTED_WORK_METADATA_MATERIALIZATION: u8 = 1 << 4;
const DFS_COMMITTED_WORK_SEMANTIC_CHANGES: u8 = 1 << 5;

/// Caller-retained committed-work receipt for cancellable DFS operations.
///
/// A maintenance future may be dropped after a synchronous backend mutation
/// reaches durability but before the future returns. Recording each edge in
/// this shared tracker at the mutation boundary lets the caller transfer the
/// exact coalesced work after the backend-bearing service generation is gone.
#[derive(Clone, Default)]
pub struct DfsCommittedWorkTracker {
    bits: Arc<AtomicU8>,
    /// Hands each recorded publication edge on at once, for a service no
    /// request shell or maintenance owner drains.
    emit: Option<Arc<dyn Fn(DfsCommittedWork) + Send + Sync>>,
}

impl std::fmt::Debug for DfsCommittedWorkTracker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DfsCommittedWorkTracker")
            .field("bits", &self.bits)
            .field("emits", &self.emit.is_some())
            .finish()
    }
}

impl DfsCommittedWorkTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// A tracker that also hands every publication edge to `emit` as it is
    /// recorded. Only publication is handed on: an effect's other follow-up
    /// work keeps its own owners.
    pub(crate) fn emitting(emit: Arc<dyn Fn(DfsCommittedWork) + Send + Sync>) -> Self {
        Self {
            bits: Arc::default(),
            emit: Some(emit),
        }
    }

    /// Hand on the publication a commit needs, when this tracker emits.
    pub(crate) fn emit_publication(&self) {
        if let Some(emit) = &self.emit {
            emit(DfsCommittedWork {
                publish_metadata: true,
                ..DfsCommittedWork::default()
            });
        }
    }

    pub(crate) fn record(&self, work: DfsCommittedWork) {
        let mut bits = 0;
        if work.publish_metadata {
            bits |= DFS_COMMITTED_WORK_PUBLISH_METADATA;
        }
        if work.repair_maintenance {
            bits |= DFS_COMMITTED_WORK_REPAIR_MAINTENANCE;
        }
        if work.namespace_maintenance {
            bits |= DFS_COMMITTED_WORK_NAMESPACE_MAINTENANCE;
        }
        if work.metadata_replica_progress {
            bits |= DFS_COMMITTED_WORK_METADATA_REPLICA_PROGRESS;
        }
        if work.metadata_materialization {
            bits |= DFS_COMMITTED_WORK_METADATA_MATERIALIZATION;
        }
        if work.semantic_changes {
            bits |= DFS_COMMITTED_WORK_SEMANTIC_CHANGES;
        }
        if bits != 0 {
            self.bits.fetch_or(bits, Ordering::Release);
        }
        if work.publish_metadata {
            self.emit_publication();
        }
    }

    pub fn take(&self) -> DfsCommittedWork {
        let bits = self.bits.swap(0, Ordering::AcqRel);
        DfsCommittedWork {
            publish_metadata: bits & DFS_COMMITTED_WORK_PUBLISH_METADATA != 0,
            repair_maintenance: bits & DFS_COMMITTED_WORK_REPAIR_MAINTENANCE != 0,
            namespace_maintenance: bits & DFS_COMMITTED_WORK_NAMESPACE_MAINTENANCE != 0,
            metadata_replica_progress: bits & DFS_COMMITTED_WORK_METADATA_REPLICA_PROGRESS != 0,
            metadata_materialization: bits & DFS_COMMITTED_WORK_METADATA_MATERIALIZATION != 0,
            semantic_changes: bits & DFS_COMMITTED_WORK_SEMANTIC_CHANGES != 0,
        }
    }
}

/// Outcome plus the durable-work receipt for one served DFS message.
#[derive(Debug)]
pub struct DfsMessageProcessReport {
    pub outcome: Result<DfsMessageProcessResult, DfsError>,
    pub committed_work: DfsMessageCommittedWork,
}

/// Result of a networked DFS write after the service has applied routing,
/// policy, and replica-receipt rules.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum NetworkedDfsWriteOutcome {
    Committed {
        intent_id: String,
        version: DfsVersion,
        content_hash: String,
        repair_jobs: Vec<DistributedRepairJob>,
    },
    Pending {
        intent_id: String,
        durable_receipts: usize,
        required_receipts: usize,
    },
}

/// Result of a full-object networked read, including freshness information for
/// confirmed or stale replicas.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum NetworkedDfsReadOutcome {
    Found {
        data: DfsReadData,
        freshness: NetworkedDfsReadFreshness,
    },
    NotConfirmed {
        object_id: DfsObjectId,
        version: DfsVersion,
        confirmed_locations: Vec<NodeId>,
        required_locations: Vec<NodeId>,
    },
    PendingReplication {
        object_id: DfsObjectId,
        version: DfsVersion,
        content_hash: Option<String>,
        current_locations: Vec<NodeId>,
    },
    NotFound,
}

/// Result of a ranged networked read, including freshness information for
/// confirmed or stale replicas.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum NetworkedDfsRangeReadOutcome {
    Found {
        data: DfsReadRangeData,
        freshness: NetworkedDfsReadFreshness,
    },
    NotConfirmed {
        object_id: DfsObjectId,
        version: DfsVersion,
        confirmed_locations: Vec<NodeId>,
        required_locations: Vec<NodeId>,
    },
    PendingReplication {
        object_id: DfsObjectId,
        version: DfsVersion,
        content_hash: Option<String>,
        current_locations: Vec<NodeId>,
    },
    NotFound,
}

pub(crate) struct NetworkedDfsReadStream {
    pub(crate) data: DfsReadData,
    pub(crate) total_size_bytes: u64,
    pub(crate) reader: ObjectVersionReader,
}

pub(crate) struct NetworkedDfsRangeReadStream {
    pub(crate) data: DfsReadRangeData,
    pub(crate) range_size_bytes: u64,
    pub(crate) reader: ObjectVersionReader,
}

pub(crate) enum NetworkedDfsReadStreamOutcome {
    Found(NetworkedDfsReadStream),
    PendingReplication,
    NotFound,
}

pub(crate) enum NetworkedDfsRangeReadStreamOutcome {
    Found(NetworkedDfsRangeReadStream),
    PendingReplication,
    NotFound,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StageBlobSendOutcome {
    pub(crate) sent: bool,
    pub(crate) last_error: Option<String>,
    pub(crate) delivery_state: Option<sinomo_core::network::NetworkDeliveryState>,
}

/// Freshness classification for read data returned by a networked DFS service.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum NetworkedDfsReadFreshness {
    Current,
    Confirmed {
        replica_node_ids: Vec<NodeId>,
    },
    Stale {
        current_version: DfsVersion,
        current_content_hash: Option<String>,
    },
}

/// Policy for handling a replicated-confirmed write that did not collect enough
/// receipts before its caller's timeout.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum DfsConfirmedTimeoutAction {
    KeepPending,
    Abort,
    DowngradeToEventual { min_commit_replicas: usize },
}

/// Result of applying a timeout policy to a replicated-confirmed write.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum DfsConfirmedTimeoutOutcome {
    Committed(NetworkedDfsWriteOutcome),
    StillPending {
        intent_id: String,
        durable_receipts: usize,
        required_receipts: usize,
    },
    Aborted {
        intent_id: String,
    },
    Downgraded(NetworkedDfsWriteOutcome),
}

/// Summary of state refreshed while reconciling a reconnected DFS node.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub struct DfsReconnectReconciliation {
    pub object_id: DfsObjectId,
    pub refreshed_receipts: usize,
    #[serde(default)]
    pub ignored_divergent_manifests: usize,
    pub missing_current: bool,
}

/// Result of trying to transfer local-owned object authority to a new owner.

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum PendingMetadataReplicationResponseKind {
    JournalBatch,
    SnapshotInstall,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PendingMetadataReplication {
    pub(crate) target_node_id: NodeId,
    pub(crate) shard_id: DfsMetadataShardId,
    pub(crate) next_after_sequence: u64,
    pub(crate) expected_response_kind: PendingMetadataReplicationResponseKind,
    pub(crate) verify_prefix_only: bool,
    /// Exact authority identity required before a prepared-prefix
    /// acknowledgement can count.
    pub(crate) required_authority_confirmation_id: Option<String>,
    pub(crate) created_at: Instant,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PendingMetadataAuthorityProbe {
    pub(crate) target_node_id: NodeId,
    pub(crate) confirmation_id: String,
    pub(crate) expected_shard: DfsMetadataShardConfig,
    pub(crate) expected_next_after_sequence: u64,
    /// The exact prefix the probe challenges; a member view in the reply
    /// must name it.
    pub(crate) expected_prefix: crate::DfsMetadataPrefixProof,
}

#[derive(Clone, Debug)]
pub(crate) struct OwnedRoutedFileAttachment(
    pub(crate) std::sync::Arc<crate::content_store::ContentStoreQuarantinedBlob>,
);

impl PartialEq for OwnedRoutedFileAttachment {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for OwnedRoutedFileAttachment {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PendingRoutedWrite {
    /// Stable requester identity for this routed write. Remote intent aliases
    /// point back to this key without cloning the full wire command.
    pub(crate) canonical_request_id: String,
    pub(crate) object_id: DfsObjectId,
    pub(crate) primary_node_id: NodeId,
    /// Exact committed shard assignment used to choose `primary_node_id` for
    /// this dispatch. Response journals are admitted only while this remains
    /// the current assignment, including its authority epoch.
    pub(crate) authority_shard: DfsMetadataShardConfig,
    /// Full retry command while the request is unresolved. Terminal outcomes
    /// are compact polling receipts; durable metadata owns exact replay after
    /// this body is released.
    pub(crate) command: Option<DfsDistributedWriteCommand>,
    /// Shared byte attachment for a corroborated authority redirect. A wire
    /// head alone cannot replay an attachment-backed write.
    pub(crate) attachment_bytes: Option<bytes::Bytes>,
    /// Immutable staged body retained for an unresolved patch or replacement.
    /// It is content DATA, not a metadata version or publication receipt.
    pub(crate) file_attachment: Option<OwnedRoutedFileAttachment>,
    /// Evidence that the shard record is changing, held with the retry body
    /// while the call that owns this write waits for the newer record.
    pub(crate) follow: Option<RoutedWriteFollow>,
    pub(crate) remote_intent_id: Option<String>,
    pub(crate) durable_receipts: usize,
    pub(crate) required_receipts: usize,
    pub(crate) result: Option<Result<NetworkedDfsWriteOutcome, DfsError>>,
    /// When the full retry body was released. The requester accepts late
    /// authoritative completion only for a bounded recovery window; durable
    /// intent receipts own reconciliation after this compact state expires.
    pub(crate) compact_retained_at: Option<Instant>,
}

/// What an unresolved routed write waits for before it is sent again.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RoutedWriteFollow {
    /// What the caller gets if its wait ends without a newer record.
    pub(crate) evidence: DfsError,
    /// The lowest epoch the evidence says the record reaches.
    pub(crate) floor_epoch: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PendingRemoteWriteResponse {
    pub(crate) requester_node_id: NodeId,
    pub(crate) request_id: String,
    pub(crate) object_id: DfsObjectId,
    pub(crate) metadata_journal_after_sequence: Option<u64>,
    pub(crate) created_object_path: Option<String>,
    pub(crate) foreground_replica_repair: bool,
    pub(crate) created_at: Instant,
    /// A receipt-driven commit attempt that left the durable body with an
    /// unknown outcome; the requester is answered with it while the intent
    /// is still pending.
    pub(crate) commit_outcome_unknown: Option<DfsError>,
}

#[derive(Clone, Debug)]
pub struct DfsRoutedNamespaceOperationOutcome {
    pub result: DfsNamespaceResult,
    pub posix_coordination_result: Option<DfsPosixCoordinationResult>,
    pub(crate) synced_path_object: Option<DfsObjectMetadata>,
    pub(crate) synced_path_objects: Vec<DfsObjectMetadata>,
    pub(crate) metadata_journal_has_more: bool,
    /// What the mutation left at the paths its requester answers at.
    pub(crate) answer_entries: Vec<crate::DfsNamespaceAnswerEntry>,
}

#[derive(Clone, Debug)]
pub(crate) struct PendingRoutedNamespaceOp {
    pub(crate) primary_node_id: NodeId,
    /// Exact immutable assignment whose routing path selected
    /// `primary_node_id`. Redirects and zero-batch responses bind to this
    /// authority rather than to any unrelated shard touched by coordination.
    pub(crate) dispatch_authority_shard: Option<DfsMetadataShardConfig>,
    /// One immutable authority snapshot for all shards touched by the
    /// operation. Each response batch must still match its dispatch snapshot
    /// and the receiver's current committed assignment.
    pub(crate) authority_shards: Vec<DfsMetadataShardConfig>,
    pub(crate) replay_journal_batches: bool,
    pub(crate) apply_synced_path_object: bool,
    pub(crate) result: Option<PendingRoutedNamespaceResult>,
}

/// Event emitted by the networked DFS service while handling data-plane,
/// metadata, repair, and ownership workflows.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum NetworkedDfsServiceEvent {
    BlobStaged {
        intent_id: String,
        object_id: DfsObjectId,
        version: DfsVersion,
        replica_node_id: NodeId,
        content_hash: String,
    },
    BlobStageRejected {
        intent_id: String,
        object_id: DfsObjectId,
        replica_node_id: NodeId,
        reason: String,
    },
    VersionCommitted {
        intent_id: String,
        object_id: DfsObjectId,
        version: DfsVersion,
        content_hash: String,
    },
    ReplicaRepaired {
        intent_id: String,
        object_id: DfsObjectId,
        version: DfsVersion,
        replica_node_id: NodeId,
        content_hash: String,
    },
    BlobFetched {
        intent_id: String,
        object_id: DfsObjectId,
        version: DfsVersion,
        source_node_id: NodeId,
        content_hash: String,
    },
    BlobFetchRejected {
        intent_id: String,
        object_id: DfsObjectId,
        source_node_id: NodeId,
        reason: String,
    },
    RemoteReadServed {
        request_id: String,
        object_id: DfsObjectId,
        requester_node_id: NodeId,
        result: DfsReadResult,
    },
    RemoteBulkReadServed {
        request_id: String,
        requester_node_id: NodeId,
        result_count: usize,
    },
    RemoteReadCompleted {
        request_id: String,
        object_id: DfsObjectId,
        source_node_id: NodeId,
        result: DfsReadResult,
    },
    RemoteBulkReadCompleted {
        request_id: String,
        source_node_id: NodeId,
        results: Vec<DfsBulkReadItemResponse>,
    },
    RemoteWriteServed {
        request_id: String,
        object_id: DfsObjectId,
        requester_node_id: NodeId,
        result: DfsDistributedWriteResult,
    },
    RemoteWriteCompleted {
        request_id: String,
        object_id: DfsObjectId,
        primary_node_id: NodeId,
        result: DfsDistributedWriteResult,
    },
    RemoteNamespaceServed {
        request_id: String,
        requester_node_id: NodeId,
        result: DfsNamespaceResult,
        mutates_metadata: bool,
    },
    RemoteNamespaceCompleted {
        request_id: String,
        primary_node_id: NodeId,
        result: DfsNamespaceResult,
    },
    StableReconciliationServed {
        request_id: String,
        requester_node_id: NodeId,
        kind: String,
    },
    StableReconciliationCompleted {
        request_id: String,
        authority_node_id: NodeId,
        kind: String,
    },
    /// A routed-operation response arrived for a request this node no longer
    /// tracks (settled, timed out, or retried elsewhere) or did not match the
    /// pending request. The frame is discarded; it must never fail the event
    /// loop.
    RemoteResponseDiscarded {
        request_id: String,
        source_node_id: NodeId,
        reason: String,
    },
    RepairRejected {
        intent_id: String,
        object_id: DfsObjectId,
        replica_node_id: NodeId,
        reason: String,
    },
    RepairRetryFailed {
        reason: String,
    },
    MetadataJournalBatchApplied {
        request_id: String,
        source_node_id: NodeId,
        shard_id: DfsMetadataShardId,
        applied_entries: usize,
        next_after_sequence: u64,
        verified_prefix_only: bool,
    },
    MetadataJournalBatchRejected {
        request_id: String,
        source_node_id: NodeId,
        shard_id: DfsMetadataShardId,
        reason: String,
    },
    MetadataSnapshotInstalled {
        request_id: String,
        source_node_id: NodeId,
        shard_id: DfsMetadataShardId,
        next_after_sequence: u64,
    },
    ContentRootCatalogPageServed {
        requester_node_id: NodeId,
        file_system_id: DfsFileSystemId,
        shard_id: DfsMetadataShardId,
        entry_count: usize,
        complete: bool,
    },
    ContentRootCatalogPageReceived {
        primary_node_id: NodeId,
        file_system_id: DfsFileSystemId,
        shard_id: DfsMetadataShardId,
        entry_count: usize,
        complete: bool,
    },
    OwnerHandoffCompleted {
        file_system_id: DfsFileSystemId,
        object_id: DfsObjectId,
        previous_owner_node_id: NodeId,
        new_owner_node_id: NodeId,
        previous_epoch: u64,
        new_epoch: u64,
    },
}

pub(crate) fn retained_networked_dfs_service_events(
    events: &[NetworkedDfsServiceEvent],
) -> Vec<NetworkedDfsServiceEvent> {
    events
        .iter()
        .map(retained_networked_dfs_service_event)
        .collect()
}

fn retained_networked_dfs_service_event(
    event: &NetworkedDfsServiceEvent,
) -> NetworkedDfsServiceEvent {
    match event {
        NetworkedDfsServiceEvent::RemoteReadServed {
            request_id,
            object_id,
            requester_node_id,
            result,
        } => NetworkedDfsServiceEvent::RemoteReadServed {
            request_id: request_id.clone(),
            object_id: object_id.clone(),
            requester_node_id: requester_node_id.clone(),
            result: retained_dfs_read_result(result),
        },
        NetworkedDfsServiceEvent::RemoteReadCompleted {
            request_id,
            object_id,
            source_node_id,
            result,
        } => NetworkedDfsServiceEvent::RemoteReadCompleted {
            request_id: request_id.clone(),
            object_id: object_id.clone(),
            source_node_id: source_node_id.clone(),
            result: retained_dfs_read_result(result),
        },
        NetworkedDfsServiceEvent::RemoteBulkReadCompleted {
            request_id,
            source_node_id,
            results,
        } => NetworkedDfsServiceEvent::RemoteBulkReadCompleted {
            request_id: request_id.clone(),
            source_node_id: source_node_id.clone(),
            results: results
                .iter()
                .map(retained_dfs_bulk_read_item_response)
                .collect(),
        },
        _ => event.clone(),
    }
}

fn retained_dfs_bulk_read_item_response(item: &DfsBulkReadItemResponse) -> DfsBulkReadItemResponse {
    DfsBulkReadItemResponse {
        request_id: item.request_id.clone(),
        object_id: item.object_id.clone(),
        result: retained_dfs_read_result(&item.result),
    }
}

fn retained_dfs_read_result(result: &DfsReadResult) -> DfsReadResult {
    match result {
        DfsReadResult::Found(data) => DfsReadResult::Found(DfsReadData {
            object_id: data.object_id.clone(),
            version: data.version.clone(),
            content_hash: data.content_hash.clone(),
            bytes: Vec::new(),
        }),
        DfsReadResult::RangeFound(data) => DfsReadResult::RangeFound(DfsReadRangeData {
            object_id: data.object_id.clone(),
            version: data.version.clone(),
            content_hash: data.content_hash.clone(),
            offset: data.offset,
            total_size_bytes: data.total_size_bytes,
            bytes: Vec::new(),
        }),
        DfsReadResult::NotFound => DfsReadResult::NotFound,
        DfsReadResult::Rejected { reason } => DfsReadResult::Rejected {
            reason: reason.clone(),
        },
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ActiveReplicaStage {
    pub(crate) intent_id: String,
    pub(crate) version: DfsVersion,
    pub(crate) content_hash: String,
    pub(crate) requester_node_id: NodeId,
}

pub(crate) type PendingRoutedNamespaceResult = DfsRoutedNamespaceOperationOutcome;

#[cfg(test)]
mod cancellation_wake_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn counting_waker() -> (DfsCancellationWaker, Arc<AtomicUsize>) {
        let wakes = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&wakes);
        let waker: DfsCancellationWaker = Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        (waker, wakes)
    }

    #[test]
    fn cancel_wakes_a_registered_wait_until_the_registration_drops() {
        let flag = DfsCancellationFlag::new();
        let (waker, wakes) = counting_waker();
        let registration = flag.register_waker(&waker);
        flag.clone().cancel();
        assert!(flag.is_cancelled());
        assert_eq!(wakes.load(Ordering::SeqCst), 1);
        drop(registration);
        flag.cancel();
        assert_eq!(
            wakes.load(Ordering::SeqCst),
            1,
            "a dropped wait is not woken"
        );
    }

    #[test]
    fn an_inherited_source_wakes_a_wait_on_the_linked_flag() {
        let caller = DfsCancellationFlag::new();
        let mount = DfsCancellationFlag::new();
        let linked = DfsCancellationFlag::linked([caller.clone(), mount.clone()]);
        let (waker, wakes) = counting_waker();
        let _registration = linked.register_waker(&waker);
        mount.cancel();
        assert!(linked.is_cancelled());
        assert_eq!(wakes.load(Ordering::SeqCst), 1);
        caller.cancel();
        assert_eq!(wakes.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn advancing_the_owner_generation_wakes_a_wait_on_an_older_flag() {
        let generation = Arc::new(DfsCancellationGeneration::default());
        let flag = DfsCancellationFlag::after_generation_change(
            Arc::clone(&generation),
            generation.current(),
        );
        let (waker, wakes) = counting_waker();
        let _registration = flag.register_waker(&waker);
        assert!(!flag.is_cancelled());
        generation.advance();
        assert!(flag.is_cancelled());
        assert_eq!(wakes.load(Ordering::SeqCst), 1);
        let next = DfsCancellationFlag::after_generation_change(
            Arc::clone(&generation),
            generation.current(),
        );
        assert!(
            !next.is_cancelled(),
            "a flag from the new generation stays live"
        );
    }
}

#[cfg(test)]
mod path_guard_rule_tests {
    use super::*;

    /// A lookup passes for an ancestor of a moving path and is refused at or
    /// under it; listings and mutations are refused both ways. The rule is
    /// the same for a moving file and a moving directory.
    #[test]
    fn lookup_of_an_ancestor_passes_and_everything_else_keeps_the_two_way_rule() {
        let fs = crate::sifs_file_system_id();
        let registry = DfsCrossShardNamespaceLockRegistry::default();
        registry.upsert_job(
            Some(DfsMetadataShardId::new("services")),
            "moving-file".into(),
            fs.clone(),
            "/services/moving.txt".to_string(),
        );
        registry.upsert_job(
            Some(DfsMetadataShardId::new("services")),
            "moving-directory".into(),
            fs.clone(),
            "/services/tree/moving".to_string(),
        );
        for ancestor in ["/", "/services", "/services/tree"] {
            assert!(!registry.blocks_lookup(&fs, ancestor), "{ancestor}");
            assert!(registry.blocks(&fs, ancestor), "{ancestor}");
        }
        for moving in [
            "/services/moving.txt",
            "/services/tree/moving",
            "/services/tree/moving/child",
            "/services/tree/moving/child/deeper.txt",
        ] {
            assert!(registry.blocks_lookup(&fs, moving), "{moving}");
            assert!(registry.blocks(&fs, moving), "{moving}");
        }
        for unrelated in ["/users", "/services/other.txt", "/services/tree/sibling"] {
            assert!(!registry.blocks_lookup(&fs, unrelated), "{unrelated}");
            assert!(!registry.blocks(&fs, unrelated), "{unrelated}");
        }
    }
}

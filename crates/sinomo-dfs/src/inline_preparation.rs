//! Keep the admitted plan with its caller. A predecessor can append one
//! already durable, independent successor's hidden prepare with its commit.
//! The successor alone drives its own peer round and visible publication.

use crate::runtime_admission::SharedTopology;
use crate::{
    DfsMessageCommand, DfsMutationLaneKey, DfsNamespaceCommand, DfsNamespaceOperation,
    DfsNamespaceRequestRecord, DfsNetworkMessage, DfsObjectId, DfsObjectMetadata, DfsVersion,
    LocalContentStore,
    content_store::{ContentManifest, INLINE_BLOB_SMALL_LIMIT_BYTES},
    protocol::DfsOwnerWriteContent,
};
use sinomo_core::node::NodeId;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

#[cfg(test)]
thread_local! {
    pub(crate) static AFTER_INLINE_FANOUT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    pub(crate) static WITHHOLD_AUTHORITY_SUFFIX: std::cell::RefCell<Option<(String, Arc<AtomicBool>)>> = const { std::cell::RefCell::new(None) };
    pub(crate) static AFTER_GROUP_SYNC: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

// At most 128 KiB of primary inline content per shard. Once full,
// an arriving request waits outside the shard instead of passing the
// earlier writes that must re-enter it to publish.
const MAX_PREPARATIONS_PER_SHARD: usize = 8;
const MAX_CONCURRENT_WRITES: usize = 2;
// Only the next waiting claim can plan and store immutable content early.
// It cannot start a third prepare or exchange. It still consumes one of
// the eight existing claims, including the caller's bounded inline body.
const MAX_STAGED_WRITES: usize = MAX_CONCURRENT_WRITES + 1;

#[derive(Clone, Debug)]
pub(crate) enum Progress {
    Planned,
    Storing { creating: bool },
    AwaitingPeers(Option<SharedTopology>),
}

#[derive(Debug)]
pub(crate) struct Claim {
    // The root registry holds a Weak. Keep the very same scheduler across passes.
    _scheduler: Arc<crate::DfsMutationScheduler>,
    lane: DfsMutationLaneKey,
    requester: NodeId,
    id: String,
    path: String,
    // A permit admits immutable staging only. The last staged write
    // also needs a departure from the earlier plans before proceeding.
    window: Option<Arc<Semaphore>>,
    _slot: Option<PendingSlot>,
    permit: std::sync::OnceLock<OwnedSemaphorePermit>,
    wait: std::sync::OnceLock<StageWait>,
    object: std::sync::OnceLock<DfsObjectId>,
    parent: std::sync::OnceLock<ParentTurn>,
    prepare: std::sync::OnceLock<crate::DfsPreparedOperationDigest>,
    // Suppress the recovery wake only after this exact prepare committed.
    // This flag never supplies a result to a caller.
    published: AtomicBool,
    // A predecessor only advises when the content disk is likely free.
    // Its result, proof and authorization never pass to this request.
    predecessor: Option<watch::Receiver<Progress>>,
    progress: watch::Sender<Progress>,
    ready: std::sync::OnceLock<Weak<ReadyInlineWrite>>,
}

/// Wait for a release before preparation. Planning alone can start
/// sooner once the earlier plans have ruled out a pending parent change.
#[derive(Debug)]
struct StageWait {
    earlier: [watch::Receiver<Progress>; MAX_CONCURRENT_WRITES],
    same_directory: [bool; MAX_CONCURRENT_WRITES],
}

impl StageWait {
    fn released(&self) -> bool {
        self.earlier.iter().any(|p| p.has_changed().is_err())
    }

    fn can_plan(&self) -> bool {
        self.released()
            || self.earlier.iter().zip(self.same_directory).all(|(p, same)| {
                matches!(*p.borrow(), Progress::Storing { creating } if !creating || !same)
            })
    }

    async fn until(&self, ready: impl Fn(&Self) -> bool) {
        use futures_util::StreamExt as _;
        let mut earlier = self.earlier.clone();
        while !ready(self) {
            let mut changes = earlier
                .iter_mut()
                .map(watch::Receiver::changed)
                .collect::<futures_util::stream::FuturesUnordered<_>>();
            if !matches!(changes.next().await, Some(Ok(()))) {
                break;
            }
        }
    }
}

/// Only creates change a directory. Register the parent after resolving
/// the actual directory row under admission, before yielding its lane.
#[derive(Debug)]
struct ParentTurn {
    id: DfsObjectId,
    prior: Vec<watch::Receiver<Progress>>,
}

/// The mutation scheduler owns this bounded set. A worker (or the RPC
/// waiting for readmission) owns the strong reference. Dropping either on
/// cancellation releases the claim without requiring a running executor.
#[derive(Default, Debug)]
pub(crate) struct Preparations {
    pub(super) host: Option<sinomo_core::local::SinomoDataDir>,
    claims: Mutex<Vec<Weak<Claim>>>,
    queues: Mutex<BTreeMap<DfsMutationLaneKey, Weak<Semaphore>>>,
}

/// Keep at most MAX_PREPARATIONS_PER_SHARD registered claims per
/// shard, including same-path waiters. Overflow keeps only its existing
/// served request and a FIFO place outside execution. A slot is valid on
/// the same scheduler and lane only, and never confers admission.
#[derive(Debug)]
pub(crate) struct PendingSlot {
    _owner: Arc<crate::DfsMutationScheduler>,
    permit: OwnedSemaphorePermit,
}

impl Preparations {
    fn slot(
        &self,
        scheduler: &Arc<crate::DfsMutationScheduler>,
        lane: &DfsMutationLaneKey,
        offered: Option<PendingSlot>,
    ) -> Result<PendingSlot, InlineWait> {
        let mut queues = self.queues.lock().unwrap_or_else(|e| e.into_inner());
        let queue = queues.get(lane).and_then(Weak::upgrade).unwrap_or_else(|| {
            queues.retain(|_, q| q.strong_count() != 0);
            let q = Arc::new(Semaphore::new(MAX_PREPARATIONS_PER_SHARD));
            queues.insert(lane.clone(), Arc::downgrade(&q));
            q
        });
        if let Some(slot) = offered
            && Arc::ptr_eq(slot.permit.semaphore(), &queue)
        {
            return Ok(slot);
        }
        match Arc::clone(&queue).try_acquire_owned() {
            Ok(permit) => Ok(PendingSlot {
                _owner: Arc::clone(scheduler),
                permit,
            }),
            Err(_) => Err(InlineWait::Capacity(Arc::clone(scheduler), queue)),
        }
    }
}

impl crate::DfsMutationScheduler {
    pub(crate) fn concurrent_inline_enabled(&self) -> bool {
        self.concurrent_inline.load(Ordering::Acquire)
    }

    /// Register under the scheduler's existing admission. The physical
    /// writer remains the final arbiter of resolved row conflicts.
    pub(crate) fn begin_inline_preparation(
        self: &Arc<Self>,
        message: &DfsMessageCommand,
        candidate: Option<DfsMutationLaneKey>,
        write_set: bool,
        slot: Option<PendingSlot>,
    ) -> Result<InlineWrite, InlineWait> {
        use DfsNetworkMessage as Message;
        let (requester, id) = match &message.routed_message.message {
            Message::NamespaceRequest(ns) => (&ns.requesting_node_id, &ns.request_id),
            Message::DistributedWriteRequest(w)
            | Message::ExclusiveCreateRequest(w)
            | Message::RetainedWriteRequest(w) => (&w.request.requesting_node_id, &w.request_id),
            Message::StableWriteReconciliationRequest(q) => {
                (&q.requesting_node_id, &q.operation_id)
            }
            Message::StableNamespaceReconciliationRequest(q) => {
                (&q.requesting_node_id, &q.operation_id)
            }
            _ => return Ok(InlineWrite::Off),
        };
        let path = match &message.routed_message.message {
            Message::NamespaceRequest(ns)
                if message.routed_message.source_node_id == ns.requesting_node_id =>
            {
                match &ns.operation {
                    DfsNamespaceOperation::WriteFile {
                        path,
                        bytes: DfsOwnerWriteContent::Inline(bytes),
                        expected: None,
                    } if !bytes.is_empty()
                        && bytes.len() as u64 <= INLINE_BLOB_SMALL_LIMIT_BYTES =>
                    {
                        Some(path)
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        let concurrent =
            write_set && self.concurrent_inline_enabled() && candidate.is_some() && path.is_some();
        let mut claims = self
            .preparations
            .claims
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        claims.retain(|c| c.strong_count() != 0);
        let mut count = 0;
        let mut oldest = None;
        let mut predecessor = None;
        let mut window = None;
        let mut blocked = false;
        for prior in claims.iter().filter_map(Weak::upgrade) {
            let same_request = &prior.requester == requester && &prior.id == id;
            if same_request || prior.conflicts_with(message, concurrent) {
                if !concurrent {
                    return Err(InlineWait::Conflict(prior.progress.subscribe()));
                }
                blocked = true;
            }
            if candidate.as_ref() == Some(&prior.lane) {
                if count == 0 {
                    oldest = Some(prior.progress.subscribe());
                }
                count += 1;
                window = prior.window.clone().or(window);
                predecessor = Some(prior.progress.subscribe());
            }
        }
        let (Some(lane), Some(path)) = (candidate, path) else {
            return Ok(InlineWrite::Off);
        };
        if !concurrent {
            if count >= MAX_PREPARATIONS_PER_SHARD {
                return Err(InlineWait::Conflict(
                    oldest.expect("full shard has an owner"),
                ));
            }
            if count < 2
                && !predecessor
                    .as_ref()
                    .is_some_and(|prior| matches!(*prior.borrow(), Progress::Storing { .. }))
                && !self.has_queued_shard_waiter(&lane)
            {
                return Ok(InlineWrite::Off);
            }
        }
        let slot = if concurrent {
            Some(self.preparations.slot(self, &lane, slot)?)
        } else {
            None
        };
        let window = concurrent
            .then(|| window.unwrap_or_else(|| Arc::new(Semaphore::new(MAX_STAGED_WRITES))));
        let claim = Arc::new(Claim {
            _scheduler: Arc::clone(self),
            lane,
            requester: requester.clone(),
            id: id.clone(),
            path: path.clone(),
            window,
            _slot: slot,
            permit: Default::default(),
            wait: Default::default(),
            object: Default::default(),
            parent: Default::default(),
            prepare: Default::default(),
            published: AtomicBool::new(false),
            predecessor,
            progress: watch::channel(Progress::Planned).0,
            ready: Default::default(),
        });
        claims.push(Arc::downgrade(&claim));
        if let Some(window) = &claim.window {
            if !blocked && let Ok(permit) = Arc::clone(window).try_acquire_owned() {
                claim.grant(permit, &claims);
            }
            let active = MAX_STAGED_WRITES - window.available_permits();
            tracing::trace!(target: "sinomo.perf", shard = %claim.lane.shard_id.0,
                queued_writes = (count + 1).saturating_sub(active),
                active_writes = active, "inline write admission");
            if claim.permit.get().is_none() || claim.wait.get().is_some_and(|w| !w.can_plan()) {
                return Err(InlineWait::Turn(claim));
            }
        }
        Ok(InlineWrite::Candidate(claim))
    }

    pub(crate) fn serves_prepare(&self, digest: &crate::DfsPreparedOperationDigest) -> bool {
        self.preparations
            .claims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(Weak::upgrade)
            .any(|claim| claim.prepare.get() == Some(digest))
    }
}

#[derive(Debug)]
pub(crate) enum InlineWait {
    Capacity(Arc<crate::DfsMutationScheduler>, Arc<Semaphore>),
    Conflict(watch::Receiver<Progress>),
    Turn(Arc<Claim>),
    Reservation {
        _scheduler: Arc<crate::DfsMutationScheduler>,
        publication: watch::Receiver<()>,
        configuration: watch::Receiver<Arc<crate::DfsConfigurationSnapshot>>,
    },
}

async fn released(mut progress: watch::Receiver<Progress>) {
    while progress.changed().await.is_ok() {}
}

impl InlineWait {
    /// Wait without a lane. Any finishing writer releases a slot, including a
    /// younger writer whose predecessor is still waiting on a peer.
    #[tracing::instrument(
        target = "sinomo.perf",
        level = "trace",
        name = "dfs.write.wait_turn",
        skip_all,
        fields(stage = "dfs.write.wait_turn")
    )]
    pub(crate) async fn wait(self) -> Option<InlineWrite> {
        match self {
            Self::Reservation {
                _scheduler,
                mut publication,
                mut configuration,
            } => {
                tokio::select! {
                    _ = publication.changed() => {},
                    _ = configuration.changed() => {},
                }
                None
            }
            Self::Capacity(owner, queue) => {
                let permit = queue
                    .acquire_owned()
                    .await
                    .expect("inline queue stays open");
                Some(InlineWrite::Reserved(PendingSlot {
                    _owner: owner,
                    permit,
                }))
            }
            Self::Conflict(wait) => {
                released(wait).await;
                None
            }
            Self::Turn(claim) => {
                if claim.permit.get().is_none() {
                    // A queued predecessor can itself depart while waiting.
                    // Check the ordered queue again before taking capacity.
                    while let Some(wait) = claim.earlier_conflict() {
                        released(wait).await;
                    }
                    let window = claim.window.as_ref().expect("queued inline claim");
                    let permit = Arc::clone(window)
                        .acquire_owned()
                        .await
                        .expect("window never closed");
                    let claims = claim
                        ._scheduler
                        .preparations
                        .claims
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    claim.grant(permit, &claims);
                }
                if let Some(wait) = claim.wait.get() {
                    wait.until(StageWait::can_plan).await;
                }
                Some(InlineWrite::Candidate(claim))
            }
        }
    }
}

#[derive(Debug, Default)]
pub(crate) enum InlineWrite {
    #[default]
    Off,
    /// The durable owner version is occupied by a different body. This
    /// submission must not claim the original ID in the request ledger.
    BindingConflict,
    Reserved(PendingSlot),
    Candidate(Arc<Claim>),
    Store(Box<ContentWork>),
    Stored(Box<StoredContent>),
    Publishing(Arc<Claim>),
    // Retain the verified binding and claim through the exchange and
    // readmission. The durable record remains the only source of effects.
    Exchanging(Box<StoredContent>),
    Recovering(crate::service_replica::InlineExchange),
}

#[derive(Clone, Debug)]
pub(crate) struct InlineWritePlan {
    pub(crate) object: DfsObjectMetadata,
    pub(crate) target: DfsVersion,
    pub(crate) create_parent: Option<DfsObjectMetadata>,
    pub(crate) candidates: Vec<NodeId>,
    pub(crate) options: crate::DfsWriteOptions,
    pub(crate) shard: crate::DfsMetadataShardConfig,
    pub(crate) configuration: Arc<crate::DfsWriteConfigurationProjection>,
    pub(crate) placement: Option<Arc<crate::DfsPlacementSnapshot>>,
    pub(crate) pins: std::collections::BTreeSet<NodeId>,
}

#[derive(Debug)]
pub(crate) struct ReadyInlineWrite {
    pub(crate) plan: InlineWritePlan,
    pub(crate) request: DfsNamespaceRequestRecord,
    pub(crate) binding: PreparedBinding,
    pub(crate) authority: Weak<crate::DfsMetadataAuthorityRuntime>,
    pub(crate) generation: u64,
    served: crate::DfsServedRequestScope,
}

impl ReadyInlineWrite {
    pub(crate) fn accept(&self) -> bool {
        self.served.accept_grouped_prepare()
    }

    pub(crate) fn active(&self) -> bool {
        !self.served.cancellation().is_cancelled()
            && self
                .served
                .deadline()
                .is_none_or(|d| std::time::Instant::now() < d)
    }
}

/// Keep both the exact request and its claim alive through the physical
/// append even if the connection drops after the writer accepts the work.
pub(crate) struct Successor {
    pub(crate) ready: Arc<ReadyInlineWrite>,
    claim: Arc<Claim>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum InlineAppend {
    Prepare,
    Commit,
}

impl Successor {
    pub(crate) fn reserved(&self, digest: &crate::DfsPreparedOperationDigest) {
        self.claim.prepare.get_or_init(|| digest.clone());
    }
}

#[derive(Debug)]
pub(crate) struct ContentWork {
    plan: InlineWritePlan,
    request: DfsNamespaceRequestRecord,
    claim: Arc<Claim>,
    store: LocalContentStore,
    object: DfsObjectId,
    base: Option<DfsVersion>,
    target: DfsVersion,
    bytes: bytes::Bytes,
}

#[derive(Debug)]
pub(crate) struct StoredContent {
    pub(crate) exchange: crate::service_replica::InlineExchange,
    claim: Arc<Claim>,
    base: Option<DfsVersion>,
    object: DfsObjectId,
    target: DfsVersion,
    result: crate::content_store::Result<Option<Arc<ReadyInlineWrite>>>,
}

#[derive(Debug)]
pub(crate) struct PreparedBinding(ContentManifest);

impl StoredContent {
    pub(crate) async fn wait_for_prepare(&self) {
        self.claim.wait_for_prepare().await;
    }

    pub(crate) fn matches_prepare(&self, record: &crate::DfsPreparedOperationRecord) -> bool {
        let Ok(Some(ready)) = &self.result else {
            return false;
        };
        let Some(completion) = &record.completed_request_completion else {
            return false;
        };
        let plan = &ready.plan;
        if self
            .claim
            .prepare
            .get()
            .is_some_and(|digest| digest != &record.digest)
            || record.shard_id != self.claim.lane.shard_id
            || record.file_system_id != plan.object.file_system_id
            || record.owner_epoch != plan.shard.epoch
            || completion.command_digest != ready.request.command_digest
            || completion.request_key() != (self.claim.requester.clone(), self.claim.id.clone())
            || !crate::posix::owner_write::proves_completion(&record.payload, completion)
            || !record.prepared_intent.as_ref().is_some_and(|i| {
                i.object_id == self.object
                    && i.base_version == self.base
                    && i.touch_parent_on_create == self.base.is_none()
                    && i.target_version == self.target
                    && i.content_hash.as_ref() == Some(&ready.binding.manifest().content_hash)
            })
        {
            return false;
        }
        true
    }

    pub(crate) fn reserve(&self, digest: &crate::DfsPreparedOperationDigest) {
        self.claim.prepare.get_or_init(|| digest.clone());
    }

    pub(crate) fn published(&self, digest: &crate::DfsPreparedOperationDigest) {
        if self.claim.prepare.get() == Some(digest) {
            self.claim.published.store(true, Ordering::Release);
        }
    }

    pub(crate) fn concurrent(&self) -> bool {
        self.claim.window.is_some()
    }
}

impl PreparedBinding {
    pub(crate) fn manifest(&self) -> &ContentManifest {
        &self.0
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        // This last reference can belong to a worker that outlived its
        // caller, or to the predecessor that synced the grouped prepare.
        // A wake grants no custody. Recovery reopens the durable rows
        // under the current authority and independently checks W.
        if self.window.is_some()
            && self.prepare.get().is_some()
            && !self.published.load(Ordering::Acquire)
            && let Some(data) = &self._scheduler.preparations.host
        {
            let paths = crate::runtime_host::DfsRuntimePaths::new(data);
            if let Err(error) =
                crate::runtime_host::request_daemon_dfs_maintenance_reconciliation(&paths)
            {
                tracing::debug!(%error, "abandoned prepared write recovery wake failed");
            }
        }
    }
}

/// Namespace operations that also mutate the containing directory.
/// For a hard link only the new name changes its parent's entries.
pub(crate) fn changes_parent_entry(op: &DfsNamespaceOperation, path: &str) -> bool {
    use DfsNamespaceOperation as Op;
    match op {
        Op::Mkdir { .. }
        | Op::MkdirWithAttrs { .. }
        | Op::MkdirAtNoLinks { .. }
        | Op::MkdirAtNoLinksWithAttrs(_)
        | Op::MkdirAll { .. }
        | Op::Rmdir { .. }
        | Op::ConditionalRmdir { .. }
        | Op::Unlink { .. }
        | Op::ConditionalUnlink { .. }
        | Op::Rename { .. }
        | Op::ConditionalRename { .. }
        | Op::RenameSingleNamespaceAtomic { .. }
        | Op::RenameDirectoryBounded { .. }
        | Op::AdoptHardlinkAlias { .. }
        | Op::AdoptObjectAtPath { .. }
        | Op::BeginContentCopy { .. } => true,
        Op::Hardlink { link_path, .. } => path == link_path.trim_end_matches('/'),
        _ => false,
    }
}

impl Claim {
    /// Record the other occupants while the claim registry is locked. The
    /// extra place waits for *any* departure. Capturing these dependencies
    /// once, in grant order, keeps a later arrival from delaying a waiter.
    fn grant(&self, permit: OwnedSemaphorePermit, claims: &[Weak<Claim>]) {
        if permit.semaphore().available_permits() == 0 {
            let prior: Vec<_> = claims
                .iter()
                .filter_map(Weak::upgrade)
                .filter(|other| {
                    other
                        .permit
                        .get()
                        .is_some_and(|p| Arc::ptr_eq(p.semaphore(), permit.semaphore()))
                })
                .collect();
            if prior.len() == MAX_CONCURRENT_WRITES {
                // A third sibling needs a newer parent snapshot. Path
                // comparison only schedules work. The resolved parent and
                // the writer's row checks still govern publication.
                let wait = StageWait {
                    earlier: std::array::from_fn(|i| prior[i].progress.subscribe()),
                    same_directory: std::array::from_fn(|i| prior[i].same_directory(&self.path)),
                };
                self.wait.set(wait).expect("one turn per plan");
            }
        }
        self.permit
            .set(permit)
            .expect("one permit per inline write");
    }

    async fn wait_for_prepare(&self) {
        if let Some(prior) = self.wait.get()
            && !prior.released()
        {
            let wait = tracing::trace_span!(target: "sinomo.perf",
                "dfs.write.wait_prepare", stage = "dfs.write.wait_prepare");
            tracing::Instrument::instrument(prior.until(StageWait::released), wait).await;
        }
        self.wait_for_parent().await;
    }

    /// Storage can run independently of the preceding sibling's peer
    /// round. Its parent update must observe the preceding publication.
    #[tracing::instrument(
        target = "sinomo.perf",
        level = "trace",
        name = "dfs.write.parent_turn",
        skip_all,
        fields(stage = "dfs.write.parent_turn")
    )]
    async fn wait_for_parent(&self) {
        if let Some(parent) = self.parent.get() {
            for prior in parent.prior.iter().cloned() {
                released(prior).await;
            }
        }
    }

    // Sample readiness at the actual decision. Inferring it from overlapping
    // RPCs misses deferred turns, cancelled callers and earlier prepares.
    fn ready_successor(&self, append: InlineAppend) -> Result<Successor, &'static str> {
        let signal = self.progress.subscribe();
        let claims = self
            ._scheduler
            .preparations
            .claims
            .try_lock()
            .map_err(|_| "registry_busy")?;
        let immediate = |next: &Claim| {
            next.predecessor
                .as_ref()
                .is_some_and(|prior| prior.same_channel(&signal))
        };
        let retiring = matches!(append, InlineAppend::Commit);
        let position = claims
            .iter()
            .position(|entry| std::ptr::eq(entry.as_ptr(), self))
            .ok_or("released")?;
        let mut later = claims[position + 1..]
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|next| next.lane == self.lane);
        // A newer prepare may still be waiting for peers. Only disjoint
        // overwrites can pass it. Keep the direct handoff for creates.
        let can_skip = self.window.is_some() && retiring && self.parent.get().is_none();
        let mut miss = "no_successor";
        let claim = later
            .find(|next| {
                if !(immediate(next)
                    || can_skip && next.window.is_some() && next.parent.get().is_none())
                {
                    return false;
                }
                if next.prepare.get().is_some() {
                    miss = "prepared";
                    return false;
                }
                if next.window.is_some() && next.permit.get().is_none() {
                    miss = "queued";
                    return false;
                }
                true
            })
            .ok_or(miss)?;
        let Some(ready) = claim.ready.get() else {
            return Err(
                if matches!(*claim.progress.borrow(), Progress::Storing { .. }) {
                    "storing"
                } else {
                    "planning"
                },
            );
        };
        // A commit can hand its own position to the paired prepare in
        // journal order. A second prepare consumes a separate position.
        let departed = |prior: &watch::Receiver<Progress>| {
            prior.has_changed().is_err() || retiring && prior.same_channel(&signal)
        };
        if let Some(wait) = claim.wait.get()
            && !wait.earlier.iter().any(departed)
        {
            return Err("window_full");
        }
        if claim
            .parent
            .get()
            .is_some_and(|parent| !parent.prior.iter().all(departed))
        {
            return Err("parent_busy");
        }
        let ready = ready.upgrade().ok_or("released")?;
        if !ready.active() {
            return Err("inactive");
        }
        Ok(Successor { ready, claim })
    }

    fn register_content(&self, object: &DfsObjectId, parent: Option<&DfsObjectId>) {
        if let Some(id) = parent {
            let claims = self
                ._scheduler
                .preparations
                .claims
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let prior = claims
                .iter()
                .filter_map(Weak::upgrade)
                .filter(|other| {
                    other.lane == self.lane && other.parent.get().is_some_and(|p| &p.id == id)
                })
                .map(|other| other.progress.subscribe())
                .collect();
            self.parent
                .set(ParentTurn {
                    id: id.clone(),
                    prior,
                })
                .expect("one parent per create");
        }
        self.object
            .set(object.clone())
            .expect("one target per plan");
        if self.window.is_some() {
            // Announce the resolved plan before dropping the lane. A
            // waiter that ran first must not lose the entire peer round.
            self.progress.send_replace(Progress::Storing {
                creating: parent.is_some(),
            });
        }
    }

    fn earlier_conflict(&self) -> Option<watch::Receiver<Progress>> {
        let claims = self
            ._scheduler
            .preparations
            .claims
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for prior in claims.iter().filter_map(Weak::upgrade) {
            if std::ptr::eq(self, &*prior) {
                break;
            }
            if prior.requester == self.requester && prior.id == self.id
                || prior.lane.file_system_id == self.lane.file_system_id && prior.path == self.path
            {
                return Some(prior.progress.subscribe());
            }
        }
        None
    }

    /// A create reserves the resolved directory as well as its name.
    /// An independent candidate can still stage its binding and join the
    /// parent queue. Ordinary entry mutations have no such handoff.
    fn changes_claimed_parent(&self, path: &str) -> bool {
        self.parent.get().is_some() && self.same_directory(path)
    }

    fn same_directory(&self, path: &str) -> bool {
        self.path.rsplit_once('/').is_some_and(|(parent, _)| {
            path.trim_end_matches('/')
                .rsplit_once('/')
                .is_some_and(|(other, _)| other == parent)
        })
    }

    fn conflicts_with(&self, command: &DfsMessageCommand, concurrent: bool) -> bool {
        use DfsNamespaceOperation as Op;
        use DfsNetworkMessage as Message;
        match &command.routed_message.message {
            Message::NamespaceRequest(ns) if ns.file_system_id == self.lane.file_system_id => {
                match &ns.operation {
                    Op::WriteFile { path, expected, .. } => {
                        path == &self.path
                            || (!concurrent
                                && expected.is_none()
                                && self.changes_claimed_parent(path))
                            || expected
                                .as_ref()
                                .is_some_and(|e| Some(&e.object_id) == self.object.get())
                    }
                    Op::FileSync { path, target } => {
                        path == &self.path || Some(&target.object_id) == self.object.get()
                    }
                    Op::DirectorySync { path, .. } => self
                        .path
                        .rsplit_once('/')
                        .is_some_and(|(parent, _)| parent == path.trim_end_matches('/')),
                    // Before a prepare the namespace can still change. Its
                    // original predicates are revalidated on readmission.
                    _ if self.prepare.get().is_none()
                        || crate::routes::dfs_message_is_read_only_request(command) =>
                    {
                        false
                    }
                    Op::AdvisoryLock { object_id, .. } | Op::RecordAccess { object_id, .. }
                        if Some(object_id) == self.object.get() =>
                    {
                        true
                    }
                    op => op.involved_paths().into_iter().any(|path| {
                        let path = path.trim_end_matches('/');
                        self.path == path
                            || (changes_parent_entry(op, path) && self.changes_claimed_parent(path))
                            || self
                                .path
                                .strip_prefix(path)
                                .is_some_and(|s| s.starts_with('/'))
                    }),
                }
            }
            Message::DistributedWriteRequest(w)
            | Message::ExclusiveCreateRequest(w)
            | Message::RetainedWriteRequest(w) => {
                w.request.file_system_id == self.lane.file_system_id
                    && self.object.get() == Some(&w.request.object_id)
            }
            _ => false,
        }
    }

    /// No admission, metadata checkout, content lock or blocking thread is
    /// held here. A cancelled or failed predecessor closes its sender, so
    /// the next operation can proceed even if no peer round took place.
    async fn wait_for_turn(&self) -> Option<SharedTopology> {
        if self.window.is_some() {
            return None;
        }
        let mut prior = self.predecessor.clone()?;
        let stage = prior
            .wait_for(|stage| matches!(stage, Progress::AwaitingPeers(_)))
            .await
            .ok()?;
        match &*stage {
            Progress::AwaitingPeers(read) => read.clone(),
            _ => None,
        }
    }

    fn matches(&self, requester: &NodeId, id: &str, path: &str) -> bool {
        self.requester == *requester && self.id == id && self.path == path
    }
}

impl ContentWork {
    pub(crate) async fn wait_for_turn(&self) -> Option<SharedTopology> {
        self.claim.wait_for_turn().await
    }

    pub(crate) fn replan(self) -> Box<StoredContent> {
        self.finish(Ok(None))
    }

    fn finish(
        self,
        result: crate::content_store::Result<Option<Arc<ReadyInlineWrite>>>,
    ) -> Box<StoredContent> {
        Box::new(StoredContent {
            exchange: Default::default(),
            claim: self.claim,
            base: self.base,
            object: self.object,
            target: self.target,
            result,
        })
    }

    #[tracing::instrument(
        target = "sinomo.perf",
        level = "trace",
        name = "dfs.write.prepare_content",
        skip_all,
        fields(stage = "dfs.write.prepare_content")
    )]
    pub(crate) fn persist(
        self,
        served: crate::DfsServedRequestScope,
        authority: &Arc<crate::DfsMetadataAuthorityRuntime>,
        generation: u64,
    ) -> Box<StoredContent> {
        if self.claim.window.is_none() {
            self.claim.progress.send_replace(Progress::Storing {
                creating: self.base.is_none(),
            });
        }
        let manifest = self.store.put_owner_write_content(
            self.object.as_str(),
            self.target.as_str(),
            &self.bytes,
        );
        let result = manifest.map(|manifest| {
            let ready = Arc::new(ReadyInlineWrite {
                plan: self.plan,
                request: self.request,
                binding: PreparedBinding(manifest),
                served,
                authority: Arc::downgrade(authority),
                generation,
            });
            self.claim
                .ready
                .set(Arc::downgrade(&ready))
                .expect("one binding per claim");
            Some(ready)
        });
        Box::new(StoredContent {
            exchange: Default::default(),
            claim: self.claim,
            base: self.base,
            object: self.object,
            target: self.target,
            result,
        })
    }
}

/// Publishing a late location for a preceding generation must not drive
/// this hidden write's commit. The holder's confirmation remains scoped
/// to the version it actually stored.
pub(crate) fn reserves_earlier_receipt(
    record: &crate::DfsPreparedOperationRecord,
    object: &DfsObjectId,
    version: &DfsVersion,
) -> bool {
    record.status == crate::DfsPreparedOperationStatus::Prepared
        && record.completed_request_completion.is_some()
        && record
            .terminal_intent
            .as_ref()
            .is_some_and(|intent| intent.object_id == *object && intent.target_version != *version)
        && independent_body(record)
}

/// Restrict independent publication to complete, simple file mutations.
/// A create writes exactly one additional row, its direct parent.
pub(crate) fn independent_body(record: &crate::DfsPreparedOperationRecord) -> bool {
    let Some(intent) = &record.prepared_intent else {
        return false;
    };
    let Some(target) = record
        .transaction
        .objects
        .iter()
        .find(|r| r.object_id == intent.object_id)
    else {
        return false;
    };
    // Recovery derives the same bounded window from the durable body.
    // A compact namespace completion alone says nothing about payload size.
    if !matches!(intent.policy.min_commit_replicas, 1 | 2)
        || !intent
            .content_size_bytes
            .is_some_and(|size| (1..=INLINE_BLOB_SMALL_LIMIT_BYTES).contains(&size))
        || target.content_size_bytes != intent.content_size_bytes
        || record.expected_journal_sequence.is_some()
        || record.journal_operation_id.is_some()
        || record.transaction.file_version_pins.is_some()
        || !record.transaction.extension_expectations.is_empty()
        || record.transaction.content_reference_identity.is_some()
        || !record.transaction.advisory_lock_states.is_empty()
        || record.transaction.contribution_digest.is_some()
        || !matches!(intent.publication, crate::DfsWritePublication::Current)
        || intent.create_predecessor_object_id.is_some()
        || target.kind != crate::DfsObjectKind::File
        || target.namespace_link_count != Some(1)
        || target.policy != sinomo_core::DfsObjectPolicy::ReplicatedEventual
        || record.transaction.versions.len() != record.transaction.objects.len()
        || record.metadata_effects.iter().any(|effect| {
            !matches!(
                effect,
                crate::DfsPreparedMetadataEffect::ResolvePreparedOperation {
                    status: crate::DfsPreparedOperationStatus::Superseded,
                    ..
                }
            )
        })
    {
        return false;
    }
    if intent.touch_parent_on_create {
        intent.base_version.is_none()
            && record.transaction.objects.len() == 2
            && record.transaction.objects.iter().any(|r| {
                r.kind == crate::DfsObjectKind::Directory
                    && target
                        .path
                        .rsplit_once('/')
                        .is_some_and(|(parent, _)| parent == r.path.trim_end_matches('/'))
            })
    } else {
        intent.base_version.is_some() && record.transaction.objects.len() == 1
    }
}

impl InlineWrite {
    pub(crate) fn exchange(&mut self) -> Option<&mut crate::service_replica::InlineExchange> {
        match self {
            Self::Exchanging(stored) => Some(&mut stored.exchange),
            Self::Recovering(exchange) => Some(exchange),
            _ => None,
        }
    }

    /// Never wait for a batch. A declined offer or a slow sync leaves
    /// the original caller free to use its own ordinary admission.
    pub(crate) fn ready_successor(
        &self,
        payload: &crate::DfsPreparedOperationPayload,
        append: InlineAppend,
    ) -> Option<Successor> {
        let current = match self {
            Self::Publishing(current) => current,
            Self::Exchanging(stored) => &stored.claim,
            _ => return None,
        };
        let completion = payload.completed_request_completion.as_ref()?;
        if current.requester != completion.requester_node_id || current.id != completion.request_id
        {
            return None;
        }
        let candidate = current.ready_successor(append);
        tracing::trace!(target: "sinomo.perf", inline_append = ?append,
            successor_state = candidate.as_ref().err().copied().unwrap_or("ready"),
            "inline successor selection");
        candidate.ok()
    }

    pub(crate) fn stored_plan(
        &self,
        requester: &NodeId,
        id: &str,
        path: &str,
    ) -> Option<&InlineWritePlan> {
        let Self::Stored(stored) = self else {
            return None;
        };
        if !stored.claim.matches(requester, id, path) {
            return None;
        }
        Some(&stored.result.as_ref().ok()?.as_ref()?.plan)
    }

    /// A matching live prepare is authoritative even if the preceding
    /// writer lost the result of the flush. Retain this caller's position
    /// in the pipeline and let normal recovery authorize that exact body.
    pub(crate) fn resume_grouped(&mut self, record: &crate::DfsPreparedOperationRecord) -> bool {
        let Self::Stored(stored) = self else {
            return false;
        };
        if !stored.matches_prepare(record) {
            return false;
        }
        if stored.claim.window.is_some() {
            let Self::Stored(stored) = std::mem::take(self) else {
                unreachable!()
            };
            *self = Self::Exchanging(stored);
        } else {
            *self = Self::Publishing(Arc::clone(&stored.claim));
        }
        true
    }

    pub(crate) fn peer_round_started(
        &self,
        execution: &crate::publication_guard::DfsPublicationContextSlot,
    ) {
        if let Self::Publishing(claim) = self {
            let read = execution
                .current()
                .and_then(|owner| owner.inline_content_topology(&claim.lane));
            claim.progress.send_replace(Progress::AwaitingPeers(read));
            #[cfg(test)]
            AFTER_INLINE_FANOUT.with(|slot| {
                if let Some(observe) = slot.borrow_mut().take() {
                    observe();
                }
            });
        }
    }

    pub(crate) fn allows_create(&self) -> bool {
        match self {
            Self::Candidate(c) => c.window.is_some(),
            Self::Stored(s) => s.base.is_none(),
            _ => false,
        }
    }

    pub(crate) fn base_changed(
        &self,
        requester: &NodeId,
        id: &str,
        path: &str,
        current: Option<&DfsObjectMetadata>,
        parent: Option<&DfsObjectMetadata>,
    ) -> bool {
        let Self::Stored(s) = self else { return false };
        if !s.claim.matches(requester, id, path) {
            return false;
        }
        match &s.base {
            Some(base) => {
                current.is_none_or(|row| row.object_id != s.object || &row.version != base)
            }
            None => {
                current.is_some()
                    || parent.is_none_or(|row| {
                        s.claim
                            .parent
                            .get()
                            .is_none_or(|bound| row.object_id != bound.id)
                    })
            }
        }
    }

    pub(crate) fn is_yielded(&self) -> bool {
        matches!(self, Self::Store(_))
    }

    pub(crate) fn restrict_to_fresh(&mut self, ns: &DfsNamespaceCommand, fresh: bool) {
        let c = match self {
            Self::Candidate(c) => c,
            Self::Stored(s) => &s.claim,
            _ => return,
        };
        if c.id == ns.request_id && c.requester == ns.requesting_node_id && !fresh {
            *self = Self::Off;
        }
    }

    /// Only at the ordinary owner content boundary, after path resolution,
    /// operation admission, placement and base checks. A resumed request runs
    /// all of these checks again before using the result.
    pub(crate) fn content(
        &mut self,
        request: &DfsNamespaceRequestRecord,
        store: &LocalContentStore,
        object: &DfsObjectMetadata,
        target: &DfsVersion,
        bytes: &[u8],
        plan: impl FnOnce() -> InlineWritePlan,
    ) -> crate::content_store::Result<Option<ContentManifest>> {
        let DfsNamespaceOperation::WriteFile {
            path,
            bytes: DfsOwnerWriteContent::Inline(body),
            expected: None,
        } = &request.operation
        else {
            return Ok(None);
        };
        if object.path != *path || body.as_ref() != bytes || object.version == *target {
            return Ok(None);
        }
        let claim = match self {
            Self::Candidate(c) => c,
            Self::Stored(s) => &s.claim,
            _ => return Ok(None),
        };
        if !claim.matches(&request.requester_node_id, &request.request_id, path)
            || claim.lane.file_system_id != object.file_system_id
            || claim.lane.shard_id != request.authority_shard_id
        {
            return Ok(None);
        }
        match std::mem::take(self) {
            Self::Candidate(claim) => {
                let plan = plan();
                claim.register_content(
                    &object.object_id,
                    plan.create_parent.as_ref().map(|p| &p.object_id),
                );
                let base = plan.create_parent.is_none().then(|| object.version.clone());
                *self = Self::Store(Box::new(ContentWork {
                    plan,
                    request: request.clone(),
                    claim,
                    store: store.clone(),
                    object: object.object_id.clone(),
                    base,
                    target: target.clone(),
                    bytes: body.clone(),
                }));
            }
            Self::Stored(s)
                if s.base.as_ref().is_none_or(|v| v == &object.version)
                    && s.object == object.object_id
                    && s.target == *target =>
            {
                // Process I/O failures at the ordinary owner boundary as well.
                let ready = match &s.result {
                    Ok(Some(ready)) => ready,
                    _ => {
                        *self = Self::Publishing(s.claim);
                        return s.result.map(|_| None);
                    }
                };
                let binding = &ready.binding;
                let manifest = if binding.0.size_bytes == bytes.len() as u64
                    && binding.0.content_hash == crate::content_hash(bytes)
                {
                    store.verify_prepared_inline_binding(binding)?
                } else {
                    None
                };
                *self = if manifest.is_some() && s.claim.window.is_some() {
                    Self::Exchanging(s)
                } else {
                    Self::Publishing(s.claim)
                };
                return Ok(manifest);
            }
            _ => {}
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        DfsFileSystemId, DfsMessageExecutionScope, DfsMetadataShardId, DfsMutationScheduler,
    };
    use std::{future::Future, task::Poll};

    #[tokio::test]
    async fn independent_storage_waits_for_peer_send_or_departure_but_conflicts_wait_for_completion()
     {
        exercise_window(false).await;
    }

    #[tokio::test]
    async fn queued_writes_use_any_free_slot_and_preserve_conflicts_through_cancellation() {
        exercise_window(true).await;
    }

    // Both an unresolved earlier plan and a known sibling must delay the
    // third snapshot. Actual parent updates follow resolution order.
    async fn check_sibling_turns(begin: impl Fn(&str, &str) -> Result<InlineWrite, InlineWait>) {
        for known in [false, true] {
            let [a, b] = ["/a", "/b"].map(|path| {
                let InlineWrite::Candidate(claim) = begin(path, path).unwrap() else {
                    panic!("expected an inline claim")
                };
                claim
            });
            let parent = DfsObjectId::generate();
            let register = || {
                for claim in [&b, &a] {
                    claim.register_content(&DfsObjectId::generate(), Some(&parent));
                }
            };
            if known {
                register()
            }
            let mut third = Box::pin(begin("c", "/c").unwrap_err().wait());
            if !known {
                register()
            }
            let deadline = std::time::Duration::from_secs(1);
            tokio::time::timeout(deadline, b.wait_for_prepare())
                .await
                .unwrap();
            let mut first = Box::pin(a.wait_for_prepare());
            std::future::poll_fn(|cx| {
                assert!(first.as_mut().poll(cx).is_pending());
                assert!(third.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(b);
            tokio::time::timeout(deadline, first).await.unwrap();
            let Some(InlineWrite::Candidate(c)) =
                tokio::time::timeout(deadline, third).await.unwrap()
            else {
                panic!("missing next parent turn")
            };
            c.register_content(&DfsObjectId::generate(), Some(&parent));
            let mut last = Box::pin(c.wait_for_prepare());
            std::future::poll_fn(|cx| {
                assert!(last.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(a);
            tokio::time::timeout(deadline, last).await.unwrap();
        }
    }

    async fn check_stage_wakeup(begin: impl Fn(&str, &str) -> Result<InlineWrite, InlineWait>) {
        let [a, b] = ["/a", "/b"].map(|path| {
            let InlineWrite::Candidate(claim) = begin(path, path).unwrap() else {
                panic!("expected an inline claim")
            };
            claim
        });
        a.register_content(&DfsObjectId::generate(), None);
        let mut next = Box::pin(begin("c", "/c").unwrap_err().wait());
        std::future::poll_fn(|cx| {
            assert!(next.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        // B resolves to an overwrite. C may now stage while A and B
        // are both live, but neither position has been released.
        b.register_content(&DfsObjectId::generate(), None);
        let Some(InlineWrite::Candidate(c)) =
            tokio::time::timeout(std::time::Duration::from_secs(1), next)
                .await
                .expect("B's plan must wake C before either write leaves")
        else {
            panic!("missing stage after resolution")
        };
        c.register_content(&DfsObjectId::generate(), None);
        let mut publication = Box::pin(c.wait_for_prepare());
        std::future::poll_fn(|cx| {
            assert!(publication.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(a);
        tokio::time::timeout(std::time::Duration::from_secs(1), publication)
            .await
            .unwrap();
        drop(b);
    }

    async fn exercise_window(concurrent: bool) {
        let key = DfsMutationLaneKey::new(
            DfsFileSystemId::from_legacy_named("prep").unwrap(),
            DfsMetadataShardId::new("root"),
        );
        let scope = DfsMessageExecutionScope::ExactShard {
            file_system_id: key.file_system_id.clone(),
            shard_id: key.shard_id.clone(),
        };
        let scheduler = Arc::new(DfsMutationScheduler::new());
        let requester = NodeId::from_legacy_named("writer").unwrap();
        let primary = NodeId::from_legacy_named("primary").unwrap();
        let command = |id: &str, path: &str| DfsMessageCommand {
            request_id: id.into(),
            routed_message: crate::routes::build_dfs_routed_message(
                &requester,
                &primary,
                1,
                1,
                DfsNetworkMessage::NamespaceRequest(DfsNamespaceCommand {
                    file_system_id: key.file_system_id.clone(),
                    request_id: id.into(),
                    requesting_node_id: requester.clone(),
                    include_metadata_journal_batches: false,
                    metadata_journal_after_sequences: vec![],
                    authority_shards: vec![],
                    coordinator_shard: None,
                    storage_revision: None,
                    operation: DfsNamespaceOperation::WriteFile {
                        path: path.into(),
                        expected: None,
                        bytes: DfsOwnerWriteContent::Inline("abc".into()),
                    },
                }),
            ),
        };
        let begin = |id: &str, path: &str| {
            scheduler.begin_inline_preparation(&command(id, path), Some(key.clone()), true, None)
        };
        // An unswitched idle shard has no independent peer round.
        assert!(matches!(
            scheduler.begin_inline_preparation(
                &command("regular", "/regular"),
                Some(key.clone()),
                false,
                None
            ),
            Ok(InlineWrite::Off)
        ));
        scheduler
            .concurrent_inline
            .store(concurrent, Ordering::Release);
        if concurrent {
            check_sibling_turns(begin).await;
            check_stage_wakeup(begin).await;
            let staged = |id: &str, path: &str| {
                let InlineWrite::Candidate(claim) = begin(id, path).unwrap() else {
                    panic!("missing staging slot")
                };
                claim.register_content(&DfsObjectId::generate(), None);
                claim
            };
            let a = staged("a", "/a");
            let b = staged("b", "/b");
            a.wait_for_prepare().await;
            b.wait_for_prepare().await;
            let next = staged("next", "/next");
            let mut turn = Box::pin(next.wait_for_prepare());
            let cancelled = begin("cancelled", "/a").unwrap_err();
            let mut conflict = Box::pin(begin("later", "/a").unwrap_err().wait());
            let mut waiting = Box::pin(begin("c", "/c").unwrap_err().wait());
            drop(cancelled);
            std::future::poll_fn(|cx| {
                assert!(conflict.as_mut().poll(cx).is_pending());
                assert!(turn.as_mut().poll(cx).is_pending());
                assert!(waiting.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(b);
            tokio::time::timeout(std::time::Duration::from_secs(1), turn)
                .await
                .unwrap();
            let c = tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
                .await
                .unwrap()
                .unwrap();
            let InlineWrite::Candidate(c) = c else {
                panic!("missing next staging slot")
            };
            c.register_content(&DfsObjectId::generate(), None);
            let mut following = Box::pin(c.wait_for_prepare());
            std::future::poll_fn(|cx| {
                assert!(conflict.as_mut().poll(cx).is_pending());
                assert!(following.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            // Saturate the bounded queue with same-file conflicts.
            // A new request cannot add another prepared claim. It can
            // reserve the first cancelled place while A is still busy.
            let mut full = (4..MAX_PREPARATIONS_PER_SHARD)
                .map(|i| begin(&format!("same-{i}"), "/a").unwrap_err())
                .collect::<Vec<_>>();
            let mut overflow = Box::pin(begin("d", "/d").unwrap_err().wait());
            let mut later = Box::pin(begin("e", "/e").unwrap_err().wait());
            std::future::poll_fn(|cx| {
                assert!(overflow.as_mut().poll(cx).is_pending());
                assert!(later.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(full.pop());
            let Some(InlineWrite::Reserved(slot)) = overflow.await else {
                panic!("expected the first vacancy");
            };
            std::future::poll_fn(|cx| {
                assert!(later.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let admitted = scheduler
                .begin_inline_preparation(&command("d", "/d"), Some(key.clone()), true, Some(slot))
                .unwrap_err();
            assert!(matches!(admitted, InlineWait::Turn(_)));
            // Cancelling a staged writer releases staging only.
            drop(following);
            drop(c);
            let Some(InlineWrite::Candidate(replacement)) = admitted.wait().await else {
                panic!("replacement lost its staging place")
            };
            replacement.register_content(&DfsObjectId::generate(), None);
            let mut replacement_turn = Box::pin(replacement.wait_for_prepare());
            std::future::poll_fn(|cx| {
                assert!(replacement_turn.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert!(matches!(later.await, Some(InlineWrite::Reserved(_))));
            drop(full);
            drop(next);
            tokio::time::timeout(std::time::Duration::from_secs(1), replacement_turn)
                .await
                .unwrap();
            drop(replacement);
            drop(a);
            assert!(matches!(conflict.await, Some(InlineWrite::Candidate(_))));
            return;
        }
        let held = scheduler.admit(&scope).await.unwrap();
        assert!(matches!(begin("a", "/a"), Ok(InlineWrite::Off)));
        let mut queued = std::pin::pin!(scheduler.admit(&scope));
        std::future::poll_fn(|cx| {
            assert!(queued.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let candidate = |id: &str, path: &str| {
            let InlineWrite::Candidate(claim) = begin(id, path).unwrap() else {
                panic!("missing preparation")
            };
            claim
        };
        let first = candidate("a", "/a");
        let second = candidate("b", "/b");
        let third = candidate("c", "/c");
        // Overflow cannot take the synchronous path and monopolize the
        // shard while prior writes are waiting to publish.
        let filled = (3..MAX_PREPARATIONS_PER_SHARD)
            .map(|i| candidate(&format!("more-{i}"), &format!("/more-{i}")))
            .collect::<Vec<_>>();
        let InlineWait::Conflict(mut overflow) = begin("overflow", "/overflow").unwrap_err() else {
            unreachable!()
        };
        drop(filled);
        let InlineWait::Conflict(mut conflict) = begin("d", "/a").unwrap_err() else {
            unreachable!()
        };
        assert!(begin("a", "/changed").is_err());
        let mut start = std::pin::pin!(second.wait_for_turn());
        std::future::poll_fn(|cx| {
            assert!(start.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let publication = InlineWrite::Publishing(first);
        publication.peer_round_started(&Default::default());
        start.await;
        assert!(conflict.changed().await.is_ok());
        assert!(
            conflict.has_changed().is_ok(),
            "peer send did not free the path"
        );
        drop(publication);
        assert!(conflict.changed().await.is_err());
        while overflow.changed().await.is_ok() {}

        // A later operation also progresses when its predecessor was
        // cancelled before it had a chance to send anything.
        let fourth = candidate("d", "/d");
        drop(held);
        drop(queued.await.unwrap());
        drop(third);
        tokio::time::timeout(std::time::Duration::from_secs(1), fourth.wait_for_turn())
            .await
            .unwrap();
    }
}

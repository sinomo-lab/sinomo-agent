//! The source adoption route: the calls a cross-shard move's coordinator and
//! destination make on the source family reservations of its moved objects
//! (see [`crate::DfsSourceFamilyReservation`]) and on the destination's
//! adoption chain, and the phases a work hands to its host so that it sends
//! a call to another node with its lanes and admission released.
use crate::metadata_error::{MetadataBackendError, Result};
use crate::runtime_host::DfsDataOwnerLock;
use crate::{
    DfsCrossShardSourceFamily, DfsMetadataAuthorityRuntime, DfsMetadataShardConfig,
    DfsNamespaceJobStatus, DfsPreparedOperationDigest, DfsPreparedOperationPayload,
    DfsPreparedOperationScope,
};
use serde::{Deserialize, Serialize};
use sinomo_core::node::NodeId;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, Weak};

mod reservation;
pub use reservation::DfsSourceAdoptionWitness;
pub(crate) use reservation::{
    DfsReservationAddress, DfsReservationView, DfsSourceFamilyCapture, SourceAdoptionCallPhase,
};

pub(crate) const SOURCE_ADOPTION_ROUTE: &str = "/dfs/source-adoption-v8";
fn error(reason: impl std::fmt::Display) -> MetadataBackendError {
    MetadataBackendError::Serde(format!("source adoption: {reason}"))
}

/// A call on the source adoption route: `request`, sent to the primary of
/// the shard it calls as the sender's record of that shard names it, with
/// the epoch of each record the sender sent it under: that shard's, and
/// those of the other shards in the request's filesystem the receiver
/// checks it against. A receiver whose own record of one of them is at an
/// older epoch waits for its configuration projection to reach the
/// stamped epoch before it answers, as the receiver of a stamped namespace
/// request does; then it checks the call against its own records as
/// before.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DfsSourceAdoptionCall {
    pub(crate) stamps: Vec<DfsShardEpochStamp>,
    pub(crate) request: DfsSourceAdoptionRequest,
}

/// One shard's epoch in the record a call was sent under.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct DfsShardEpochStamp {
    pub(crate) shard_id: crate::DfsMetadataShardId,
    pub(crate) epoch: u64,
}

impl DfsShardEpochStamp {
    pub(crate) fn of(record: &DfsMetadataShardConfig) -> Self {
        Self {
            shard_id: crate::DfsMetadataShardId::new(record.shard_id.clone()),
            epoch: record.epoch,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) enum DfsSourceAdoptionRequest {
    /// A destination's current primary claims the source family
    /// reservation of `phase_id` for the adoption it prepares in
    /// `target_scope`, at the source shard's current primary.
    ClaimReservation {
        phase_id: String,
        source_shard_id: crate::DfsMetadataShardId,
        target_scope: DfsPreparedOperationScope,
    },
    /// The outcome of the adoption chain `target_scope` names, from the rows
    /// of the target shard at its current primary.
    InspectAdoption { target_scope: DfsPreparedOperationScope },
    /// A destination's current primary that holds a prepare of the adoption
    /// claimed in `target_scope` reads the claim and the family, to recover
    /// that prepare: nothing is written.
    WitnessReservation {
        phase_id: String,
        source_shard_id: crate::DfsMetadataShardId,
        target_scope: DfsPreparedOperationScope,
    },
    /// A move's coordinator reads a reservation at its source shard's
    /// current primary.
    InspectReservation {
        address: reservation::DfsReservationAddress,
    },
    /// A move's coordinator reserves the family an adopt step moves, at the
    /// source shard's current primary, which reads it and writes the
    /// reservation in one guarded body.
    CaptureReservation {
        capture: Box<reservation::DfsSourceFamilyCapture>,
    },
    /// A move's coordinator gives a claim back: `next` is the claimed
    /// reservation bound again at its next attempt, once the destination
    /// reported every prepare of the claimed adoption inactive. The source
    /// takes no other step from a coordinator: it answers any other `next`
    /// with [`DfsSourceAdoptionRpcResponse::ReservationStepRefused`].
    StepReservation {
        address: reservation::DfsReservationAddress,
        next: Box<crate::DfsSourceFamilyReservation>,
    },
    /// A move's coordinator retires the source of a claimed reservation
    /// whose adoption committed as `digest`, in the body that releases it.
    CompleteReservation {
        address: reservation::DfsReservationAddress,
        digest: DfsPreparedOperationDigest,
        commit: crate::DfsPreparedOperationCommitReference,
    },
    /// A move's coordinator settles a released reservation.
    SettleReservation {
        address: reservation::DfsReservationAddress,
    },
}

impl DfsSourceAdoptionRequest {
    /// The filesystem of every shard the request names.
    pub(crate) fn file_system_id(&self) -> &crate::DfsFileSystemId {
        match self {
            Self::ClaimReservation { target_scope, .. }
            | Self::WitnessReservation { target_scope, .. }
            | Self::InspectAdoption { target_scope } => &target_scope.file_system_id,
            Self::CaptureReservation { capture } => &capture.address.file_system_id,
            Self::InspectReservation { address }
            | Self::StepReservation { address, .. }
            | Self::CompleteReservation { address, .. }
            | Self::SettleReservation { address } => &address.file_system_id,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "result", content = "body", rename_all = "kebab-case")]
pub(crate) enum DfsSourceAdoptionRpcResponse {
    /// The reservation as the claim left it, and the family it reserves.
    ReservationClaimed {
        reservation: Box<crate::DfsSourceFamilyReservation>,
        family: Box<DfsCrossShardSourceFamily>,
    },
    AdoptionOutcome {
        outcome: DfsSourceAdoptionOutcome,
    },
    /// A reservation as its source shard's primary holds it after the call.
    ReservationView(reservation::DfsReservationView),
    /// The source refused a coordinator's reservation step that is no claim
    /// given back of the reservation as it stands, and wrote nothing.
    ReservationStepRefused,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case", deny_unknown_fields)]
pub enum DfsSourceAdoptionOutcome {
    Unavailable,
    Active,
    Committed {
        digest: DfsPreparedOperationDigest,
        commit: crate::DfsPreparedOperationCommitReference,
    },
    Inactive {
        digest: Option<DfsPreparedOperationDigest>,
        status: Option<crate::DfsPreparedOperationStatus>,
    },
}
static ACTORS: OnceLock<Mutex<BTreeMap<PathBuf, Weak<DfsSourceAdoptionActor>>>> = OnceLock::new();
pub(crate) fn actor_for_root(root: &std::path::Path) -> Result<Arc<DfsSourceAdoptionActor>> {
    ACTORS
        .get_or_init(Default::default)
        .lock()
        .map_err(|_| error("actor registry poisoned"))?
        .get(root)
        .and_then(Weak::upgrade)
        .ok_or_else(|| error("live native source actor unavailable"))
}
pub(crate) struct DfsSourceAdoptionActor {
    data_root: PathBuf,
    node: NodeId,
    _owner: Arc<DfsDataOwnerLock>,
    authority: Arc<DfsMetadataAuthorityRuntime>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    transport: Arc<dyn sinomo_module::ComponentObjectRpcTransport>,
    runtime: tokio::runtime::Handle,
    next_frame: std::sync::atomic::AtomicU64,
}
impl std::fmt::Debug for DfsSourceAdoptionActor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DfsSourceAdoptionActor")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}
impl DfsSourceAdoptionActor {
    pub(crate) fn from_component(
        context: &sinomo_module::ComponentContext,
        owner: Arc<DfsDataOwnerLock>,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> std::result::Result<Arc<Self>, sinomo_module::ComponentError> {
        let create = || -> Result<Arc<Self>> {
            if !matches!(
                context.host_role(),
                sinomo_module::ComponentHostRole::Main | sinomo_module::ComponentHostRole::Embedded
            ) {
                return Err(error("Shadow cannot own source effects"));
            }
            let paths = crate::runtime_host::DfsRuntimePaths::for_host_role(
                context.data_dir(),
                context.host_role(),
            );
            let registered =
                crate::runtime_host::require_daemon_dfs_data_owner_lock(&paths).map_err(error)?;
            if !Arc::ptr_eq(&registered, &owner) {
                return Err(error("not the actual registered main data owner"));
            }
            let runtime = context
                .runtime()
                .ok_or_else(|| error("normal runtime unavailable"))?;
            context
                .cluster_access()
                .ok_or_else(|| error("native cluster authority unavailable"))?;
            let transport = context
                .object_rpc_transport()
                .ok_or_else(|| error("normal object transport unavailable"))?;
            let cluster_paths = sinomo_core::network::ClusterPaths::new(context.data_dir());
            let state = sinomo_core::cluster::read_cluster_state_without_kv(&cluster_paths)
                .map_err(error)?;
            let authority =
                crate::runtime_host::daemon_dfs_metadata_authority_generation_for_identity(
                    &cluster_paths,
                    &state.cluster_id,
                    &state.local_node_id,
                    Some(runtime),
                )
                .map_err(error)?;
            let actor = Arc::new(Self {
                data_root: context.data_dir().root(),
                node: state.local_node_id.clone(),
                _owner: owner.clone(),
                authority,
                shutdown: shutdown.clone(),
                transport,
                runtime: runtime.clone(),
                next_frame: std::sync::atomic::AtomicU64::new(1),
            });
            ACTORS
                .get_or_init(Default::default)
                .lock()
                .map_err(|_| error("actor registry poisoned"))?
                .insert(actor.data_root.clone(), Arc::downgrade(&actor));
            Ok(actor)
        };
        create().map_err(|error| sinomo_module::ComponentError::Component {
            component_id: crate::SINOMO_DFS_MODULE_LEGACY_ID.into(),
            detail: error.to_string(),
        })
    }
    /// Send `notice` to `target`: a guard of this node that refused one of
    /// its job's requests ended (see `maintenance/guard_waits.rs`). It is
    /// sent once and ends at its answer or the network's verdict; a lost one
    /// leaves the refused step to its re-send timer.
    pub(crate) fn send_job_guard_released(
        self: &Arc<Self>,
        target: &NodeId,
        mut notice: crate::DfsJobGuardReleased,
    ) {
        if *self.shutdown.borrow() || self.shutdown.has_changed().is_err() {
            return;
        }
        // This node's own record of the shard that held the guard, as its
        // provenance.
        notice.guard_shard = notice.guard.shard_id.as_ref().and_then(|shard_id| {
            self.authority
                .configuration_snapshot()
                .metadata_shards(&notice.file_system_id)
                .ok()
                .flatten()?
                .into_iter()
                .find(|shard| &shard.shard_id == shard_id)
        });
        tracing::debug!(target: "sinomo.dfs", event = "dfs.namespace.job.guard_released",
            node = %self.node, requester = %target, request = %notice.request_id,
            job = ?notice.job_id, guard = ?notice.guard.kind, guard_job = ?notice.guard.job_id,
            path = %notice.guard.path, "a guard that refused a job step ended");
        let frame = self
            .next_frame
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let message = crate::build_dfs_routed_message(
            &self.node,
            target,
            frame,
            frame,
            crate::DfsNetworkMessage::JobGuardReleased(notice),
        );
        let call = match crate::dfs_routed_call_rpc_call(crate::DfsRoutedCall {
            message,
            attachment: None,
        }) {
            Ok((_, call)) => call,
            Err(error) => {
                tracing::debug!(target: "sinomo.dfs", %error, "guard release notice not encoded");
                return;
            }
        };
        let options = sinomo_core::network::ClusterObjectRpcOptions::default()
            .with_destination_process_affinity(
                sinomo_core::network::DestinationProcessAffinity::MainDaemon,
            );
        let transport = self.transport.clone();
        let target = target.clone();
        let send = self.runtime.spawn(async move {
            if let Err(error) = transport.call_async(&target, call, options, true).await {
                tracing::debug!(target: "sinomo.dfs", %error, requester = %target,
                    "guard release notice not delivered; the refused step's timer sends it again");
            }
        });
        let data_dir = sinomo_core::local::SinomoDataDir::new(&self.data_root);
        if let Ok(Some(host)) = crate::runtime_host::registered_dfs_runtime_host(&data_dir) {
            host.own_task(send);
        }
    }

    /// Wait while this node's projection holds one of the shards `call` is
    /// stamped with at an older epoch than the one its sender sent it under:
    /// the sender saw only committed records, so the wait is on a local
    /// publication, never on the sender. The caller bounds the wait by the
    /// call's budget and its sender's departure, and runs it before the call
    /// takes admission.
    pub(crate) async fn await_projection_for(&self, call: &DfsSourceAdoptionCall) {
        let file_system_id = call.request.file_system_id();
        crate::runtime_host::await_dfs_projection_reaching(
            &self.authority,
            &self.node,
            |_| false,
            |snapshot| {
                call.stamps.iter().any(|stamp| {
                    snapshot.holds_shard_below_epoch(file_system_id, &stamp.shard_id.0, stamp.epoch)
                })
            },
        )
        .await;
    }

    pub(crate) fn handle_rpc(
        self: &Arc<Self>,
        authenticated_source: &NodeId,
        request: DfsSourceAdoptionRequest,
    ) -> Result<DfsSourceAdoptionRpcResponse> {
        match &request {
            DfsSourceAdoptionRequest::InspectReservation { .. }
            | DfsSourceAdoptionRequest::CaptureReservation { .. }
            | DfsSourceAdoptionRequest::StepReservation { .. }
            | DfsSourceAdoptionRequest::CompleteReservation { .. }
            | DfsSourceAdoptionRequest::SettleReservation { .. } => {
                self.coordinator_reservation_call(authenticated_source, &request)
            }
            DfsSourceAdoptionRequest::ClaimReservation {
                phase_id,
                source_shard_id,
                target_scope,
            } => {
                let (reservation, family) = self.claim_reservation(
                    authenticated_source,
                    phase_id,
                    source_shard_id,
                    target_scope,
                )?;
                Ok(DfsSourceAdoptionRpcResponse::ReservationClaimed {
                    reservation: Box::new(reservation),
                    family: Box::new(family),
                })
            }
            DfsSourceAdoptionRequest::InspectAdoption { target_scope } => {
                Ok(DfsSourceAdoptionRpcResponse::AdoptionOutcome {
                    outcome: self.inspect_adoption(target_scope)?,
                })
            }
            DfsSourceAdoptionRequest::WitnessReservation {
                phase_id,
                source_shard_id,
                target_scope,
            } => {
                let (reservation, family) = self.witness_reservation(
                    authenticated_source,
                    phase_id,
                    source_shard_id,
                    target_scope,
                )?;
                Ok(DfsSourceAdoptionRpcResponse::ReservationClaimed {
                    reservation: Box::new(reservation),
                    family: Box::new(family),
                })
            }
        }
    }
    fn call_rpc_before(
        &self,
        target: &NodeId,
        call: &DfsSourceAdoptionCall,
        deadline: Option<std::time::Instant>,
    ) -> Result<DfsSourceAdoptionRpcResponse> {
        // Shadow hosts deliberately have no DFS routes or source custody.
        let options = sinomo_core::network::ClusterObjectRpcOptions::default()
            .with_destination_process_affinity(
                sinomo_core::network::DestinationProcessAffinity::MainDaemon,
            );
        let mut request = sinomo_core::network::ObjectRpcRequest::encode_body(
            SOURCE_ADOPTION_ROUTE,
            crate::DFS_RPC_CATEGORY,
            call,
        )
        .map_err(error)?;
        let options = if let Some(deadline) = deadline {
            let remaining = deadline
                .checked_duration_since(std::time::Instant::now())
                .filter(|remaining| !remaining.is_zero())
                .ok_or_else(|| error("native source phase deadline elapsed before dispatch"))?;
            // The receiver bounds its wait for its projection by it.
            request = crate::routes::with_dfs_request_budget(request, remaining);
            options.with_overall_timeout(remaining)
        } else {
            options
        };
        let mut result = self
            .transport
            .call(
                target,
                sinomo_core::network::ObjectRpcCall::value(request),
                options,
                true,
            )
            .map_err(error)?;
        tokio::task::block_in_place(|| {
            self.runtime
                .block_on(result.materialize_value_body(64 * 1024 * 1024))
        })
        .map_err(error)?;
        result.response.decode_body().map_err(error)
    }
}

/// The canonical namespace count an adoption of `source` as `destination`
/// keeps, a promotion of `promotion` decrementing it by one.
fn validate_adoption_namespace_count_for(
    promotion: Option<&crate::DfsNamespaceObjectPrecondition>,
    _parent_plan: Option<&crate::DfsParentCountPlan>,
    source: &crate::DfsObjectMetadata,
    destination: &crate::DfsObjectMetadata,
    payload: &DfsPreparedOperationPayload,
) -> Result<()> {
    if source.object_id != destination.object_id || source.file_system_id != destination.file_system_id
        || source.kind != destination.kind
        || (promotion.is_some() && source.kind == crate::DfsObjectKind::Directory)
    {
        return Err(error("counted adoption changed its canonical identity or kind"));
    }
    if source.kind == crate::DfsObjectKind::Hardlink {
        if promotion.is_some() || destination.kind != source.kind
            || source.namespace_link_count.is_some() || destination.namespace_link_count.is_some()
        {
            return Err(error("alias adoption cannot author a canonical namespace count"));
        }
        return Ok(());
    }
    let expected_count = crate::posix::updated_namespace_link_count(
        source, if promotion.is_some() { -1 } else { 0 },
    ).map_err(error)?;
    if destination.namespace_link_count != Some(expected_count) {
        return Err(error("adoption changes the original canonical namespace count"));
    }
    if let Some(alias) = promotion {
        let changes_namespace = !payload.transaction.objects.is_empty()
            || payload.metadata_effects.iter().any(|effect| matches!(effect,
                crate::DfsPreparedMetadataEffect::PutObject { .. }
                | crate::DfsPreparedMetadataEffect::FinalizeCrossShardSourceEviction { .. }));
        // Exact replay may reconcile retained content without rewriting any
        // namespace row. It must not restore or decrement the canonical head.
        if !changes_namespace {
            return Ok(());
        }
        if !payload.transaction.objects.iter().any(|object|
            object.object_id == destination.object_id
                && object.namespace_link_count == destination.namespace_link_count)
            || !payload.expected_object_versions.iter().any(|expected|
                expected.object_id == alias.object_id
                    && expected.expected_version.as_ref() == Some(&alias.version))
            || !payload.expected_path_occupants.iter().any(|expected|
                crate::namespace::metadata_path(&expected.path)
                    == crate::namespace::metadata_path(&destination.path)
                    && expected.expected_object_id.as_ref() == Some(&alias.object_id))
        {
            return Err(error("promotion prepare omits the original selected alias predicate"));
        }
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) enum RemoteNamespacePhase {
    PublishTarget(RemoteTargetNamespacePhase),
    /// A file sync waits for repair progress on its object's primary with
    /// the lane and admission released, so the executor and its replies run.
    AwaitRepairProgress(AwaitRepairProgressPhase),
    /// A request on several shard lanes reads another node's shard from that
    /// shard's primary with its lanes and admission released, so the
    /// answering primary never waits on a lane the request holds.
    ReadAtPrimary(RemoteReadNamespacePhase),
    /// A served request whose job another driver's step holds waits for that
    /// step's claim to be released with its lanes and admission released,
    /// then runs again and reads its job afresh.
    AwaitJobStepClaim(AwaitJobStepClaimPhase),
    /// A served request that met another request's running job at its own
    /// paths waits, with its lanes and admission released, for a job on the
    /// node to end, then runs again and reads its paths afresh.
    AwaitJobEnd(AwaitJobEndPhase),
    /// One source adoption request to another node's actor (a destination's
    /// claim of a source family reservation, a coordinator's inspection of
    /// an adoption), sent with the work's lanes and admission released. The
    /// work runs again with its answer.
    SourceAdoptionCall(SourceAdoptionCallPhase),
}
#[derive(Debug)]
pub(crate) struct AwaitJobStepClaimPhase {
    pub(crate) node_id: sinomo_core::node::NodeId,
    pub(crate) job_id: String,
    pub(crate) deadline: Option<std::time::Instant>,
}
#[derive(Debug)]
pub(crate) struct AwaitJobEndPhase {
    pub(crate) node_id: sinomo_core::node::NodeId,
    /// The node's count of ended jobs, read before the request read the job.
    pub(crate) seen: u64,
    /// The requester's budget, if it set one.
    pub(crate) deadline: Option<std::time::Instant>,
    /// The requester's departure, as the request's service observed it.
    pub(crate) cancellation: Option<crate::DfsCancellationFlag>,
    /// The record of the shard that holds the job, as this node's projection
    /// showed it, and the watch on that projection: the wait also ends when
    /// the projection shows the shard at a higher epoch, or no longer shows
    /// it after showing it at or past that record's epoch.
    pub(crate) record: Option<AwaitedShardRecord>,
}
/// The shard record a wait for a job's end watches.
pub(crate) struct AwaitedShardRecord {
    pub(crate) shard: crate::DfsMetadataShardConfig,
    pub(crate) watch: Box<dyn crate::DfsConfigurationChangeWatch>,
}
impl std::fmt::Debug for AwaitedShardRecord {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AwaitedShardRecord")
            .field("shard", &self.shard)
            .finish_non_exhaustive()
    }
}
/// Whether the publication `watch` observes moved the shard `followed`
/// follows ([`crate::service_record_follow::DfsFollowedShardRecord`]): it
/// holds the shard at a higher epoch, or no longer holds it after a
/// publication caught up with the record. A publication that cannot tell,
/// that lags the record, or whose record keeps its epoch has not moved it.
fn shard_record_moved(
    followed: &mut crate::service_record_follow::DfsFollowedShardRecord,
    watch: &dyn crate::DfsConfigurationChangeWatch,
) -> bool {
    watch
        .held_shard_records(&followed.record().file_system_id)
        .is_some_and(|shards| followed.moved_in(&shards))
}
#[derive(Debug)]
pub(crate) struct RemoteReadNamespacePhase {
    /// The read's identity within its request, the same on the re-run.
    pub(crate) key: String,
    pub(crate) read: RemoteTargetNamespacePhase,
}
#[derive(Debug)]
pub(crate) struct AwaitRepairProgressPhase {
    pub(crate) node_id: sinomo_core::node::NodeId,
    pub(crate) object_id: crate::DfsObjectId,
    pub(crate) version: crate::DfsVersion,
    pub(crate) seen: u64,
    pub(crate) deadline: Option<std::time::Instant>,
}
#[derive(Debug)]
pub(crate) struct RemoteTargetNamespacePhase {
    pub(crate) actor: Arc<DfsSourceAdoptionActor>,
    pub(crate) command: crate::DfsNamespaceCommand,
    pub(crate) pending: crate::service_state::PendingRoutedNamespaceOp,
    /// The requester's budget, if the request this phase runs for set one.
    pub(crate) deadline: Option<std::time::Instant>,
    /// The step claim of the job whose step handed this phase off.
    pub(crate) job_claim: Option<crate::maintenance::job_claims::DfsJobStepClaim>,
}
#[derive(Debug)]
pub(crate) enum CompletedRemoteNamespacePhase {
    TargetPublished(
        CompletedRemoteTargetNamespacePhase,
        Option<crate::maintenance::job_claims::DfsJobStepClaim>,
    ),
    /// A file sync's repair wait ended: progress advanced or the deadline came.
    RepairProgress {
        object_id: crate::DfsObjectId,
        version: crate::DfsVersion,
        deadline: Option<std::time::Instant>,
    },
    /// The step claim a request waited for on the job `job_id` was
    /// released, or the request's deadline came.
    JobStepClaimReleased { job_id: String },
    /// A job on the node ended while the request waited for another
    /// request's job at its paths, or its requester's budget ended or it left.
    JobEnded,
    /// A read the request yielded came back from its primary, or failed as
    /// its send would have failed on the request's own run.
    ReadAnswered {
        key: String,
        answer: std::result::Result<CompletedRemoteTargetNamespacePhase, crate::DfsError>,
        job_claim: Option<crate::maintenance::job_claims::DfsJobStepClaim>,
    },
    /// A source adoption call came back, or failed as its send failed.
    SourceAdoptionAnswered {
        key: String,
        answer: std::result::Result<DfsSourceAdoptionRpcResponse, crate::DfsError>,
        job_claim: Option<crate::maintenance::job_claims::DfsJobStepClaim>,
    },
}
#[derive(Clone, Debug)]
pub(crate) struct CompletedRemoteTargetNamespacePhase {
    pub(crate) command: crate::DfsNamespaceCommand,
    pub(crate) pending: crate::service_state::PendingRoutedNamespaceOp,
    pub(crate) response: crate::DfsNamespaceResponse,
    pub(crate) target: NodeId,
}
impl RemoteNamespacePhase {
    /// Hold `claim`, the step claim of the job whose step handed this phase
    /// off, until the phase completes: its completion gives the claim to the
    /// run that takes its result, and a failed or dropped phase releases it.
    /// A phase no job step hands off gives the claim back.
    pub(crate) fn carry_job_claim(
        &mut self,
        claim: crate::maintenance::job_claims::DfsJobStepClaim,
    ) -> Option<crate::maintenance::job_claims::DfsJobStepClaim> {
        let slot = match self {
            Self::PublishTarget(phase) => &mut phase.job_claim,
            Self::ReadAtPrimary(phase) => &mut phase.read.job_claim,
            Self::SourceAdoptionCall(phase) => &mut phase.job_claim,
            Self::AwaitRepairProgress(_) | Self::AwaitJobStepClaim(_) | Self::AwaitJobEnd(_) => {
                return Some(claim);
            }
        };
        let mut claim = claim;
        claim.enter_phase();
        *slot = Some(claim);
        None
    }

    /// Release the step claim this phase holds, if any.
    pub(crate) fn release_job_claim(&mut self) {
        let claim = match self {
            Self::PublishTarget(phase) => phase.job_claim.take(),
            Self::ReadAtPrimary(phase) => phase.read.job_claim.take(),
            Self::SourceAdoptionCall(phase) => phase.job_claim.take(),
            Self::AwaitRepairProgress(_) | Self::AwaitJobStepClaim(_) | Self::AwaitJobEnd(_) => {
                None
            }
        };
        if let Some(mut claim) = claim {
            claim.leave_phase();
        }
    }

    /// The node a phase that can come back undecided goes to, with the
    /// records it is sent under: an owned target phase's coordinator-shard
    /// and receiver records, a source adoption call's records of the shard
    /// whose primary it calls and of the other shards that primary checks
    /// it against. `None` for any other phase.
    pub(crate) fn target_records(&self) -> Option<(NodeId, Vec<crate::DfsMetadataShardConfig>)> {
        match self {
            Self::PublishTarget(phase) => Some((
                phase.pending.primary_node_id.clone(),
                phase
                    .command
                    .coordinator_shard
                    .iter()
                    .chain(phase.command.authority_shards.iter())
                    .cloned()
                    .collect(),
            )),
            Self::SourceAdoptionCall(phase) => Some((
                phase.shard.primary_node_id.clone(),
                std::iter::once(&phase.shard)
                    .chain(&phase.under)
                    .cloned()
                    .collect(),
            )),
            Self::AwaitRepairProgress(_)
            | Self::ReadAtPrimary(_)
            | Self::AwaitJobStepClaim(_)
            | Self::AwaitJobEnd(_) => None,
        }
    }
    /// Runs after the normal host releases its mutation/service lane. The
    /// actor registry continues to own the actual physical source fences.
    pub(crate) fn dispatch(
        self,
    ) -> std::result::Result<CompletedRemoteNamespacePhase, crate::DfsError> {
        match self {
            Self::PublishTarget(mut phase) => {
                let job_claim = phase.job_claim.take();
                let file_system_id = phase.command.file_system_id.clone();
                match phase.dispatch() {
                    Ok(completed) => Ok(CompletedRemoteNamespacePhase::TargetPublished(
                        completed, job_claim,
                    )),
                    Err(error) => {
                        end_refused_job_claim(job_claim, &file_system_id, &error);
                        Err(error)
                    }
                }
            }
            Self::AwaitRepairProgress(phase) => {
                crate::repair_executor::repair_executor_wait_for_progress(
                    &phase.node_id,
                    phase.seen,
                    phase.deadline,
                );
                Ok(CompletedRemoteNamespacePhase::RepairProgress {
                    object_id: phase.object_id,
                    version: phase.version,
                    deadline: phase.deadline,
                })
            }
            Self::AwaitJobStepClaim(phase) => {
                crate::maintenance::job_claims::wait_for_release(
                    &phase.node_id,
                    &phase.job_id,
                    phase.deadline,
                );
                Ok(CompletedRemoteNamespacePhase::JobStepClaimReleased {
                    job_id: phase.job_id,
                })
            }
            Self::AwaitJobEnd(phase) => {
                let AwaitJobEndPhase {
                    node_id,
                    seen,
                    deadline,
                    cancellation,
                    record,
                } = phase;
                match record {
                    Some(AwaitedShardRecord { shard, mut watch }) => {
                        let mut followed =
                            crate::service_record_follow::DfsFollowedShardRecord::new(shard);
                        crate::maintenance::job_claims::wait_for_job_end_or_record_move(
                            &node_id,
                            seen,
                            deadline,
                            cancellation.as_ref(),
                            watch.as_mut(),
                            |watch| shard_record_moved(&mut followed, watch),
                        );
                    }
                    None => {
                        crate::maintenance::job_claims::wait_for_job_end(
                            &node_id,
                            seen,
                            deadline,
                            cancellation.as_ref(),
                        );
                    }
                }
                Ok(CompletedRemoteNamespacePhase::JobEnded)
            }
            // The read's own failure is its answer: the re-run meets it where
            // the read would have been sent.
            Self::ReadAtPrimary(mut phase) => {
                let job_claim = phase.read.job_claim.take();
                Ok(CompletedRemoteNamespacePhase::ReadAnswered {
                    key: phase.key,
                    answer: phase.read.dispatch(),
                    job_claim,
                })
            }
            Self::SourceAdoptionCall(phase) => phase.dispatch(),
        }
    }
}
/// The phase holding `claim` failed with `error`. A refusal by a shard's
/// pending membership handoff leaves the job due once that handoff ends,
/// not at the claim's release.
fn end_refused_job_claim(
    claim: Option<crate::maintenance::job_claims::DfsJobStepClaim>,
    file_system_id: &crate::DfsFileSystemId,
    error: &crate::DfsError,
) {
    let Some(mut claim) = claim else {
        return;
    };
    // The phase's failure decides what its job waits for.
    claim.leave_phase();
    if let Some(handoff) = crate::maintenance::job_triggers::RefusingHandoff::in_refusal(
        file_system_id,
        &error.to_string(),
    ) && let Some((root, shard)) = claim.take_due()
    {
        crate::maintenance::job_triggers::request_jobs_turn_after_handoff(&root, handoff, [shard]);
    }
}
/// Call `target`. When `requester` is set, the call is driven as a future and
/// ends as soon as the requester leaves: the serving node sees its stream end.
fn call_until_requester_leaves(
    transport: &dyn sinomo_module::ComponentObjectRpcTransport,
    runtime: &tokio::runtime::Handle,
    target: &sinomo_core::node::NodeId,
    call: sinomo_core::network::ObjectRpcCall,
    options: sinomo_core::network::ClusterObjectRpcOptions,
    requester: Option<crate::DfsCancellationFlag>,
) -> std::result::Result<sinomo_core::network::ObjectRpcResult, sinomo_core::network::NetworkError>
{
    let Some(requester) = requester else {
        return transport.call(target, call, options, true);
    };
    let run = || {
        runtime.block_on(async {
            tokio::select! {
                biased;
                () = requester.cancelled() => Err(sinomo_core::network::NetworkError::delivery_failed(
                    "read with lanes released",
                    sinomo_core::network::NetworkDeliveryState::PossiblyApplied,
                    "the requester left before the read was answered",
                )),
                result = transport.call_async(target, call, options, true) => result,
            }
        })
    };
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(run)
        }
        _ => run(),
    }
}

impl RemoteTargetNamespacePhase {
    fn dispatch(self) -> std::result::Result<CompletedRemoteTargetNamespacePhase, crate::DfsError> {
        // Without a budget the call ends on its answer or the network's
        // verdict.
        let remaining = self.deadline.map(|deadline| {
            deadline
                .checked_duration_since(std::time::Instant::now())
                .filter(|value| !value.is_zero())
        });
        let Some(remaining) = remaining.map_or(Some(None), |remaining| remaining.map(Some)) else {
            return Err(crate::DfsError::NetworkDelivery {
                delivery_state: sinomo_core::network::NetworkDeliveryState::DefinitelyNotSent,
                message: "remote namespace phase expired before dispatch".into(),
            });
        };
        let frame = self
            .actor
            .next_frame
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let message = crate::build_dfs_routed_message(
            &self.actor.node,
            &self.pending.primary_node_id,
            frame,
            frame,
            crate::DfsNetworkMessage::NamespaceRequest(self.command.clone()),
        );
        let (envelope, call) = crate::dfs_routed_call_rpc_call(crate::DfsRoutedCall {
            message,
            attachment: None,
        })
        .map_err(crate::DfsError::from_network)?;
        // A test pauses an owned target phase; a read is not one.
        #[cfg(any(test, feature = "test-support"))]
        if !matches!(
            self.command.operation,
            crate::DfsNamespaceOperation::LookupPath { .. }
                | crate::DfsNamespaceOperation::LookupPaths { .. }
                | crate::DfsNamespaceOperation::MetadataQuery { .. }
        ) {
            crate::source_adoption_test::capture_and_pause(
                &self.actor.data_root,
                &envelope,
                &self.actor.runtime,
            );
        }
        let options = sinomo_core::network::ClusterObjectRpcOptions::default()
            .with_destination_process_affinity(
                sinomo_core::network::DestinationProcessAffinity::MainDaemon,
            );
        let (options, call) = match remaining {
            Some(remaining) => (options.with_overall_timeout(remaining), {
                let mut call = call;
                call.request = crate::routes::with_dfs_request_budget(call.request, remaining);
                call
            }),
            None => (options, call),
        };
        let mut result = match call_until_requester_leaves(
            self.actor.transport.as_ref(),
            &self.actor.runtime,
            &self.pending.primary_node_id,
            call,
            options,
            crate::node_transport::current_dfs_send_cancellation(),
        ) {
            Ok(result) => result,
            Err(cause) => {
                return Err(crate::DfsError::from_network(cause));
            }
        };
        tokio::task::block_in_place(|| {
            self.actor
                .runtime
                .block_on(result.materialize_value_body(64 * 1024 * 1024))
        })
        .map_err(crate::DfsError::from_network)?;
        let response: crate::DfsMessageResponse = result
            .response
            .decode_body()
            .map_err(crate::DfsError::from_network)?;
        if response.request_id != envelope.request_id {
            return Err(crate::DfsError::NetworkDelivery {
                delivery_state: sinomo_core::network::NetworkDeliveryState::PossiblyApplied,
                message: "remote namespace response changed its native envelope identity".into(),
            });
        }
        let namespace = response
            .outbound_messages
            .into_iter()
            .find_map(|message| {
                if message.source_node_id != self.pending.primary_node_id
                    || message.target_node_id != self.actor.node
                {
                    return None;
                }
                match message.message {
                    crate::DfsNetworkMessage::NamespaceResponse(response)
                        if response.request_id == self.command.request_id =>
                    {
                        Some(response)
                    }
                    _ => None,
                }
            })
            .ok_or_else(|| crate::DfsError::NetworkDelivery {
                delivery_state: sinomo_core::network::NetworkDeliveryState::PossiblyApplied,
                message: "remote namespace phase omitted its correlated native response".into(),
            })?;
        // A job phase's answer that decides nothing leaves the phase's
        // outcome unknown, as a lost reply does: no outcome is recorded for
        // it, and its job sends the same phase again.
        if crate::service_routed_namespace::namespace_operation_is_job_phase(
            &self.command.operation,
        ) && !crate::service_routed_namespace::job_phase_answer_decides(&namespace.result)
            && let crate::DfsNamespaceResult::Rejected { reason, .. } = &namespace.result
        {
            return Err(crate::DfsError::NetworkDelivery {
                delivery_state: sinomo_core::network::NetworkDeliveryState::PossiblyApplied,
                message: format!(
                    "job phase {} at {} decided nothing: {reason}",
                    self.command.request_id, self.pending.primary_node_id
                ),
            });
        }
        Ok(CompletedRemoteTargetNamespacePhase {
            target: self.pending.primary_node_id.clone(),
            command: self.command,
            pending: self.pending,
            response: namespace,
        })
    }
}
impl<T: crate::DfsMessageTransport> crate::NetworkedDfsService<T> {
    pub(crate) fn complete_remote_namespace_phase(
        &mut self,
        completed: CompletedRemoteNamespacePhase,
    ) -> std::result::Result<(), crate::DfsError> {
        if !matches!(
            completed,
            CompletedRemoteNamespacePhase::ReadAnswered { .. }
        ) {
            // A phase that changed another shard ends what the reads before
            // it observed: the re-run reads that shard again.
            self.answered_remote_reads.clear();
        }
        let completed = match completed {
            CompletedRemoteNamespacePhase::TargetPublished(completed, job_claim) => {
                // The re-run steps the job under the claim its phase held.
                if let Some(claim) = job_claim {
                    self.namespace_execution.hold_job_claim(claim);
                }
                completed
            }
            CompletedRemoteNamespacePhase::SourceAdoptionAnswered {
                key,
                answer,
                job_claim,
            } => {
                self.answered_source_adoption_calls.insert(key, answer);
                if let Some(claim) = job_claim {
                    self.namespace_execution.hold_job_claim(claim);
                }
                return Ok(());
            }
            CompletedRemoteNamespacePhase::ReadAnswered {
                key,
                answer,
                job_claim,
            } => {
                // The re-run's read takes this answer in place of a send.
                self.answered_remote_reads.insert(key, answer);
                if let Some(claim) = job_claim {
                    self.namespace_execution.hold_job_claim(claim);
                }
                return Ok(());
            }
            // The re-run reads its job again, and the job it waited for
            // answers it if that job ended meanwhile.
            CompletedRemoteNamespacePhase::JobStepClaimReleased { job_id } => {
                self.awaited_namespace_job = Some(job_id);
                return Ok(());
            }
            // The re-run reads its paths afresh.
            CompletedRemoteNamespacePhase::JobEnded => return Ok(()),
            CompletedRemoteNamespacePhase::RepairProgress {
                object_id,
                version,
                deadline,
            } => {
                // The re-run file sync keeps the original wait's deadline.
                self.file_sync_wait_deadline = Some((object_id, version, deadline));
                return Ok(());
            }
        };
        let request = completed.command.request_id.clone();
        self.pending_routed_namespace_ops
            .insert(request.clone(), completed.pending);
        self.handle_namespace_response(completed.target, completed.response)?;
        let pending = self
            .pending_routed_namespace_ops
            .remove(&request)
            .ok_or_else(|| crate::DfsError::Metadata {
                message: "remote phase lost its exact pending response fence".into(),
            })?;
        let outcome = pending.result.ok_or_else(|| crate::DfsError::Metadata {
            message: "remote phase response did not settle its exact request".into(),
        })?;
        self.completed_remote_namespace_phases
            .insert(request, outcome);
        Ok(())
    }
}

#[cfg(test)]
mod requester_departure_tests {
    use super::*;

    /// A carrier whose call is never answered.
    struct SilentCarrier;

    impl sinomo_module::ComponentObjectRpcTransport for SilentCarrier {
        fn call(
            &self,
            _target: &NodeId,
            _call: sinomo_core::network::ObjectRpcCall,
            _options: sinomo_core::network::ClusterObjectRpcOptions,
            _observe: bool,
        ) -> std::result::Result<
            sinomo_core::network::ObjectRpcResult,
            sinomo_core::network::NetworkError,
        > {
            Err(sinomo_core::network::NetworkError::delivery_failed(
                "silent carrier",
                sinomo_core::network::NetworkDeliveryState::DefinitelyNotSent,
                "the blocking call is not the one a leaving requester drives",
            ))
        }

        fn call_async<'a>(
            &'a self,
            _target: &'a NodeId,
            _call: sinomo_core::network::ObjectRpcCall,
            _options: sinomo_core::network::ClusterObjectRpcOptions,
            _observe: bool,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = std::result::Result<
                            sinomo_core::network::ObjectRpcResult,
                            sinomo_core::network::NetworkError,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            Box::pin(std::future::pending())
        }
    }

    /// A read made with its request's lanes released ends when its requester
    /// leaves, not at its budget or the network's verdict.
    #[test]
    fn a_read_with_lanes_released_ends_when_its_requester_leaves() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let requester = crate::DfsCancellationFlag::new();
        let leaving = requester.clone();
        let handle = runtime.handle().clone();
        let read = std::thread::spawn(move || {
            let call = sinomo_core::network::ObjectRpcCall {
                request: sinomo_core::network::ObjectRpcRequest::from_encoded_body(
                    crate::DFS_DATA_NAMESPACE_ROUTE,
                    "dfs",
                    Vec::new(),
                ),
                body: sinomo_core::network::ObjectRpcBodySource::empty(),
            };
            call_until_requester_leaves(
                &SilentCarrier,
                &handle,
                &NodeId::generate(),
                call,
                sinomo_core::network::ClusterObjectRpcOptions::default(),
                Some(requester),
            )
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!read.is_finished(), "the read waits for its answer");
        let left = std::time::Instant::now();
        leaving.cancel();
        let ended = read.join().unwrap();
        assert!(left.elapsed() < std::time::Duration::from_secs(5));
        assert!(
            matches!(
                &ended,
                Err(error) if error.delivery_state()
                    == Some(sinomo_core::network::NetworkDeliveryState::PossiblyApplied)
            ),
            "{:?}",
            ended.as_ref().err()
        );
    }
}

#[cfg(test)]
mod record_move_tests {
    use super::shard_record_moved;
    use crate::maintenance::job_claims::{jobs_ended, wait_for_job_end_or_record_move};
    use crate::service_record_follow::DfsFollowedShardRecord;
    use crate::{DfsFileSystemId, DfsMetadataShardConfig};
    use sinomo_core::node::NodeId;
    use std::collections::VecDeque;
    use std::time::{Duration, Instant};

    /// The shards a projection holds; `None` when it cannot tell.
    type Held = Option<Vec<DfsMetadataShardConfig>>;

    /// A projection that holds `held` and replaces it with each of `changes`
    /// in turn, one per wait; after the last one nothing changes.
    struct ScriptedProjection {
        held: Held,
        changes: VecDeque<Held>,
    }

    impl crate::DfsConfigurationChangeWatch for ScriptedProjection {
        fn wait_for_change(&mut self, wait: Duration) -> Result<bool, sinomo_core::kv::KvError> {
            match self.changes.pop_front() {
                Some(next) => {
                    self.held = next;
                    Ok(true)
                }
                None => {
                    // The wait's own deadline bounds this.
                    std::thread::sleep(wait);
                    Ok(false)
                }
            }
        }

        fn waker(&self) -> std::sync::Arc<dyn Fn() + Send + Sync> {
            std::sync::Arc::new(|| {})
        }

        fn held_shard_records(
            &self,
            file_system_id: &DfsFileSystemId,
        ) -> Option<Vec<DfsMetadataShardConfig>> {
            self.held.clone().map(|shards| {
                shards
                    .into_iter()
                    .filter(|shard| shard.file_system_id == *file_system_id)
                    .collect()
            })
        }
    }

    fn record(epoch: u64, primary: &str, replicas: &[&str]) -> DfsMetadataShardConfig {
        DfsMetadataShardConfig {
            file_system_id: crate::sifs_file_system_id(),
            shard_id: "job-end-record".into(),
            primary_node_id: NodeId::from_legacy_named(primary).unwrap(),
            replica_node_ids: replicas
                .iter()
                .map(|replica| NodeId::from_legacy_named(*replica).unwrap())
                .collect(),
            epoch,
            assignment: crate::DfsMetadataShardAssignment::Root,
            default_policy: sinomo_core::DfsObjectPolicy::ReplicatedEventual,
        }
    }

    /// Wait, until a short deadline, for a job's end on a node where none
    /// ends or for the shard holding the job to move past `shard`. Returns
    /// whether the wait woke before its deadline.
    fn woken(shard: &DfsMetadataShardConfig, held: Held, changes: Vec<Held>) -> bool {
        let node = NodeId::from_legacy_named("job-end-record-node").unwrap();
        let mut projection = ScriptedProjection {
            held,
            changes: changes.into(),
        };
        let seen = jobs_ended(&node);
        let deadline = Some(Instant::now() + Duration::from_millis(50));
        let mut followed = DfsFollowedShardRecord::new(shard.clone());
        wait_for_job_end_or_record_move(&node, seen, deadline, None, &mut projection, |watch| {
            shard_record_moved(&mut followed, watch)
        })
    }

    /// The served request's wait for another request's job ends only when
    /// the shard that holds the job moves: to a higher epoch, or out of the
    /// projection after the projection showed it at or past the record the
    /// request read. Not on a change that keeps the epoch, not on a
    /// projection that lags the record, not on one without the shard before
    /// any caught up with the record, and not on one that cannot tell.
    #[test]
    fn a_job_end_wait_wakes_only_when_the_shard_moves_or_goes() {
        let holds = |record: &DfsMetadataShardConfig| Some(vec![record.clone()]);
        let shard = record(3, "job-end-b", &["job-end-a", "job-end-c"]);
        let same_epoch = record(3, "job-end-b", &["job-end-c", "job-end-d"]);
        let lagging = record(2, "job-end-a", &["job-end-b", "job-end-c"]);
        let moved = record(4, "job-end-c", &["job-end-b", "job-end-d"]);
        let other = DfsMetadataShardConfig {
            shard_id: "job-end-other".into(),
            ..record(5, "job-end-a", &[])
        };
        assert!(
            !woken(&shard, holds(&shard), vec![holds(&same_epoch)]),
            "a change that keeps the epoch does not wake the wait"
        );
        assert!(
            !woken(&shard, holds(&lagging), vec![holds(&shard)]),
            "a projection behind the record does not wake the wait"
        );
        assert!(
            !woken(&shard, None, vec![None]),
            "a projection that cannot tell does not wake the wait"
        );
        assert!(
            woken(
                &shard,
                holds(&shard),
                vec![holds(&same_epoch), holds(&moved)]
            ),
            "a record at a higher epoch wakes the wait"
        );
        assert!(
            woken(&shard, holds(&lagging), vec![holds(&moved)]),
            "so does one that arrives after a lagging projection"
        );
        assert!(
            !woken(&shard, holds(&lagging), vec![Some(vec![other.clone()])]),
            "a projection without the shard before one caught up does not wake the wait"
        );
        assert!(
            woken(&shard, holds(&shard), vec![Some(vec![other])]),
            "a projection that no longer holds the shard after one caught up wakes it"
        );
    }
}

use crate::{
    ContentStoreError, DfsDistributedError, DfsFileSystemId, DfsObjectId, DfsVersion,
    MetadataBackendError,
};
use serde::{Deserialize, Serialize};
use sinomo_core::DfsObjectPolicy;
use sinomo_core::kv::KvError;
use sinomo_core::network::NetworkDeliveryState;
use sinomo_core::node::NodeId;
use thiserror::Error;

const DFS_REPLICA_NOT_DESIRED_REASON_PREFIX: &str =
    "local node is not a desired replica for DFS write intent ";

/// Error type shared by DFS metadata, content, routing, and service code.
#[derive(Debug, Error, Clone, Eq, PartialEq)]
pub enum DfsError {
    #[error("unknown filesystem: {file_system_id}")]
    UnknownFileSystem { file_system_id: DfsFileSystemId },
    #[error("unknown object: {object_id}")]
    UnknownObject { object_id: DfsObjectId },
    #[error("unsupported DFS policy for local-owned service: {policy:?}")]
    UnsupportedPolicy { policy: DfsObjectPolicy },
    #[error("node {local_node_id} cannot own object {object_id}; owner is {owner_node_id}")]
    NotObjectOwner {
        object_id: DfsObjectId,
        owner_node_id: NodeId,
        local_node_id: NodeId,
    },
    #[error("network error: {message}")]
    Network { message: String },
    /// A request failed at a transport boundary which can classify whether
    /// the peer may already have applied it. Mutation callers must preserve
    /// `PossiblyApplied` instead of treating it like a safe fresh retry.
    #[error("network delivery {delivery_state:?}: {message}")]
    NetworkDelivery {
        message: String,
        delivery_state: NetworkDeliveryState,
    },
    #[error("serialization error: {message}")]
    Serialization { message: String },
    #[error("content store error: {message}")]
    ContentStore { message: String },
    #[error("DFS content file too large: {message}")]
    ContentFileTooLarge { message: String },
    #[error("insufficient DFS content storage: {message}")]
    InsufficientContentSpace { message: String },
    #[error("distributed DFS error: {message}")]
    Distributed { message: String },
    #[error("DFS write precondition failed: {failure:?}")]
    WritePreconditionFailed {
        failure: crate::DfsWritePreconditionFailure,
    },
    #[error("conditional write unsupported at {path}: {reason}")]
    UnsupportedWritePrecondition { path: String, reason: String },
    /// The operation's complete body is durable on the shard primary but did
    /// not commit in this attempt. It can still commit through a retry with
    /// the same operation id or through prepared-change recovery on this or a
    /// successor primary, so it is neither a success nor a failure. Callers
    /// must not report it as a failure and must not retry it under a new
    /// operation id.
    #[error(
        "metadata shard {shard_id} epoch {epoch}: outcome of operation {operation_id} is unknown ({cause}); retry with the same operation id"
    )]
    MetadataCommitOutcomeUnknown {
        file_system_id: DfsFileSystemId,
        shard_id: String,
        epoch: u64,
        /// The prepared operation id.
        operation_id: String,
        cause: DfsCommitOutcomeUnknownCause,
        /// Set when the shard record names another primary.
        current_primary_node_id: Option<NodeId>,
    },
    #[error(
        "DFS write operation {operation_id} for object {object_id} was already bound to a different payload"
    )]
    WriteOperationIdConflict {
        operation_id: String,
        object_id: DfsObjectId,
    },
    #[error(
        "DFS write operation {operation_id} for object {object_id} requires authoritative reconciliation: {reason}"
    )]
    WriteReconciliationRequired {
        operation_id: String,
        object_id: DfsObjectId,
        reason: String,
    },
    #[error("DFS write configuration is awaiting a coherent authoritative projection")]
    WriteConfigurationPending,
    /// A metadata-shard reconfiguration has been durably recorded but cannot
    /// become active until the retiring authority and every required target
    /// have produced the exact handoff evidence.
    ///
    /// This is a reactive wait state, not a transport or control-plane
    /// failure. Callers which own reconciliation should park on the handoff,
    /// shard-authority, completion-proof, and replica-progress generations
    /// instead of retrying it on a generic failure timer.
    #[error(
        "metadata shard {shard_id} membership or primary-role change from epoch {retiring_epoch} to {desired_epoch} is fenced and parked pending exact DFS catch-up of every retiring and desired member"
    )]
    MetadataShardMembershipHandoffParked {
        file_system_id: DfsFileSystemId,
        shard_id: String,
        handoff_id: String,
        retiring_epoch: u64,
        desired_epoch: u64,
    },
    #[error(
        "metadata storage preparation at {root:?} remains pending after {processed_records} records"
    )]
    StoragePreparationPending {
        root: std::path::PathBuf,
        processed_records: usize,
    },
    #[error("metadata backend error: {message}")]
    Metadata { message: String },
    #[error("metadata backend error: {message}")]
    MetadataRejection {
        code: crate::DfsMetadataRejectionCode,
        message: String,
    },
    #[error("invalid DFS replication policy: {message}")]
    InvalidReplicationPolicy { message: String },
    #[error("content hash mismatch: expected {expected}, actual {actual}")]
    ContentHashMismatch { expected: String, actual: String },
    /// The current metadata authority durably withdrew a stale replica receipt
    /// after the receiver could no longer open the exact committed content.
    /// The committed intent remains authoritative and maintenance must repair
    /// this desired replica from another exact-version source.
    #[error(
        "DFS commit content repair pending for object {object_id} version {version} ({content_hash})"
    )]
    CommitContentRepairPending {
        object_id: DfsObjectId,
        version: DfsVersion,
        content_hash: String,
    },
    /// A receipt publisher planned against an older receipt-slot generation:
    /// a later withdrawal superseded its attempt. Callers re-plan from the
    /// current tables instead of retrying the superseded evidence.
    #[error(
        "DFS receipt slot of object {object_id} version {version} replica {replica_node_id} is at generation {current}, superseding planned generation {expected}"
    )]
    ReceiptGenerationSuperseded {
        object_id: DfsObjectId,
        version: DfsVersion,
        replica_node_id: NodeId,
        expected: u64,
        current: u64,
    },
    #[error("unauthorized DFS replica command from {source_node_id}: {reason}")]
    UnauthorizedReplicaCommand {
        source_node_id: NodeId,
        reason: String,
    },
    #[error(
        "stale owner epoch for filesystem {file_system_id}: local node {local_node_id}, primary {primary_node_id}, epoch {epoch}"
    )]
    StaleOwnerEpoch {
        file_system_id: DfsFileSystemId,
        local_node_id: NodeId,
        primary_node_id: NodeId,
        epoch: u64,
    },
    /// A transient, retriable rejection: the path participates in an
    /// in-flight cross-shard move (or equivalent exclusive maintenance) and
    /// mutations must retry once it settles. Maps to `EAGAIN` at the POSIX
    /// boundary.
    #[error("path {path} is moving between metadata shards; retry the operation")]
    Busy { path: String },
    /// A later write owns this row. The original receipt still needs
    /// its own generation and authority checks once that write settles.
    #[error("a prepared write reserves the receipt projection for object {object_id}")]
    ReceiptPublicationReserved { object_id: DfsObjectId },
    /// Another live holder has the placement job's permit, such as a
    /// placement request that waits for the admission this caller holds.
    /// The caller hands back whatever it holds and runs again on the
    /// publication that shows the permit released.
    #[error(
        "placement reconciliation job {job_id} is busy behind an active metadata mutation permit; automatic expiry is unsafe without metadata fencing; restart the owning daemon for guarded recovery, while a permanently removed node requires operator intervention after member revocation"
    )]
    PlacementPermitBusy {
        file_system_id: DfsFileSystemId,
        job_id: String,
    },
    /// The shard's storage is closed for preparation or conversion. It
    /// refused the request before any effect; the caller tries again later.
    #[error("metadata shard storage is {cause}; retry the operation: {detail}")]
    ShardStorageClosed {
        cause: DfsShardStorageClosedCause,
        detail: String,
    },
    /// Another holder kept a mounted-mutation outbox lock for the whole
    /// bounded wait. Nothing was decided: the same request made again can
    /// succeed.
    #[error("timed out acquiring mounted-mutation outbox lock {lock} after {waited_millis} ms")]
    MountedMutationOutboxBusy { lock: String, waited_millis: u64 },
    /// A background pass parked a read whose shard primary it could not
    /// reach, instead of waiting for the shard's record. Nothing was read;
    /// the pass tries the read again later.
    #[error(
        "read of metadata shard {shard_id} at epoch {epoch} parked: its primary {primary_node_id} was not reached"
    )]
    RecordWaitParked {
        file_system_id: DfsFileSystemId,
        shard_id: String,
        epoch: u64,
        primary_node_id: NodeId,
    },
    /// A read named one exact shard record, and that record changed while
    /// the read followed it. The read plans again at the current record.
    #[error("metadata shard {shard_id} record changed past epoch {epoch}; the read plans again")]
    ShardRecordChanged {
        file_system_id: DfsFileSystemId,
        shard_id: String,
        epoch: u64,
    },
    /// A read that asked every shard found no deciding answer and needs the
    /// answer of a shard whose primary it did not reach. That shard's record
    /// stands and its re-send time came: the read asks every shard again.
    #[error(
        "metadata shard {shard_id} at epoch {epoch} is due to be asked again; the read plans again"
    )]
    ShardAnswerDue {
        file_system_id: DfsFileSystemId,
        shard_id: String,
        epoch: u64,
    },
    #[error("directory is not empty: {path}")]
    DirectoryNotEmpty { path: String },
    #[error("path already exists: {path}")]
    AlreadyExists { path: String },
    /// Publication finished earlier bodies still prepared over the rows of
    /// `operation_id` and then refused that operation's body, which was
    /// computed before they took effect. Nothing of it was prepared; its
    /// producer computes it again from the current rows. A caller that sees
    /// it tries again.
    #[error(
        "prepared operation {operation_id} was computed before earlier prepared operations {predecessors:?} over its rows were finished; it is computed again from the current rows"
    )]
    PredecessorFinished {
        operation_id: String,
        predecessors: Vec<String>,
    },
    #[error(
        "directory {path} changed before the namespace batch committed: expected version {expected_version}, current version {current_version}"
    )]
    StaleDirectoryVersion {
        path: String,
        expected_version: DfsVersion,
        current_version: DfsVersion,
    },
    /// The caller cancelled the operation through the service's
    /// [`DfsCancellationFlag`](crate::DfsCancellationFlag) — typically a budgeted
    /// load giving up while the cluster/DFS link is degraded. Distributed wait
    /// and retry loops return this instead of running out their full timeouts.
    #[error("DFS operation cancelled: {operation}")]
    Cancelled { operation: &'static str },
}

/// Why a metadata shard's storage is closed, so the shard refuses a request
/// before any effect.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum DfsShardStorageClosedCause {
    /// The shard's storage root still awaits its preparation.
    Preparation,
    /// The shard's storage record names a conversion in progress.
    Conversion,
}

impl std::fmt::Display for DfsShardStorageClosedCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Preparation => "awaiting preparation",
            Self::Conversion => "converting",
        })
    }
}

/// Why a durably prepared metadata change did not commit in one attempt.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum DfsCommitOutcomeUnknownCause {
    /// Members the commit requires had not durably acknowledged the prepare
    /// when the wait ended.
    AcknowledgementsMissing {
        required: usize,
        acknowledged: usize,
        missing: Vec<NodeId>,
    },
    /// The shard's live write set is smaller than this commit needs.
    BelowWriteSetFloor { write_set: usize, floor: usize },
    /// The commit's content W exceeds the W the shard record has accepted
    /// (`accepted`), so the shard's N must first rise to `intent_w`.
    ReplicationBelowIntent { accepted: usize, intent_w: usize },
    /// The shard record moved to another epoch or primary.
    RecordChanged { epoch: u64 },
    /// The caller's deadline ended the wait.
    Deadline,
    /// The caller or the host cancelled the attempt.
    Cancelled,
    /// Local continuation of this exact prepare after its projection becomes ready.
    /// Older callers receive the existing interrupted outcome if the owner exits.
    #[serde(rename(serialize = "interrupted"), skip_deserializing)]
    ConfigurationPending { detail: String },
    /// Any other failure after the prepare was durable.
    Interrupted { detail: String },
}

impl std::fmt::Display for DfsCommitOutcomeUnknownCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AcknowledgementsMissing {
                required,
                acknowledged,
                missing,
            } => write!(
                f,
                "{acknowledged} of {required} required acknowledgements, missing {missing:?}"
            ),
            Self::BelowWriteSetFloor { write_set, floor } => {
                write!(
                    f,
                    "write set of {write_set} is below the commit floor {floor}"
                )
            }
            Self::ReplicationBelowIntent { accepted, intent_w } => write!(
                f,
                "the shard accepts content W {accepted}; its N must rise to {intent_w} first"
            ),
            Self::RecordChanged { epoch } => write!(f, "shard record moved to epoch {epoch}"),
            Self::Deadline => f.write_str("caller deadline reached"),
            Self::Cancelled => f.write_str("cancelled"),
            Self::ConfigurationPending { detail } | Self::Interrupted { detail } => {
                write!(f, "interrupted: {detail}")
            }
        }
    }
}

impl DfsError {
    /// Whether publication refused a body computed before earlier prepared
    /// bodies over its rows were finished (see
    /// [`DfsError::PredecessorFinished`]).
    pub fn is_predecessor_finished(&self) -> bool {
        matches!(self, Self::PredecessorFinished { .. })
    }

    /// Whether this error reports a durably prepared change whose outcome is
    /// not yet known.
    pub fn is_commit_outcome_unknown(&self) -> bool {
        matches!(self, Self::MetadataCommitOutcomeUnknown { .. })
    }

    /// Whether the caller's cancellation ended this work, including a commit
    /// wait whose durably prepared change is left with an unknown outcome.
    /// Cancellation stops the caller's pass; it is not an outcome to move past.
    pub fn is_cancellation(&self) -> bool {
        matches!(
            self,
            Self::Cancelled { .. }
                | Self::MetadataCommitOutcomeUnknown {
                    cause: crate::DfsCommitOutcomeUnknownCause::Cancelled,
                    ..
                }
        )
    }

    pub(crate) fn metadata_rejection_code(&self) -> crate::DfsMetadataRejectionCode {
        match self {
            Self::MetadataRejection { code, .. } => *code,
            Self::StoragePreparationPending { .. } => crate::DfsMetadataRejectionCode::StoragePreparationPending,
            _ => crate::DfsMetadataRejectionCode::Other,
        }
    }

    pub(crate) fn from_network(error: sinomo_core::network::NetworkError) -> Self {
        let message = error.to_string();
        match error.delivery_state() {
            Some(delivery_state) => Self::NetworkDelivery {
                message,
                delivery_state,
            },
            None => Self::Network { message },
        }
    }
}

pub(crate) fn dfs_replica_not_desired_reason(intent_id: &str) -> String {
    format!("{DFS_REPLICA_NOT_DESIRED_REASON_PREFIX}{intent_id}")
}

pub(crate) fn dfs_rejection_is_replica_not_desired(
    reason: &str,
    expected_requester_node_id: &NodeId,
    expected_intent_id: &str,
) -> bool {
    reason
        == DfsError::UnauthorizedReplicaCommand {
            source_node_id: expected_requester_node_id.clone(),
            reason: dfs_replica_not_desired_reason(expected_intent_id),
        }
        .to_string()
}

pub(crate) fn dfs_rejection_is_commit_content_repair_pending(
    reason: &str,
    expected_object_id: &DfsObjectId,
    expected_version: &DfsVersion,
    expected_content_hash: &str,
) -> bool {
    reason
        == DfsError::CommitContentRepairPending {
            object_id: expected_object_id.clone(),
            version: expected_version.clone(),
            content_hash: expected_content_hash.to_string(),
        }
        .to_string()
}

fn dfs_error_current_primary(error: &DfsError) -> Option<NodeId> {
    match error {
        DfsError::StaleOwnerEpoch {
            primary_node_id, ..
        } => Some(primary_node_id.clone()),
        _ => None,
    }
}

pub(crate) fn distributed_write_rejection_current_primary(error: &DfsError) -> Option<NodeId> {
    dfs_error_current_primary(error)
}

pub(crate) fn namespace_rejection_current_primary(
    error: &crate::posix_model::DfsPosixError,
) -> Option<NodeId> {
    match error {
        crate::posix_model::DfsPosixError::Dfs(error) => dfs_error_current_primary(error),
        _ => None,
    }
}

/// The text of a [`DfsError::Busy`] refusal, as a rejection reason carries it.
pub(crate) const BUSY_REFUSAL: &str = "is moving between metadata shards";

/// Reconstructs the retriable `Busy` class from a routed-write rejection
/// reason, so `EAGAIN` semantics survive the string-typed wire result.
pub(crate) fn routed_write_rejection_error(reason: &str) -> DfsError {
    if let Some(path) = reason.strip_prefix("path already exists: ") {
        return DfsError::AlreadyExists {
            path: path.to_string(),
        };
    }
    if reason.contains(BUSY_REFUSAL) {
        let path = reason
            .strip_prefix("path ")
            .and_then(|rest| rest.split(" is moving between metadata shards").next())
            .unwrap_or(reason)
            .to_string();
        return DfsError::Busy { path };
    }
    DfsError::Distributed {
        message: reason.to_string(),
    }
}

impl From<ContentStoreError> for DfsError {
    fn from(error: ContentStoreError) -> Self {
        match error {
            ContentStoreError::StoragePreparationPending {
                root,
                processed_records,
            } => Self::StoragePreparationPending {
                root,
                processed_records,
            },
            ContentStoreError::Io { path, source }
                if source.kind() == std::io::ErrorKind::FileTooLarge =>
            {
                Self::ContentFileTooLarge {
                    message: format!("{}: {source}", path.display()),
                }
            }
            error @ ContentStoreError::QuotaExceeded { .. } => Self::InsufficientContentSpace {
                message: error.to_string(),
            },
            ContentStoreError::Io { path, source }
                if matches!(
                    source.kind(),
                    std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
                ) =>
            {
                Self::InsufficientContentSpace {
                    message: format!("{}: {source}", path.display()),
                }
            }
            error => Self::ContentStore {
                message: error.to_string(),
            },
        }
    }
}

impl From<DfsDistributedError> for DfsError {
    fn from(error: DfsDistributedError) -> Self {
        Self::Distributed {
            message: error.to_string(),
        }
    }
}

impl From<MetadataBackendError> for DfsError {
    fn from(error: MetadataBackendError) -> Self {
        match error {
            MetadataBackendError::StoragePreparationPending {
                root,
                processed_records,
            } => Self::StoragePreparationPending {
                root,
                processed_records,
            },
            error @ (MetadataBackendError::Rejected { .. }
            | MetadataBackendError::SourceEpochFenced { .. }) => Self::MetadataRejection {
                code: error.rejection_code(),
                message: error.to_string(),
            },
            MetadataBackendError::WritePreconditionFailed { failure } => Self::WritePreconditionFailed { failure },
            MetadataBackendError::ReceiptGenerationSuperseded {
                object_id,
                version,
                replica_node_id,
                expected,
                current,
            } => Self::ReceiptGenerationSuperseded {
                object_id,
                version,
                replica_node_id,
                expected,
                current,
            },
            MetadataBackendError::AlreadyExists { path } => Self::AlreadyExists { path },
            MetadataBackendError::PredecessorFinished {
                operation_id,
                predecessors,
            } => Self::PredecessorFinished {
                operation_id,
                predecessors,
            },
            MetadataBackendError::DirectoryNotEmpty { path } => Self::DirectoryNotEmpty { path },
            MetadataBackendError::SourceFamilyFenced { path }
            | MetadataBackendError::SourceFamilyChanged { path } => Self::Busy { path },
            error => Self::Metadata {
                message: error.to_string(),
            },
        }
    }
}

impl From<KvError> for DfsError {
    fn from(error: KvError) -> Self {
        Self::Distributed {
            message: error.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sinomo_core::network::NetworkError;

    #[test]
    fn pending_configuration_keeps_the_interrupted_wire_outcome() {
        let detail = DfsError::WriteConfigurationPending.to_string();
        let local = DfsCommitOutcomeUnknownCause::ConfigurationPending {
            detail: detail.clone(),
        };
        let wire = sinomo_core::kv::encode_kv_value(&local).unwrap();
        let old = DfsCommitOutcomeUnknownCause::Interrupted { detail };
        assert_eq!(wire, sinomo_core::kv::encode_kv_value(&old).unwrap());
        assert_eq!(
            sinomo_core::kv::decode_kv_value::<DfsCommitOutcomeUnknownCause>(&wire).unwrap(),
            old
        );
    }

    #[test]
    fn network_conversion_preserves_possibly_applied_delivery_state() {
        let error = DfsError::from_network(NetworkError::delivery_failed(
            "stable DFS write",
            NetworkDeliveryState::PossiblyApplied,
            "response stream closed",
        ));
        assert!(matches!(
            error,
            DfsError::NetworkDelivery {
                delivery_state: NetworkDeliveryState::PossiblyApplied,
                ..
            }
        ));
    }

    #[test]
    fn network_conversion_preserves_definitely_not_sent_delivery_state() {
        let error = DfsError::from_network(NetworkError::delivery_failed(
            "stable DFS write",
            NetworkDeliveryState::DefinitelyNotSent,
            "route unavailable",
        ));
        assert!(matches!(
            error,
            DfsError::NetworkDelivery {
                delivery_state: NetworkDeliveryState::DefinitelyNotSent,
                ..
            }
        ));
    }
}

/// Whether `error` is a shard's refusal to open because its storage is closed:
/// its root awaits storage preparation, or its storage record names a
/// conversion. Either way the shard's state is unknown, not absent.
pub(crate) fn dfs_error_is_closed_shard_storage(error: &DfsError) -> bool {
    closed_shard_storage_cause(error).is_some()
}

/// Why `error` is a closed shard's refusal, if it is one. The refusal is
/// typed once it has crossed a node boundary; a local copy reports it typed
/// as a pending preparation or through the wording of its storage error.
pub(crate) fn closed_shard_storage_cause(error: &DfsError) -> Option<DfsShardStorageClosedCause> {
    match error {
        DfsError::ShardStorageClosed { cause, .. } => Some(*cause),
        DfsError::StoragePreparationPending { .. } => Some(DfsShardStorageClosedCause::Preparation),
        error => closed_shard_storage_cause_in(&error.to_string()),
    }
}

/// The closed-storage cause a storage error's wording names, if any.
pub(crate) fn closed_shard_storage_cause_in(message: &str) -> Option<DfsShardStorageClosedCause> {
    if message.contains(crate::METADATA_SHARD_STORAGE_CONVERTING_REFUSAL) {
        Some(DfsShardStorageClosedCause::Conversion)
    } else if message.contains(crate::METADATA_STORAGE_PREPARATION_PENDING_REFUSAL) {
        Some(DfsShardStorageClosedCause::Preparation)
    } else {
        None
    }
}

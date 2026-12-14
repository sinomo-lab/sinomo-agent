//! A cross-shard move's reservation of the family it moves, on the source
//! shard.
//!
//! The record is a passive namespace job row on the source shard, named by
//! the move's adopt step. It is written when the step captures the moved
//! object's family, and from then on every copy of the shard derives a fence
//! from it: no other body may change the moved object's rows or its
//! namespace entry, so a write to the moving family waits as busy and the
//! move always makes progress.
//!
//! - `Bound`: captured, no destination has claimed it;
//! - `Claimed`: the destination's current primary claimed it for the
//!   adoption it prepares, named by its scope;
//! - `Released`: the destination's adoption committed and the source was
//!   retired in the same body (`Committed`), or the move gave the family back
//!   (`Cancelled`). The fence has ended.
//!
//! A claim goes back to `Bound` at the next attempt only once the
//! destination reports every prepare of the claimed adoption inactive. The
//! row stays `Running` through `Released` until the move's coordinator
//! settles it, so the record that the move retired its source outlives any
//! loss of the coordinator.
use super::*;

/// The family a move reserves on its source shard, and how far its adoption
/// has gone.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DfsSourceFamilyReservation {
    /// The adopt step's phase id.
    pub phase_id: String,
    /// The shard and job of the move's coordinator.
    pub coordinator_shard_id: DfsMetadataShardId,
    pub coordinator_job_id: String,
    /// Digest of the coordinator job's parts the destination checks.
    pub binding_digest: String,
    /// The moved object and its namespace entry on this shard.
    pub object_id: DfsObjectId,
    pub source_path: String,
    /// The source head the capture read.
    pub expected_source: DfsObjectMetadata,
    /// Digest of the captured family's rows, and the journal cut it was
    /// captured at.
    pub family_digest: String,
    pub source_journal_sequence: u64,
    /// The destination shard and the entry it adopts.
    pub target_shard_id: DfsMetadataShardId,
    pub destination: DfsObjectMetadata,
    pub transfer_id: String,
    /// The claim attempt; a claim given back starts the next one.
    pub attempt: u32,
    pub state: DfsSourceFamilyReservationState,
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(tag = "state", rename_all = "kebab-case", deny_unknown_fields)]
pub enum DfsSourceFamilyReservationState {
    Bound,
    Claimed {
        /// The scope of the adoption the destination prepares: its shard,
        /// the epoch it claimed at, and the adoption's operation id, which
        /// names the prepare and every `recover:` replacement of it.
        target: DfsPreparedOperationScope,
    },
    Released {
        outcome: DfsSourceFamilyReservationOutcome,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(tag = "outcome", rename_all = "kebab-case", deny_unknown_fields)]
pub enum DfsSourceFamilyReservationOutcome {
    /// The destination's adoption committed, through `digest` (the claimed
    /// prepare or a `recover:` replacement of it), and the source was
    /// retired in the same body as this outcome.
    Committed {
        digest: DfsPreparedOperationDigest,
        commit: DfsPreparedOperationCommitReference,
    },
    /// The move gave the family back; no destination adopted it.
    Cancelled,
}

/// The parts of a move's coordinator job its destination checks an adoption
/// against. The reservation records their digest and the adoption carries
/// them, so the destination checks them with no call to the coordinator.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DfsSourceAdoptionBinding {
    pub job_id: String,
    pub job_kind: DfsNamespaceJobKind,
    pub job_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_target: Option<String>,
    /// The alias a canonical promotion consumes, when the adoption is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promotion_alias: Option<crate::DfsNamespaceObjectPrecondition>,
    /// What the root adoption of a directory move checks beyond these: the
    /// destination reservation it installs and the count plan it applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory_root: Option<Box<DfsDirectoryRootBinding>>,
}

/// The parts of a directory move's coordinator job its root adoption
/// checks: the job's origin and birth, which name its destination
/// reservation and bind its parent participants, and its count plan.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DfsDirectoryRootBinding {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<DfsNamespaceJobOrigin>,
    #[serde(with = "sinomo_core::timestamp")]
    pub created_at: OffsetDateTime,
    pub count_plan: DfsDirectoryMoveCounts,
}

impl DfsSourceAdoptionBinding {
    pub(crate) fn digest(&self) -> crate::metadata_error::Result<String> {
        let bytes = serde_json::to_vec(self).map_err(|error| {
            crate::metadata_error::MetadataBackendError::Serde(error.to_string())
        })?;
        Ok(blake3::hash(&bytes).to_hex().to_string())
    }

    /// The coordinator job as a directory move's root adoption sees it,
    /// from this binding alone: what the job's destination reservation and
    /// the checks of its parent participants read of it. `None` unless the
    /// binding is a directory move root's.
    pub(crate) fn directory_root_job(
        &self,
        file_system_id: &DfsFileSystemId,
    ) -> Option<DfsNamespaceJobRecord> {
        let root = self.directory_root.as_deref()?;
        (self.job_kind == DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries).then(|| {
            DfsNamespaceJobRecord {
                job_id: self.job_id.clone(),
                file_system_id: file_system_id.clone(),
                origin: root.origin.clone(),
                kind: self.job_kind.clone(),
                status: DfsNamespaceJobStatus::Running,
                root_path: self.job_root.clone(),
                target_path: self.job_target.clone(),
                pending_frames: vec![DfsNamespaceJobFrame::CrossShardDirFinish {
                    source_root: self.job_root.clone(),
                    count_plan: Some(root.count_plan.clone()),
                }],
                processed_object_count: 0,
                created_at: root.created_at,
                updated_at: root.created_at,
                completed_at: None,
                failure_reason: None,
                answer_entries: Vec::new(),
            }
        })
    }
}

/// What an adoption names of the source family reservation it adopts: the
/// destination claims the reservation by it at the source shard's primary.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DfsSourceFamilyRef {
    /// The adopt step's phase id, which names the reservation.
    pub phase_id: String,
    pub source_shard_id: DfsMetadataShardId,
    /// The source head and family digest the reservation captured.
    pub expected_source: DfsObjectMetadata,
    pub family_digest: String,
    pub binding: DfsSourceAdoptionBinding,
}

/// Digest of a captured family's rows, without the journal cut it was read
/// at: the same rows read at a later cut have the same digest.
pub(crate) fn source_family_digest(
    family: &DfsCrossShardSourceFamily,
) -> crate::metadata_error::Result<String> {
    let invalid = |reason: &str| {
        crate::metadata_error::MetadataBackendError::Serde(format!(
            "source family digest: {reason}"
        ))
    };
    let mut rows = serde_json::to_value(family).map_err(|error| invalid(&error.to_string()))?;
    rows.as_object_mut()
        .ok_or_else(|| invalid("family is not a typed object"))?
        .remove("source_journal_sequence")
        .ok_or_else(|| invalid("family has no journal cut"))?;
    let bytes = serde_json::to_vec(&rows).map_err(|error| invalid(&error.to_string()))?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

/// The operation id a destination prepares the adoption of `destination`
/// under: one id per adopted generation and path.
pub(crate) fn adoption_operation_id(destination: &DfsObjectMetadata) -> String {
    format!(
        "namespace:{}",
        crate::namespace::namespace_transaction_id_for_versioned_path(
            "adopt-cross-shard",
            &destination.object_id,
            &destination.version,
            &crate::namespace::normalize_sifs_path(&destination.path),
        )
    )
}

/// Whether `operation_id` is a destination's adoption prepare of a moved
/// family, or a `recover:` replacement of one. Its move's coordinator
/// drives its recovery, under the source's claim of it.
pub(crate) fn is_adoption_operation_id(operation_id: &str) -> bool {
    let mut original = operation_id;
    while let Some((inner, _)) = original
        .strip_prefix("recover:")
        .and_then(|rest| rest.rsplit_once(':'))
    {
        original = inner;
    }
    original.starts_with("namespace:namespace_adopt-cross-shard_")
}

/// Whether `committed` is the prepare `scope` names or a `recover:`
/// replacement of it at a newer epoch of the same shard.
pub(crate) fn commits_claimed_adoption(
    scope: &DfsPreparedOperationScope,
    committed: &DfsPreparedOperationDigest,
) -> bool {
    if committed.file_system_id != scope.file_system_id || committed.shard_id != scope.shard_id {
        return false;
    }
    if committed.operation_id == scope.operation_id {
        return committed.owner_epoch == scope.owner_epoch;
    }
    let (mut operation_id, mut epoch) = (committed.operation_id.as_str(), committed.owner_epoch);
    while let Some(recovered) = recovered_operation_id(operation_id, epoch) {
        let older = recovered
            .strip_prefix("recover:")
            .and_then(|rest| rest.rsplit_once(':'))
            .and_then(|(_, suffix)| suffix.parse::<u64>().ok())
            .filter(|older| *older < epoch);
        if recovered == scope.operation_id {
            return scope.owner_epoch < epoch;
        }
        let Some(older) = older else {
            return false;
        };
        (operation_id, epoch) = (recovered, older);
    }
    false
}

impl DfsSourceFamilyReservation {
    /// The job id of the reservation of `phase_id`'s adopt step.
    pub(crate) fn job_id_for(phase_id: &str) -> String {
        format!(
            "namespace_job_source-family-reservation_{}",
            blake3::hash(phase_id.as_bytes()).to_hex()
        )
    }

    /// Whether the reservation fences its family.
    pub(crate) fn fences(&self) -> bool {
        !matches!(self.state, DfsSourceFamilyReservationState::Released { .. })
    }

    /// The reservation as its job row, `Running` until its coordinator
    /// settles it.
    pub(crate) fn into_job(
        self,
        created_at: OffsetDateTime,
        updated_at: OffsetDateTime,
    ) -> DfsNamespaceJobRecord {
        DfsNamespaceJobRecord {
            job_id: Self::job_id_for(&self.phase_id),
            file_system_id: self.expected_source.file_system_id.clone(),
            origin: None,
            kind: DfsNamespaceJobKind::SourceFamilyReservation,
            status: DfsNamespaceJobStatus::Running,
            root_path: self.source_path.clone(),
            target_path: Some(self.destination.path.clone()),
            pending_frames: vec![DfsNamespaceJobFrame::SourceFamilyReservation {
                reservation: Box::new(self),
            }],
            processed_object_count: 0,
            created_at,
            updated_at,
            completed_at: None,
            failure_reason: None,
            answer_entries: Vec::new(),
        }
    }

    /// Whether `next` may follow this reservation in one body: the same
    /// identity, and a step of its state machine.
    pub(crate) fn may_become(&self, next: &Self) -> bool {
        use DfsSourceFamilyReservationState as State;
        let mut same = next.clone();
        same.attempt = self.attempt;
        same.state = self.state.clone();
        if same != *self {
            return false;
        }
        match (&self.state, &next.state) {
            (State::Bound, State::Claimed { .. }) => next.attempt == self.attempt,
            // A claim given back after its adoption proved inactive.
            (State::Claimed { .. }, State::Bound) => next.attempt == self.attempt.saturating_add(1),
            // A destination at a newer epoch claims again once the earlier
            // claim's adoption proved inactive.
            (State::Claimed { target: old, .. }, State::Claimed { target: new, .. }) => {
                next.attempt == self.attempt.saturating_add(1)
                    && new.file_system_id == old.file_system_id
                    && new.shard_id == old.shard_id
                    && new.owner_epoch >= old.owner_epoch
            }
            (
                State::Claimed { .. },
                State::Released {
                    outcome: DfsSourceFamilyReservationOutcome::Committed { .. },
                },
            ) => next.attempt == self.attempt,
            (
                State::Bound | State::Claimed { .. },
                State::Released {
                    outcome: DfsSourceFamilyReservationOutcome::Cancelled,
                },
            ) => next.attempt == self.attempt,
            (current, next_state) => current == next_state && next.attempt == self.attempt,
        }
    }
}

impl DfsNamespaceJobRecord {
    /// This reservation row holding `reservation`, as of now.
    pub(crate) fn with_source_family_reservation(
        &self,
        reservation: DfsSourceFamilyReservation,
    ) -> DfsNamespaceJobRecord {
        let mut row = self.clone();
        row.pending_frames = vec![DfsNamespaceJobFrame::SourceFamilyReservation {
            reservation: Box::new(reservation),
        }];
        row.updated_at = OffsetDateTime::now_utc().max(self.updated_at);
        row
    }

    /// The receipt that settles this released reservation row.
    pub(crate) fn source_family_reservation_settlement(
        &self,
    ) -> crate::metadata_error::Result<crate::DfsPreparedMetadataEffect> {
        let mut settled = self.clone();
        settled.status = DfsNamespaceJobStatus::Completed;
        let now = OffsetDateTime::now_utc().max(self.updated_at);
        settled.updated_at = now;
        settled.completed_at = Some(now);
        Ok(crate::DfsPreparedMetadataEffect::PutNamespaceJobReceipt {
            receipt: DfsNamespaceJobReceipt::from_job(&settled, now).ok_or_else(|| {
                crate::metadata_error::MetadataBackendError::Serde(
                    "a settled reservation has no receipt".into(),
                )
            })?,
        })
    }

    /// The reservation this row records, when it is a well-formed source
    /// family reservation of any status.
    pub(crate) fn source_family_reservation(&self) -> Option<&DfsSourceFamilyReservation> {
        let [DfsNamespaceJobFrame::SourceFamilyReservation { reservation }] =
            self.pending_frames.as_slice()
        else {
            return None;
        };
        (self.kind == DfsNamespaceJobKind::SourceFamilyReservation
            && self.job_id == DfsSourceFamilyReservation::job_id_for(&reservation.phase_id)
            && self.file_system_id == reservation.expected_source.file_system_id
            && self.file_system_id == reservation.destination.file_system_id
            && reservation.expected_source.object_id == reservation.object_id
            && reservation.destination.object_id == reservation.object_id
            && self.root_path == reservation.source_path
            && self.target_path.as_deref() == Some(reservation.destination.path.as_str())
            && self.origin.is_none()
            && self.processed_object_count == 0)
            .then_some(reservation.as_ref())
    }
}

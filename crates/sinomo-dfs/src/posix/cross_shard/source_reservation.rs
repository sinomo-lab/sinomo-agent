//! A cross-shard move's custody of the family it moves, kept in rows.
//!
//! The move's coordinator captures the moved object's family into a source
//! family reservation (see [`crate::DfsSourceFamilyReservation`]) in the
//! body that creates the job, so every copy of the source shard fences the
//! family from then on. The destination claims the reservation before it
//! prepares the adoption, and the coordinator retires the source in the body
//! that records the reservation released. Each step reads the reservation
//! before any path state, so a coordinator that takes the job over after a
//! loss finishes it from the rows alone:
//!
//! - released as committed: the source is retired, the step is done;
//! - claimed: the destination's adoption chain decides: committed, the
//!   source is retired now; still active, the adoption is sent again;
//!   inactive, the claim is given back and the adoption sent again;
//! - bound: the adoption is sent.
use super::*;
use crate::{
    DfsSourceAdoptionBinding, DfsSourceFamilyRef, DfsSourceFamilyReservation,
    DfsSourceFamilyReservationOutcome as Outcome, DfsSourceFamilyReservationState as State,
};

/// The reservation of one adopt step on the source shard.
enum StepReservation {
    Row(Box<DfsNamespaceJobRecord>, Box<DfsSourceFamilyReservation>),
    /// The coordinator settled it: the step finished earlier.
    Settled,
}

/// The parts of `job` its destination checks the adoption of a family
/// against.
fn adoption_binding(
    job: &DfsNamespaceJobRecord,
    promotion_alias: Option<&DfsNamespaceObjectPrecondition>,
) -> DfsSourceAdoptionBinding {
    DfsSourceAdoptionBinding {
        job_id: job.job_id.clone(),
        job_kind: job.kind.clone(),
        job_root: job.root_path.clone(),
        job_target: job.target_path.clone(),
        promotion_alias: promotion_alias.cloned(),
    }
}

/// `row` holding `reservation`, as of now.
fn reservation_row(
    row: &DfsNamespaceJobRecord,
    reservation: DfsSourceFamilyReservation,
) -> DfsNamespaceJobRecord {
    let mut row = row.clone();
    row.pending_frames = vec![DfsNamespaceJobFrame::SourceFamilyReservation {
        reservation: Box::new(reservation),
    }];
    row.updated_at = time::OffsetDateTime::now_utc();
    row
}

/// The receipt that settles the released reservation `row`.
fn settlement(row: &DfsNamespaceJobRecord) -> Result<crate::DfsPreparedMetadataEffect> {
    let mut settled = row.clone();
    settled.status = DfsNamespaceJobStatus::Completed;
    let now = time::OffsetDateTime::now_utc();
    settled.updated_at = now;
    settled.completed_at = Some(now);
    Ok(crate::DfsPreparedMetadataEffect::PutNamespaceJobReceipt {
        receipt: crate::DfsNamespaceJobReceipt::from_job(&settled, now).ok_or_else(|| {
            DfsPosixError::Dfs(DfsError::Metadata {
                message: "a settled reservation has no receipt".into(),
            })
        })?,
    })
}

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    /// The phase id of `job`'s adopt step for the object `object_id` at
    /// `old_path`, which names the step's reservation.
    pub(super) fn adopt_step_phase_id(
        job: &DfsNamespaceJobRecord,
        object_id: &DfsObjectId,
        old_path: &str,
    ) -> String {
        Self::cross_shard_job_phase_operation_id(
            job,
            &format!("adopt-object-family\0{object_id}\0{old_path}"),
        )
    }

    /// Persist the new job of a cross-shard file move with the reservation
    /// of the family it moves, in one body on the source shard: the family is
    /// read under the same hold of the shard's admission as the body's
    /// prepare, the body expects the source head the move planned from, and
    /// the kernel refuses it if the family it reads then differs. Returns
    /// whether the job reserved its family: a source the local copy of its
    /// path's shard does not hold keeps the source-session custody.
    pub(super) fn persist_reserved_file_move_job(
        &mut self,
        job: &DfsNamespaceJobRecord,
        source: &DfsObjectMetadata,
        moved: &DfsObjectMetadata,
        promotion_alias: Option<&DfsNamespaceObjectPrecondition>,
    ) -> Result<bool> {
        let old_path = normalize_posix_path(&job.root_path)?;
        let fs = job.file_system_id.clone();
        let [source_shard] = self
            .namespace_shards_for_exact_paths(&fs, [old_path.as_str()])?
            .try_into()
            .map_err(|_| {
                DfsPosixError::Dfs(DfsError::Metadata {
                    message: "file move source has no exact shard".into(),
                })
            })?;
        let [target_shard] = self
            .namespace_shards_for_exact_paths(&fs, [moved.path.as_str()])?
            .try_into()
            .map_err(|_| {
                DfsPosixError::Dfs(DfsError::Metadata {
                    message: "file move destination has no exact shard".into(),
                })
            })?;
        if source_shard.primary_node_id != self.node_id {
            return Ok(false);
        }
        let phase_id = Self::adopt_step_phase_id(job, &source.object_id, &old_path);
        let binding = adoption_binding(job, promotion_alias);
        let mut reserved = true;
        self.persist_namespace_job_with(job, |service| {
            let backend = service.metadata_backend.as_mut().ok_or_else(|| {
                DfsPosixError::Dfs(DfsError::Metadata {
                    message: "file move reservation has no metadata backend".into(),
                })
            })?;
            let family =
                match backend.capture_cross_shard_source_family(&source.object_id, &old_path) {
                    Ok(family) => family,
                    Err(crate::MetadataBackendError::UnknownObject { .. }) => {
                        reserved = false;
                        return Ok(super::super::jobs::DfsJobBodyExtras::default());
                    }
                    Err(error) => return Err(error.into()),
                };
            if family.source_object != *source {
                return Err(DfsPosixError::Dfs(DfsError::Busy {
                    path: old_path.clone(),
                }));
            }
            let reservation = DfsSourceFamilyReservation {
                phase_id: phase_id.clone(),
                coordinator_shard_id: DfsMetadataShardId::new(source_shard.shard_id.clone()),
                coordinator_job_id: job.job_id.clone(),
                binding_digest: binding.digest()?,
                object_id: source.object_id.clone(),
                source_path: old_path.clone(),
                expected_source: source.clone(),
                family_digest: crate::metadata_records::source_family_digest(&family)?,
                source_journal_sequence: family.source_journal_sequence,
                target_shard_id: DfsMetadataShardId::new(target_shard.shard_id.clone()),
                destination: moved.clone(),
                transfer_id: crate::protocol::cross_shard_pin_transfer_id(moved, &old_path)?,
                attempt: 0,
                state: State::Bound,
            };
            Ok(super::super::jobs::DfsJobBodyExtras {
                effects: vec![crate::DfsPreparedMetadataEffect::PutNamespaceJob {
                    job: reservation.into_job(job.created_at, job.updated_at),
                }],
                expected_objects: vec![DfsNamespaceObjectVersionExpectation {
                    object_id: source.object_id.clone(),
                    expected_version: Some(source.version.clone()),
                }],
                expected_paths: vec![DfsNamespacePathOccupantExpectation {
                    path: old_path.clone(),
                    expected_object_id: Some(source.object_id.clone()),
                }],
            })
        })?;
        Ok(reserved)
    }

    /// The reservation of the adopt step `phase_id` on this node's copy of
    /// its source shard, if the step has one.
    fn adopt_step_reservation(&self, phase_id: &str) -> Result<Option<StepReservation>> {
        let job_id = DfsSourceFamilyReservation::job_id_for(phase_id);
        let backend = self.metadata_backend.as_ref().ok_or_else(|| {
            DfsPosixError::Dfs(DfsError::Metadata {
                message: "adopt step has no metadata backend".into(),
            })
        })?;
        if let Some(row) = backend.get_namespace_job(&job_id)? {
            let reservation = row.source_family_reservation().cloned().ok_or_else(|| {
                DfsPosixError::Dfs(DfsError::Metadata {
                    message: "source family reservation row is malformed".into(),
                })
            })?;
            return Ok(Some(StepReservation::Row(
                Box::new(row),
                Box::new(reservation),
            )));
        }
        Ok(backend
            .get_namespace_job_receipt(&job_id)?
            .map(|_| StepReservation::Settled))
    }

    /// Run `job`'s adopt step of `moved` from its reservation, when the step
    /// has one: `None` when it has none and the source-session custody runs
    /// it. Reads nothing of the source or destination path before the
    /// reservation.
    pub(super) fn run_reserved_adopt_step(
        &mut self,
        moved: &DfsObjectMetadata,
        old_path: &str,
        job: &DfsNamespaceJobRecord,
        promotion_alias: Option<&DfsNamespaceObjectPrecondition>,
    ) -> Result<Option<()>> {
        let phase_id = Self::adopt_step_phase_id(job, &moved.object_id, old_path);
        let (row, reservation) = match self.adopt_step_reservation(&phase_id)? {
            None => return Ok(None),
            Some(StepReservation::Settled) => {
                self.completed_remote_namespace_phases.remove(&phase_id);
                return Ok(Some(()));
            }
            Some(StepReservation::Row(row, reservation)) => (*row, *reservation),
        };
        if let Some(outcome) = self.completed_remote_namespace_phases.remove(&phase_id) {
            // The adoption's answer was taken; its reservation decides.
            self.note_remote_job_answer(
                &phase_id,
                crate::maintenance::phase_resends::answer_is_busy(&outcome.result),
            );
            if let crate::DfsNamespaceResult::Rejected {
                reason,
                posix_error,
                ..
            } = outcome.result
            {
                return Err(crate::posix_model::posix_error_for_namespace_rejection(
                    reason,
                    posix_error,
                ));
            }
        }
        match &reservation.state {
            State::Released {
                outcome: Outcome::Committed { .. },
            } => {
                // Whether the retirement named the transfer is not known
                // here: finalizing one the destination does not hold changes
                // nothing.
                self.finish_reserved_adoption(
                    moved,
                    old_path,
                    job,
                    Some(&reservation.transfer_id),
                )?;
                Ok(Some(()))
            }
            State::Released {
                outcome: Outcome::Cancelled,
            } => Err(DfsPosixError::Conflict {
                path: old_path.to_owned(),
                reason: "the move gave its source family back".into(),
            }),
            State::Claimed { target } => {
                match self.inspect_claimed_adoption(&reservation, target, moved)? {
                    crate::source_adoption::DfsSourceAdoptionOutcome::Committed {
                        digest,
                        commit,
                    } => {
                        if !crate::metadata_records::commits_claimed_adoption(target, &digest) {
                            return Err(DfsPosixError::Dfs(DfsError::Metadata {
                                message: "destination committed another adoption than it claimed"
                                    .into(),
                            }));
                        }
                        let transfer = self.complete_reserved_adoption(
                            moved,
                            old_path,
                            &row,
                            &reservation,
                            digest,
                            commit,
                        )?;
                        self.finish_reserved_adoption(moved, old_path, job, transfer.as_deref())?;
                        Ok(Some(()))
                    }
                    crate::source_adoption::DfsSourceAdoptionOutcome::Active => self
                        .send_reserved_adoption(moved, old_path, job, &reservation, promotion_alias)
                        .map(Some),
                    crate::source_adoption::DfsSourceAdoptionOutcome::Inactive { .. } => {
                        // The claimed adoption can no longer take effect: the
                        // claim is given back at the next attempt, and the
                        // adoption sent again.
                        let mut bound = reservation.clone();
                        bound.attempt = bound.attempt.saturating_add(1);
                        bound.state = State::Bound;
                        self.publish_reservation_step(&row, bound.clone(), Vec::new())?;
                        self.send_reserved_adoption(moved, old_path, job, &bound, promotion_alias)
                            .map(Some)
                    }
                    crate::source_adoption::DfsSourceAdoptionOutcome::Unavailable => {
                        Err(DfsPosixError::Dfs(DfsError::Distributed {
                            message: format!(
                                "destination of {} cannot settle its claimed adoption yet",
                                moved.object_id
                            ),
                        }))
                    }
                }
            }
            State::Bound => self
                .send_reserved_adoption(moved, old_path, job, &reservation, promotion_alias)
                .map(Some),
        }
    }

    /// The outcome the destination's current primary gives for the
    /// adoption chain `target` names, through the host with this step's
    /// lanes released.
    fn inspect_claimed_adoption(
        &mut self,
        reservation: &DfsSourceFamilyReservation,
        target: &crate::DfsPreparedOperationScope,
        moved: &DfsObjectMetadata,
    ) -> Result<crate::source_adoption::DfsSourceAdoptionOutcome> {
        let key = self.source_adoption_call_key(&format!(
            "inspect|{}|{}|{}",
            reservation.phase_id, reservation.attempt, target.owner_epoch
        ));
        match self.take_source_adoption_answer(&key) {
            Some(Ok(crate::source_adoption::DfsSourceAdoptionRpcResponse::AdoptionOutcome {
                outcome,
            })) => Ok(outcome),
            Some(Ok(_)) => Err(DfsPosixError::Dfs(DfsError::Metadata {
                message: "adoption inspection returned another response kind".into(),
            })),
            Some(Err(error)) => Err(error.into()),
            None => {
                let [shard] = self
                    .namespace_shards_for_exact_paths(&moved.file_system_id, [moved.path.as_str()])?
                    .try_into()
                    .map_err(|_| {
                        DfsPosixError::Dfs(DfsError::Metadata {
                            message: "claimed adoption has no exact destination shard".into(),
                        })
                    })?;
                if shard.shard_id != target.shard_id.0 {
                    return Err(DfsPosixError::Dfs(DfsError::Metadata {
                        message: "claimed adoption's destination moved to another shard".into(),
                    }));
                }
                Err(DfsPosixError::Dfs(self.yield_source_adoption_call(
                    key,
                    shard.primary_node_id,
                    crate::source_adoption::DfsSourceAdoptionRequest::InspectAdoption {
                        target_scope: target.clone(),
                    },
                )))
            }
        }
    }

    /// Publish `next` as the reservation `row` holds, with `extra` in the
    /// same body, on this node's primary copy of the source shard.
    fn publish_reservation_step(
        &mut self,
        row: &DfsNamespaceJobRecord,
        next: DfsSourceFamilyReservation,
        extra: Vec<crate::DfsPreparedMetadataEffect>,
    ) -> Result<()> {
        let next_row = reservation_row(row, next);
        let mut effects = vec![crate::DfsPreparedMetadataEffect::PutNamespaceJob {
            job: next_row.clone(),
        }];
        effects.extend(extra);
        let mut route = crate::posix_object::new_posix_metadata_object(
            &self.node_id,
            &row.root_path,
            DfsObjectKind::Directory,
        );
        route.file_system_id = row.file_system_id.clone();
        let scope = self.metadata_effect_scope_for_object(
            &route,
            format!(
                "source-family-step:{}:{}",
                row.job_id,
                sinomo_core::Id::generate()
            ),
        )?;
        let _execution = self.acquire_prepared_execution(&scope)?;
        self.publish_metadata_effects_on_shard(scope, Vec::new(), Vec::new(), effects)?;
        Ok(())
    }

    /// Send the adoption of `reservation`'s family to the destination's
    /// current primary, as the job's adopt phase, with the family read from
    /// this node's copy of the source shard. The fence has kept that family
    /// as the reservation captured it.
    fn send_reserved_adoption(
        &mut self,
        moved: &DfsObjectMetadata,
        old_path: &str,
        job: &DfsNamespaceJobRecord,
        reservation: &DfsSourceFamilyReservation,
        promotion_alias: Option<&DfsNamespaceObjectPrecondition>,
    ) -> Result<()> {
        let fs = moved.file_system_id.clone();
        let family = self
            .metadata_backend
            .as_mut()
            .ok_or_else(|| {
                DfsPosixError::Dfs(DfsError::Metadata {
                    message: "reserved adoption has no metadata backend".into(),
                })
            })?
            .capture_cross_shard_source_family(&moved.object_id, old_path)?;
        if family.source_object != reservation.expected_source
            || crate::metadata_records::source_family_digest(&family)? != reservation.family_digest
        {
            return Err(DfsPosixError::Dfs(DfsError::Metadata {
                message: "a reserved family changed under its fence".into(),
            }));
        }
        let [source_shard] = self
            .namespace_shards_for_exact_paths(&fs, [old_path])?
            .try_into()
            .map_err(|_| {
                DfsPosixError::Dfs(DfsError::Metadata {
                    message: "reserved adoption has no exact source shard".into(),
                })
            })?;
        let [target_shard] = self
            .namespace_shards_for_exact_paths(&fs, [moved.path.as_str()])?
            .try_into()
            .map_err(|_| {
                DfsPosixError::Dfs(DfsError::Metadata {
                    message: "reserved adoption has no exact destination shard".into(),
                })
            })?;
        let source = DfsSourceFamilyRef {
            phase_id: reservation.phase_id.clone(),
            source_shard_id: DfsMetadataShardId::new(source_shard.shard_id.clone()),
            expected_source: reservation.expected_source.clone(),
            family_digest: reservation.family_digest.clone(),
            binding: adoption_binding(job, promotion_alias),
        };
        let operation = self.adoption_operation_for_family(
            moved,
            old_path,
            &family,
            None,
            Some(Box::new(source)),
        )?;
        self.route_cross_shard_job_phase_with_result(
            job,
            &format!("adopt-object-family\0{}\0{old_path}", moved.object_id),
            target_shard.primary_node_id,
            operation,
        )?;
        // The answer comes back to the step's next run, which reads the
        // reservation the destination claimed.
        Err(DfsPosixError::Dfs(DfsError::Distributed {
            message: "reserved adoption answered; the step reads its reservation again".into(),
        }))
    }

    /// Retire the source of `reservation`'s family, which the destination
    /// committed the adoption of as `digest`, in the body that records the
    /// reservation released: the kernel takes it only from the claimed row.
    fn complete_reserved_adoption(
        &mut self,
        moved: &DfsObjectMetadata,
        old_path: &str,
        row: &DfsNamespaceJobRecord,
        reservation: &DfsSourceFamilyReservation,
        digest: crate::DfsPreparedOperationDigest,
        commit: crate::DfsPreparedOperationCommitReference,
    ) -> Result<Option<String>> {
        let family = self
            .metadata_backend
            .as_mut()
            .ok_or_else(|| {
                DfsPosixError::Dfs(DfsError::Metadata {
                    message: "source retirement has no metadata backend".into(),
                })
            })?
            .capture_cross_shard_source_family(&moved.object_id, old_path)?;
        if family.source_object != reservation.expected_source
            || crate::metadata_records::source_family_digest(&family)? != reservation.family_digest
        {
            return Err(DfsPosixError::Dfs(DfsError::Metadata {
                message: "a reserved family changed under its fence".into(),
            }));
        }
        let transfer = (!family.version_pins.is_empty() || !family.pin_transfers.is_empty())
            .then_some(reservation.transfer_id.as_str());
        let mut released = reservation.clone();
        released.state = State::Released {
            outcome: Outcome::Committed { digest, commit },
        };
        self.publish_cross_shard_source_eviction(
            moved,
            old_path,
            &family,
            transfer,
            0,
            Some(reservation_row(row, released)),
        )?;
        // Writes the fence refused, and job steps it refused, may go on.
        crate::maintenance::guard_waits::reservation_ended(&self.node_id, &row.job_id);
        crate::maintenance::job_claims::note_busy_wait_event(&self.node_id);
        Ok(transfer.map(str::to_owned))
    }

    /// The source is retired: finalize the pin transfer `transfer` its
    /// retirement may have named at the destination.
    fn finish_reserved_adoption(
        &mut self,
        moved: &DfsObjectMetadata,
        old_path: &str,
        job: &DfsNamespaceJobRecord,
        transfer: Option<&str>,
    ) -> Result<()> {
        let Some(transfer) = transfer else {
            return Ok(());
        };
        self.finalize_cross_shard_pin_transfer(moved, old_path, transfer, job)
    }

    /// The effects that settle the reservation of `job`'s adopt step of
    /// `moved`, once it is released: they ride the checkpoint that records
    /// the move complete.
    pub(super) fn reserved_adoption_settlement(
        &self,
        job: &DfsNamespaceJobRecord,
        moved: &DfsObjectMetadata,
        old_path: &str,
    ) -> Result<Vec<crate::DfsPreparedMetadataEffect>> {
        let old_path = normalize_posix_path(old_path)?;
        let phase_id = Self::adopt_step_phase_id(job, &moved.object_id, &old_path);
        match self.adopt_step_reservation(&phase_id)? {
            Some(StepReservation::Row(row, reservation)) if !reservation.fences() => {
                Ok(vec![settlement(&row)?])
            }
            Some(StepReservation::Row(..)) => Err(DfsPosixError::Dfs(DfsError::Metadata {
                message: "a move completes only once its reservation is released".into(),
            })),
            Some(StepReservation::Settled) | None => Ok(Vec::new()),
        }
    }

    /// Whether `job`'s adopt step of `moved` retired its source, by its
    /// reservation: `None` when the step has no reservation.
    pub(super) fn reserved_adoption_retired(
        &self,
        job: &DfsNamespaceJobRecord,
        moved: &DfsObjectMetadata,
        old_path: &str,
    ) -> Result<Option<bool>> {
        let old_path = normalize_posix_path(old_path)?;
        let phase_id = Self::adopt_step_phase_id(job, &moved.object_id, &old_path);
        Ok(match self.adopt_step_reservation(&phase_id)? {
            Some(StepReservation::Row(_, reservation)) => Some(matches!(
                reservation.state,
                State::Released {
                    outcome: Outcome::Committed { .. }
                }
            )),
            Some(StepReservation::Settled) => Some(true),
            None => None,
        })
    }

    /// The destination refused `job`'s reserved adoption of `moved` with a
    /// structured error. A reservation no destination claimed is given back
    /// in the body that fails the job, and settled with it: `Some(true)`. A
    /// claimed one keeps the job running: `Some(false)`. `None` when the step
    /// has no reservation.
    pub(super) fn refuse_reserved_adoption(
        &mut self,
        job: &DfsNamespaceJobRecord,
        moved: &DfsObjectMetadata,
        old_path: &str,
        reason: String,
    ) -> Result<Option<bool>> {
        let old_path = normalize_posix_path(old_path)?;
        let phase_id = Self::adopt_step_phase_id(job, &moved.object_id, &old_path);
        let (row, reservation) = match self.adopt_step_reservation(&phase_id)? {
            None => return Ok(None),
            Some(StepReservation::Settled) => return Ok(Some(false)),
            Some(StepReservation::Row(row, reservation)) => (*row, *reservation),
        };
        // A destination checks an adoption before it claims the reservation,
        // so a refusal leaves it bound. A claimed one keeps the job running:
        // its step reads the claimed adoption's outcome, gives an inactive
        // claim back and sends the adoption again, whose refusal then finds
        // the reservation bound.
        if reservation.state != State::Bound {
            return Ok(Some(false));
        }
        let mut cancelled = reservation.clone();
        cancelled.state = State::Released {
            outcome: Outcome::Cancelled,
        };
        let released_row = reservation_row(&row, cancelled);
        let settle = settlement(&released_row)?;
        let mut failed = job.clone();
        failed.status = DfsNamespaceJobStatus::Failed;
        failed.failure_reason = Some(reason);
        failed.updated_at = time::OffsetDateTime::now_utc();
        self.persist_namespace_job_with(&failed, |_| {
            Ok(super::super::jobs::DfsJobBodyExtras {
                effects: vec![
                    crate::DfsPreparedMetadataEffect::PutNamespaceJob { job: released_row },
                    settle,
                ],
                ..Default::default()
            })
        })?;
        crate::maintenance::guard_waits::reservation_ended(&self.node_id, &row.job_id);
        crate::maintenance::job_claims::note_busy_wait_event(&self.node_id);
        Ok(Some(true))
    }

    /// At the destination: claim the reservation of the adoption being
    /// served, through the host with this request's lanes released, and
    /// bind the claim for the adoption's prepare and commit. A served
    /// adoption with no reservation does nothing here.
    pub(crate) fn claim_reserved_source_family(
        &mut self,
        object: &DfsObjectMetadata,
    ) -> Result<()> {
        self.bind_reserved_source_family(object).map(drop)
    }

    /// At the destination, before the served adoption is planned: a prepare
    /// of it this shard holds and has not committed, from an earlier epoch
    /// whose primary was lost or from this one, is recovered under the
    /// source's claim of it. The adoption is then answered from what that
    /// recovery committed: a re-sent adoption is never planned again over
    /// its own prepare.
    pub(crate) fn recover_reserved_adoption(&mut self, object: &DfsObjectMetadata) -> Result<()> {
        if self.source_adoption.reservation().is_none() {
            return Ok(());
        }
        let Some(record) = self.earlier_reserved_adoption_prepare(object, true)? else {
            return Ok(());
        };
        // The claim of an earlier epoch is read; this epoch's own is claimed
        // again, which changes nothing.
        self.bind_reserved_source_family(object)?;
        // The chain's live prepare: the original, or the replacement a later
        // epoch prepared from it and did not commit.
        let current_epoch = self
            .namespace_shards_for_exact_paths(&object.file_system_id, [object.path.as_str()])?
            .into_iter()
            .next()
            .map(|shard| shard.epoch)
            .unwrap_or(record.digest.owner_epoch);
        let mut live = (record.status == crate::DfsPreparedOperationStatus::Prepared)
            .then_some(record.clone());
        if live.is_none()
            && let Some(backend) = self.metadata_backend.as_ref()
        {
            let mut parent = record.digest.operation_id.clone();
            for epoch in record.digest.owner_epoch.saturating_add(1)..=current_epoch {
                let replacement = format!("recover:{parent}:{epoch}");
                if let Some(found) = backend.prepared_operation_record(&replacement)? {
                    if found.status == crate::DfsPreparedOperationStatus::Prepared {
                        live = Some(found);
                        break;
                    }
                    parent = replacement;
                }
            }
        }
        if let Some(live) = live {
            self.recover_one_prepared_operation(live)?;
        }
        Ok(())
    }

    /// The prepare of the adoption of `object` this shard holds from an
    /// earlier epoch of its shard, or from this one with `include_current`,
    /// live or superseded by a replacement.
    fn earlier_reserved_adoption_prepare(
        &mut self,
        object: &DfsObjectMetadata,
        include_current: bool,
    ) -> Result<Option<crate::DfsPreparedOperationRecord>> {
        let Some(shard) = self
            .namespace_shards_for_exact_paths(&object.file_system_id, [object.path.as_str()])?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        let shard_id = DfsMetadataShardId::new(shard.shard_id.clone());
        Ok(self
            .metadata_backend
            .as_ref()
            .map(|backend| {
                backend.prepared_operation_record(&crate::metadata_records::adoption_operation_id(
                    object,
                ))
            })
            .transpose()?
            .flatten()
            .filter(|record| {
                record.digest.shard_id == shard_id
                    && (record.digest.owner_epoch < shard.epoch
                        || (include_current && record.digest.owner_epoch == shard.epoch))
                    && matches!(
                        record.status,
                        crate::DfsPreparedOperationStatus::Prepared
                            | crate::DfsPreparedOperationStatus::Superseded
                    )
            }))
    }

    /// Bind the claim of the reservation the served adoption adopts, through
    /// the host with this request's lanes released: a claim at this epoch,
    /// or, when this shard holds the adoption prepared at an earlier epoch,
    /// that epoch's claim read from the source. Returns that earlier prepare.
    fn bind_reserved_source_family(
        &mut self,
        object: &DfsObjectMetadata,
    ) -> Result<Option<crate::DfsPreparedOperationRecord>> {
        let Some(source) = self.source_adoption.reservation() else {
            return Ok(None);
        };
        let fs = object.file_system_id.clone();
        let [shard] = self
            .namespace_shards_for_exact_paths(&fs, [object.path.as_str()])?
            .try_into()
            .map_err(|_| {
                DfsPosixError::Dfs(DfsError::Metadata {
                    message: "reserved adoption has no exact destination shard".into(),
                })
            })?;
        if shard.primary_node_id != self.node_id {
            return Err(DfsPosixError::Dfs(DfsError::StaleOwnerEpoch {
                file_system_id: fs,
                local_node_id: self.node_id.clone(),
                primary_node_id: shard.primary_node_id,
                epoch: shard.epoch,
            }));
        }
        let mut scope = crate::DfsPreparedOperationScope {
            file_system_id: fs.clone(),
            shard_id: DfsMetadataShardId::new(shard.shard_id.clone()),
            owner_epoch: shard.epoch,
            operation_id: crate::metadata_records::adoption_operation_id(object),
        };
        // This shard may hold the adoption prepared at an earlier epoch,
        // whose primary claimed the reservation for it: that prepare is
        // recovered under its claim, read from the source, not claimed again.
        let earlier = self.earlier_reserved_adoption_prepare(object, false)?;
        let witness = earlier.is_some();
        if let Some(record) = &earlier {
            scope.owner_epoch = record.digest.owner_epoch;
        }
        let key = self.source_adoption_call_key(&format!(
            "{}|{}|{}",
            if witness { "witness" } else { "claim" },
            source.phase_id,
            scope.owner_epoch
        ));
        let answer = self.answered_source_adoption_calls.get(&key).cloned();
        match answer {
            Some(Ok(
                crate::source_adoption::DfsSourceAdoptionRpcResponse::ReservationClaimed {
                    reservation,
                    family,
                },
            )) => {
                if reservation.destination != *object {
                    return Err(DfsPosixError::Dfs(DfsError::Metadata {
                        message: "claimed reservation names another destination".into(),
                    }));
                }
                let witness = crate::source_adoption::DfsReservationWitness::new(
                    *reservation,
                    *family,
                    &source,
                    scope,
                )?;
                self.source_adoption
                    .bind_reservation(std::sync::Arc::new(
                        crate::DfsSourceAdoptionWitness::Reservation(witness),
                    ))
                    .map_err(DfsPosixError::from)?;
                Ok(earlier)
            }
            Some(Ok(_)) => Err(DfsPosixError::Dfs(DfsError::Metadata {
                message: "reservation claim returned another response kind".into(),
            })),
            Some(Err(error)) => {
                self.answered_source_adoption_calls.remove(&key);
                Err(error.into())
            }
            None => {
                let source_primary = self
                    .metadata_shard_config_snapshot(&fs)?
                    .unwrap_or_default()
                    .into_iter()
                    .find(|shard| shard.shard_id == source.source_shard_id.0)
                    .map(|shard| shard.primary_node_id)
                    .ok_or_else(|| {
                        DfsPosixError::Dfs(DfsError::Metadata {
                            message: "reserved adoption's source shard has no record here".into(),
                        })
                    })?;
                let request = if witness {
                    crate::source_adoption::DfsSourceAdoptionRequest::WitnessReservation {
                        phase_id: source.phase_id.clone(),
                        source_shard_id: source.source_shard_id.clone(),
                        target_scope: scope,
                    }
                } else {
                    crate::source_adoption::DfsSourceAdoptionRequest::ClaimReservation {
                        phase_id: source.phase_id.clone(),
                        source_shard_id: source.source_shard_id.clone(),
                        target_scope: scope,
                    }
                };
                Err(DfsPosixError::Dfs(self.yield_source_adoption_call(
                    key,
                    source_primary,
                    request,
                )))
            }
        }
    }
}

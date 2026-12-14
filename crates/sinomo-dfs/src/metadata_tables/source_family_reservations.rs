//! Derived index of the source family reservations that fence their family.
//!
//! A reservation row fences while it is `Bound` or `Claimed` (see
//! [`crate::DfsSourceFamilyReservation`]). The index is maintained from the
//! durable job rows on every apply and rebuilt on rollback, like the other
//! job-row indexes, so every copy of the shard, and a successor that takes
//! it over, refuses the same bodies.
use super::*;

/// The rows a fencing reservation holds: its file system, object and
/// namespace entry.
fn fenced_rows(job: &DfsNamespaceJobRecord) -> Option<(DfsFileSystemId, DfsObjectId, String)> {
    if job.status != DfsNamespaceJobStatus::Running {
        return None;
    }
    let reservation = job.source_family_reservation()?;
    reservation.fences().then(|| {
        (
            job.file_system_id.clone(),
            reservation.object_id.clone(),
            crate::namespace::metadata_path(&reservation.source_path),
        )
    })
}

/// The object ids and paths whose rows `payload` would change: its
/// reservation keys, and the objects of the receipts, versions, advisory
/// locks and intents it carries.
pub(crate) fn source_fence_keys(
    payload: &crate::DfsPreparedOperationPayload,
) -> (BTreeSet<DfsObjectId>, BTreeSet<String>) {
    let (mut object_ids, paths) = prepared_payload_reservation_keys(payload);
    object_ids.extend(
        payload
            .content_receipts
            .iter()
            .map(|receipt| receipt.receipt.object_id.clone()),
    );
    object_ids.extend(
        payload
            .transaction
            .versions
            .iter()
            .map(|version| version.object_id.clone()),
    );
    object_ids.extend(
        payload
            .transaction
            .advisory_lock_states
            .iter()
            .map(|state| state.object_id.clone()),
    );
    object_ids.extend(
        payload
            .prepared_intent
            .iter()
            .chain(payload.terminal_intent.iter())
            .map(|intent| intent.object_id.clone()),
    );
    let paths = paths
        .iter()
        .map(|path| crate::namespace::metadata_path(path))
        .collect::<BTreeSet<_>>();
    (object_ids, paths)
}

/// A fencing reservation that refused a body: its job id and the path it
/// names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DfsSourceReservationRefusal {
    pub(crate) job_id: String,
    pub(crate) path: String,
}

impl DfsMetadataTables {
    pub(super) fn remove_source_family_reservation_index(&mut self, job_id: &str) {
        let Some((file_system_id, object_id, path)) =
            self.namespace_jobs.get(job_id).and_then(fenced_rows)
        else {
            return;
        };
        for map in [
            self.source_reservation_objects
                .get_mut(&(file_system_id.clone(), object_id.clone())),
            self.source_reservation_paths
                .get_mut(&(file_system_id.clone(), path.clone())),
        ]
        .into_iter()
        .flatten()
        {
            map.remove(job_id);
        }
        self.source_reservation_objects
            .retain(|_, ids| !ids.is_empty());
        self.source_reservation_paths
            .retain(|_, ids| !ids.is_empty());
    }

    pub(super) fn insert_source_family_reservation_index(&mut self, job_id: &str) {
        let Some((file_system_id, object_id, path)) =
            self.namespace_jobs.get(job_id).and_then(fenced_rows)
        else {
            return;
        };
        self.source_reservation_objects
            .entry((file_system_id.clone(), object_id))
            .or_default()
            .insert(job_id.to_owned());
        self.source_reservation_paths
            .entry((file_system_id, path))
            .or_default()
            .insert(job_id.to_owned());
    }

    pub(super) fn rebuild_source_family_reservation_index(&mut self) {
        self.source_reservation_objects.clear();
        self.source_reservation_paths.clear();
        let ids = self.namespace_jobs.keys().cloned().collect::<Vec<_>>();
        for id in ids {
            self.insert_source_family_reservation_index(&id);
        }
    }

    /// A reservation row keeps its declared shape and stays `Running` until
    /// it is settled. This holds for any copy of the row, so it is checked on
    /// every apply, a snapshot's included.
    pub(super) fn validate_source_family_reservation(job: &DfsNamespaceJobRecord) -> Result<()> {
        if job.source_family_reservation().is_none() || job.status != DfsNamespaceJobStatus::Running
        {
            return Err(MetadataBackendError::Serde(
                "source family reservation changes its declared shape".into(),
            ));
        }
        Ok(())
    }

    /// A settled reservation's receipt is completed.
    pub(super) fn validate_source_family_reservation_receipt(
        receipt: &crate::DfsNamespaceJobReceipt,
    ) -> Result<()> {
        if receipt.status != DfsNamespaceJobStatus::Completed
            || receipt.origin.is_some()
            || receipt.parent_count.is_some()
            || receipt.content_copy.is_some()
        {
            return Err(MetadataBackendError::Serde(
                "a settled source family reservation has a completed receipt".into(),
            ));
        }
        Ok(())
    }

    /// The step a new body takes a reservation row through, against this
    /// shard's current rows: a new row starts bound, once; a row on the shard
    /// moves only by a step of its state machine; it is released as committed
    /// only in the body that retires its source, and settled only once
    /// released.
    pub(crate) fn validate_source_family_reservation_step(
        &self,
        job: &DfsNamespaceJobRecord,
        record: &crate::DfsPreparedOperationRecord,
    ) -> Result<()> {
        let reservation = job.source_family_reservation().ok_or_else(|| {
            MetadataBackendError::Serde(
                "source family reservation changes its declared shape".into(),
            )
        })?;
        match self
            .namespace_jobs
            .get(&job.job_id)
            .and_then(DfsNamespaceJobRecord::source_family_reservation)
        {
            Some(current) if !current.may_become(reservation) => {
                return Err(MetadataBackendError::Serde(
                    "source family reservation skips a step of its state machine".into(),
                ));
            }
            Some(_) => {}
            None if self.namespace_job_receipts.contains_key(&job.job_id)
                || self.namespace_jobs.contains_key(&job.job_id)
                || reservation.state != crate::DfsSourceFamilyReservationState::Bound
                || reservation.attempt != 0 =>
            {
                return Err(MetadataBackendError::Serde(
                    "a source family reservation starts bound, once".into(),
                ));
            }
            None => {}
        }
        if let crate::DfsSourceFamilyReservationState::Released {
            outcome: crate::DfsSourceFamilyReservationOutcome::Committed { digest, commit },
        } = &reservation.state
        {
            commit.validate(digest)?;
            let retires_source = record.metadata_effects.iter().any(|effect| {
                matches!(effect,
                    crate::DfsPreparedMetadataEffect::FinalizeCrossShardSourceEviction { tombstone, .. }
                        if tombstone.object_id == reservation.object_id
                            && tombstone.file_system_id == job.file_system_id
                            && crate::namespace::metadata_path(&tombstone.path)
                                == crate::namespace::metadata_path(&reservation.source_path))
            });
            if !retires_source {
                return Err(MetadataBackendError::Serde(
                    "a source family reservation is released as committed only with its source's retirement".into(),
                ));
            }
        }
        Ok(())
    }

    /// A reservation is settled only once released: on the shard, or by an
    /// earlier step of the same body.
    pub(crate) fn validate_source_family_reservation_settlement(
        &self,
        receipt: &crate::DfsNamespaceJobReceipt,
        record: &crate::DfsPreparedOperationRecord,
    ) -> Result<()> {
        let released_in_body = record.metadata_effects.iter().any(|effect| {
            matches!(effect, crate::DfsPreparedMetadataEffect::PutNamespaceJob { job }
                if job.job_id == receipt.job_id
                    && job
                        .source_family_reservation()
                        .is_some_and(|reservation| !reservation.fences()))
        });
        let released = released_in_body
            || self
                .namespace_jobs
                .get(&receipt.job_id)
                .and_then(DfsNamespaceJobRecord::source_family_reservation)
                .is_some_and(|reservation| !reservation.fences());
        if !released {
            return Err(MetadataBackendError::Serde(
                "a source family reservation is settled only once released".into(),
            ));
        }
        Ok(())
    }

    /// The fencing reservation whose rows `payload` would change, unless
    /// `payload` is a body of that reservation itself.
    pub(crate) fn source_reservation_refusal(
        &self,
        payload: &crate::DfsPreparedOperationPayload,
    ) -> Option<DfsSourceReservationRefusal> {
        if self.source_reservation_objects.is_empty() {
            return None;
        }
        let (object_ids, paths) = source_fence_keys(payload);
        let own = payload
            .metadata_effects
            .iter()
            .filter_map(|effect| match effect {
                crate::DfsPreparedMetadataEffect::PutNamespaceJob { job } => {
                    Some(job.job_id.as_str())
                }
                crate::DfsPreparedMetadataEffect::PutNamespaceJobReceipt { receipt } => {
                    Some(receipt.job_id.as_str())
                }
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        let fs = &payload.file_system_id;
        let by_object = object_ids.iter().filter_map(|object_id| {
            self.source_reservation_objects
                .get(&(fs.clone(), object_id.clone()))
        });
        let by_path = paths.iter().filter_map(|path| {
            self.source_reservation_paths
                .get(&(fs.clone(), path.clone()))
        });
        by_object
            .chain(by_path)
            .flatten()
            .find(|job_id| !own.contains(job_id.as_str()))
            .map(|job_id| DfsSourceReservationRefusal {
                job_id: job_id.clone(),
                path: self
                    .namespace_jobs
                    .get(job_id)
                    .map(|job| job.root_path.clone())
                    .unwrap_or_default(),
            })
    }

    /// The fencing reservation of `job_id`, if it still fences.
    pub(crate) fn fencing_source_family_reservation(
        &self,
        job_id: &str,
    ) -> Option<&crate::DfsSourceFamilyReservation> {
        self.namespace_jobs
            .get(job_id)
            .filter(|job| fenced_rows(job).is_some())
            .and_then(DfsNamespaceJobRecord::source_family_reservation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::*;

    fn object(path: &str) -> DfsObjectMetadata {
        let owner = sinomo_core::Id::generate();
        DfsObjectMetadata {
            object_id: sinomo_core::Id::generate(),
            file_system_id: sifs_file_system_id(),
            path: path.into(),
            namespace_link_count: DfsObjectKind::File.initial_namespace_link_count(),
            kind: DfsObjectKind::File,
            tombstone_provenance: None,
            owner_node_id: owner.clone(),
            current_locations: vec![owner],
            content_hash: None,
            content_size_bytes: None,
            link_target_object_id: None,
            mode: 0o644,
            uid: 0,
            gid: 0,
            accessed_at_unix_nanos: 0,
            modified_at_unix_nanos: 0,
            created_at_unix_nanos: 0,
            changed_at_unix_nanos: 0,
            version: DfsVersion::generate(),
            policy: sinomo_core::DfsObjectPolicy::ReplicatedEventual,
            created_by_event_id: None,
            last_modified_by_event_id: None,
        }
    }

    fn reservation(source: &DfsObjectMetadata) -> DfsSourceFamilyReservation {
        let mut destination = source.clone();
        destination.path = "/services/moved".into();
        destination.version = DfsVersion::generate();
        DfsSourceFamilyReservation {
            phase_id: format!("xsj_{}", sinomo_core::Id::generate()),
            coordinator_shard_id: DfsMetadataShardId::new("users"),
            coordinator_job_id: "job".into(),
            binding_digest: "binding".into(),
            object_id: source.object_id.clone(),
            source_path: source.path.clone(),
            expected_source: source.clone(),
            family_digest: "family".into(),
            source_journal_sequence: 7,
            target_shard_id: DfsMetadataShardId::new("services"),
            destination,
            transfer_id: "transfer".into(),
            attempt: 0,
            state: DfsSourceFamilyReservationState::Bound,
        }
    }

    fn put(tables: &mut DfsMetadataTables, reservation: &DfsSourceFamilyReservation) -> Result<()> {
        let now = time::OffsetDateTime::UNIX_EPOCH;
        tables.apply_checked(DfsMetadataTableOp::PutNamespaceJob {
            job: reservation.clone().into_job(now, now),
        })
    }

    fn touching(
        object: &DfsObjectMetadata,
        effects: Vec<DfsPreparedMetadataEffect>,
    ) -> DfsPreparedOperationPayload {
        let mut changed = object.clone();
        changed.version = DfsVersion::generate();
        let mut payload = DfsPreparedOperationPayload::for_metadata_effects(
            DfsPreparedOperationScope {
                file_system_id: object.file_system_id.clone(),
                shard_id: DfsMetadataShardId::new("users"),
                owner_epoch: 1,
                operation_id: "write".into(),
            },
            vec![DfsNamespaceObjectVersionExpectation {
                object_id: object.object_id.clone(),
                expected_version: Some(object.version.clone()),
            }],
            Vec::new(),
            effects,
            time::OffsetDateTime::UNIX_EPOCH,
        )
        .unwrap();
        payload.transaction.objects.push(changed);
        payload
    }

    fn claimed(
        reservation: &DfsSourceFamilyReservation,
        attempt: u32,
        epoch: u64,
    ) -> DfsSourceFamilyReservation {
        let mut next = reservation.clone();
        next.attempt = attempt;
        next.state = DfsSourceFamilyReservationState::Claimed {
            target: DfsPreparedOperationScope {
                file_system_id: reservation.destination.file_system_id.clone(),
                shard_id: DfsMetadataShardId::new("services"),
                owner_epoch: epoch,
                operation_id: "namespace:adopt".into(),
            },
        };
        next
    }

    #[test]
    fn a_bound_or_claimed_reservation_fences_its_family_until_released() {
        let source = object("/users/moved");
        let other = object("/users/other");
        let bound = reservation(&source);
        let mut tables = DfsMetadataTables::default();
        put(&mut tables, &bound).unwrap();
        let job_id = DfsSourceFamilyReservation::job_id_for(&bound.phase_id);
        // A write to the moving object, or one at its entry, is refused.
        let refusal = tables.source_reservation_refusal(&touching(&source, Vec::new()));
        assert_eq!(refusal.map(|refusal| refusal.job_id), Some(job_id.clone()));
        let mut at_entry = object("/users/moved");
        at_entry.object_id = sinomo_core::Id::generate();
        assert!(
            tables
                .source_reservation_refusal(&touching(&at_entry, Vec::new()))
                .is_some()
        );
        // Unrelated rows go ahead.
        assert!(
            tables
                .source_reservation_refusal(&touching(&other, Vec::new()))
                .is_none()
        );
        // The reservation's own body goes ahead.
        let claim = claimed(&bound, 0, 3);
        let now = time::OffsetDateTime::UNIX_EPOCH;
        let own = touching(
            &source,
            vec![DfsPreparedMetadataEffect::PutNamespaceJob {
                job: claim.clone().into_job(now, now),
            }],
        );
        assert!(tables.source_reservation_refusal(&own).is_none());
        put(&mut tables, &claim).unwrap();
        assert!(
            tables
                .source_reservation_refusal(&touching(&source, Vec::new()))
                .is_some()
        );
        // Released, the family is no longer fenced, and the row stays until
        // it is settled.
        let mut released = claim.clone();
        released.state = DfsSourceFamilyReservationState::Released {
            outcome: DfsSourceFamilyReservationOutcome::Cancelled,
        };
        let mut rollback = DfsMetadataTableRollback::default();
        tables
            .apply_checked_with_rollback(
                DfsMetadataTableOp::PutNamespaceJob {
                    job: released.clone().into_job(now, now),
                },
                &mut rollback,
            )
            .unwrap();
        assert!(
            tables
                .source_reservation_refusal(&touching(&source, Vec::new()))
                .is_none()
        );
        assert!(tables.fencing_source_family_reservation(&job_id).is_none());
        // A rollback restores the fence it had.
        rollback.rollback(&mut tables);
        assert!(
            tables
                .source_reservation_refusal(&touching(&source, Vec::new()))
                .is_some()
        );
        put(&mut tables, &released).unwrap();
        let settled = DfsNamespaceJobReceipt::from_job(
            &{
                let mut job = released.into_job(now, now);
                job.status = DfsNamespaceJobStatus::Completed;
                job
            },
            now,
        )
        .unwrap();
        tables
            .apply_checked(DfsMetadataTableOp::PutNamespaceJobReceipt { receipt: settled })
            .unwrap();
        assert!(!tables.namespace_jobs.contains_key(&job_id));
    }

    /// Take `reservation` through a new body on `tables`, as a prepare
    /// validates it, and apply it once valid.
    fn step(
        tables: &mut DfsMetadataTables,
        reservation: &DfsSourceFamilyReservation,
        extra: Vec<DfsPreparedMetadataEffect>,
    ) -> Result<()> {
        let now = time::OffsetDateTime::UNIX_EPOCH;
        let job = reservation.clone().into_job(now, now);
        let mut effects = vec![DfsPreparedMetadataEffect::PutNamespaceJob { job: job.clone() }];
        effects.extend(extra);
        let payload = DfsPreparedOperationPayload::for_metadata_effects(
            DfsPreparedOperationScope {
                file_system_id: job.file_system_id.clone(),
                shard_id: DfsMetadataShardId::new("users"),
                owner_epoch: 1,
                operation_id: "reservation-step".into(),
            },
            Vec::new(),
            Vec::new(),
            effects,
            now,
        )
        .unwrap();
        let record = DfsPreparedOperationRecord {
            digest: DfsPreparedOperationDigest::at_sequence(&payload, 1).unwrap(),
            payload: std::sync::Arc::new(payload),
            status: DfsPreparedOperationStatus::Prepared,
            committed_entry: None,
        };
        tables.validate_source_family_reservation_step(&job, &record)?;
        tables.apply_checked(DfsMetadataTableOp::PutNamespaceJob { job })
    }

    #[test]
    fn a_reservation_moves_only_by_steps_of_its_state_machine() {
        let source = object("/users/moved");
        let bound = reservation(&source);
        let mut tables = DfsMetadataTables::default();
        // It starts bound, at the first attempt.
        assert!(step(&mut tables, &claimed(&bound, 0, 3), Vec::new()).is_err());
        step(&mut tables, &bound, Vec::new()).unwrap();
        // A changed identity is refused.
        let mut moved = bound.clone();
        moved.family_digest = "other".into();
        assert!(step(&mut tables, &moved, Vec::new()).is_err());
        step(&mut tables, &claimed(&bound, 0, 3), Vec::new()).unwrap();
        // A second claim needs the next attempt; so does giving a claim back.
        assert!(step(&mut tables, &claimed(&bound, 0, 4), Vec::new()).is_err());
        step(&mut tables, &claimed(&bound, 1, 4), Vec::new()).unwrap();
        assert!(step(&mut tables, &bound, Vec::new()).is_err());
        let mut given_back = bound.clone();
        given_back.attempt = 2;
        step(&mut tables, &given_back, Vec::new()).unwrap();
        // A bound reservation is given back as cancelled.
        let mut cancelled = given_back.clone();
        cancelled.state = DfsSourceFamilyReservationState::Released {
            outcome: DfsSourceFamilyReservationOutcome::Cancelled,
        };
        step(&mut tables, &cancelled, Vec::new()).unwrap();
        // Released is final.
        assert!(step(&mut tables, &claimed(&bound, 2, 5), Vec::new()).is_err());
        assert!(step(&mut tables, &given_back, Vec::new()).is_err());
        // A row on the shard is never created again.
        let mut fresh = DfsMetadataTables::default();
        step(&mut fresh, &bound, Vec::new()).unwrap();
        assert!(
            step(&mut fresh, &bound, Vec::new()).is_ok(),
            "an identical row is the same step"
        );
    }

    #[test]
    fn a_snapshot_loads_a_reservation_in_any_state() {
        let source = object("/users/moved");
        let mut tables = DfsMetadataTables::default();
        // Rows load as they are, whatever step they reached.
        put(&mut tables, &claimed(&reservation(&source), 3, 7)).unwrap();
        assert!(
            tables
                .source_reservation_refusal(&touching(&source, Vec::new()))
                .is_some()
        );
    }
}

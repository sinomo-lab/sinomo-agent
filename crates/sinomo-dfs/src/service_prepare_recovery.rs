//! Recovery of hidden metadata prepares after shard-authority movement.
//!
//! Visibility still goes through the normal canonical authorization path.
//! This module only adopts durable, non-visible work after proving that the
//! local node owns the exact same shard at a newer (or equal) certified epoch.

use std::collections::{BTreeMap, BTreeSet};

use time::OffsetDateTime;

use crate::*;

/// How maintenance left a prepared namespace write. A live caller
/// continues on its own. A deferred body still needs a recovery pass,
/// even when a different exchange frees capacity later in this pass.
pub(crate) enum BrowserWriteRecovery {
    Ordinary,
    Handled,
    Pending,
}

/// Result of one pass over durable prepares.
pub(crate) struct DfsPreparedRecoveryPass {
    /// False when cancellation stopped the pass, or a body's commit outcome
    /// stayed unknown or a retryable refusal deferred its recovery, so the
    /// pass must run again.
    pub(crate) completed: bool,
    /// The first body whose commit outcome stayed unknown, or else the first
    /// retryable refusal: what the pass's owner answers with.
    pub(crate) first_unsettled: Option<DfsError>,
}

/// Whether recovery refused a body only for now: `error` is a typed refusal
/// whose cause ends on its own event (a guard or fence, a closed or preparing
/// storage, a pending handoff or configuration, a held placement permit, a
/// moved record, an earlier body over its rows, a replica's state), or a
/// failed delivery. The body is tried again on its owner's next pass. Any
/// other error is recovery refusing the body itself under the shard's
/// current record (see `prepare_recovery_holds.rs`).
fn recovery_refusal_is_retryable(file_system_id: &DfsFileSystemId, error: &DfsError) -> bool {
    match error {
        DfsError::Network { .. }
        | DfsError::NetworkDelivery { .. }
        | DfsError::Distributed { .. }
        | DfsError::ContentStore { .. }
        | DfsError::InsufficientContentSpace { .. }
        | DfsError::WriteConfigurationPending
        | DfsError::MetadataShardMembershipHandoffParked { .. }
        | DfsError::StoragePreparationPending { .. }
        | DfsError::MetadataRejection { .. }
        | DfsError::CommitContentRepairPending { .. }
        | DfsError::StaleOwnerEpoch { .. }
        | DfsError::Busy { .. }
        | DfsError::ReceiptPublicationReserved { .. }
        | DfsError::PlacementPermitBusy { .. }
        | DfsError::ShardStorageClosed { .. }
        | DfsError::MountedMutationOutboxBusy { .. }
        | DfsError::RecordWaitParked { .. }
        | DfsError::ShardRecordChanged { .. }
        | DfsError::ShardAnswerDue { .. }
        | DfsError::PredecessorFinished { .. } => true,
        // A retiring primary frozen for a handoff refuses until it ends.
        DfsError::Metadata { message } => {
            crate::maintenance::job_triggers::RefusingHandoff::in_refusal(file_system_id, message)
                .is_some()
        }
        _ => false,
    }
}

/// Journal order on each shard: a prepare recovers after the prepares its
/// primary made before it, as a request's admission before its completion.
fn sort_prepared_operations(prepares: &mut [DfsPreparedOperationRecord]) {
    prepares.sort_by(|left, right| {
        (
            &left.digest.shard_id,
            left.digest.prepare_sequence,
            &left.digest.operation_id,
        )
            .cmp(&(
                &right.digest.shard_id,
                right.digest.prepare_sequence,
                &right.digest.operation_id,
            ))
    });
}

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    pub(crate) fn certified_local_recovery_shard(
        &mut self,
        _object: &DfsObjectMetadata,
        shard_id: &DfsMetadataShardId,
        owner_epoch: u64,
    ) -> Result<Option<DfsMetadataShardConfig>, DfsError> {
        let Some(context) =
            self.retained_metadata_replica_context(&_object.file_system_id, shard_id)?
        else {
            return Ok(None);
        };
        let shard = context.shard;
        if shard.primary_node_id != self.node_id || shard.epoch < owner_epoch {
            return Ok(None);
        }
        Ok(Some(shard))
    }

    #[cfg(test)]
    pub(crate) fn recover_durable_namespace_prepares(&mut self) -> Result<(), DfsError> {
        // An unknown outcome leaves the body prepared; a retryable refusal
        // is this caller's answer.
        match self
            .recover_durable_namespace_prepares_pass(&|| false)?
            .first_unsettled
        {
            Some(error) if !error.is_commit_outcome_unknown() => Err(error),
            _ => Ok(()),
        }
    }

    pub(crate) fn recover_durable_namespace_prepares_until_cancelled(
        &mut self,
        should_cancel: &(dyn Fn() -> bool + Sync),
    ) -> Result<bool, DfsError> {
        Ok(self
            .recover_durable_namespace_prepares_pass(should_cancel)?
            .completed)
    }

    /// One recovery pass over every durable prepare. A body whose commit
    /// outcome stays unknown, for example because a member it needs has not
    /// acknowledged or it is below its own commit floor, stays prepared and
    /// does not stop the pass: each body has its own requirements.
    pub(crate) fn recover_durable_namespace_prepares_pass(
        &mut self,
        should_cancel: &(dyn Fn() -> bool + Sync),
    ) -> Result<DfsPreparedRecoveryPass, DfsError> {
        let Some(backend) = self.metadata_backend.as_ref() else {
            return Ok(DfsPreparedRecoveryPass {
                completed: true,
                first_unsettled: None,
            });
        };
        let records = backend.list_prepared_operations()?;
        self.recover_prepared_operations_pass(records, should_cancel)
    }

    /// [`Self::recover_durable_namespace_prepares_pass`] as hydration runs it:
    /// it leaves out the prepares of a shard this node is retiring from in a
    /// pending membership handoff. The retiring primary is frozen and can no
    /// longer commit them, and the handoff carries them in its frozen prefix
    /// to the successor, whose epoch recovery decides them. A handoff collects
    /// its acknowledgements across maintenance ticks, so the retiring primary
    /// hydrates while it is frozen. The retained authority projection names
    /// the pending handoff; reading it touches no shard storage.
    pub(crate) fn recover_durable_namespace_prepares_pass_outside_pending_handoffs(
        &mut self,
        should_cancel: &(dyn Fn() -> bool + Sync),
        can_yield: bool,
        independent: &mut BTreeSet<(DfsObjectId, String, DfsVersion)>,
    ) -> Result<DfsPreparedRecoveryPass, DfsError> {
        let Some(backend) = self.metadata_backend.as_ref() else {
            return Ok(DfsPreparedRecoveryPass {
                completed: true,
                first_unsettled: None,
            });
        };
        let listed = backend.list_prepared_operations()?;
        let mut retiring = BTreeMap::<(DfsFileSystemId, DfsMetadataShardId), bool>::new();
        let mut records = Vec::with_capacity(listed.len());
        for record in listed {
            let key = (
                record.digest.file_system_id.clone(),
                record.digest.shard_id.clone(),
            );
            let handing_off = match retiring.get(&key) {
                Some(handing_off) => *handing_off,
                None => {
                    let handing_off = self
                        .retained_metadata_replica_context(&key.0, &key.1)?
                        .is_some_and(|context| {
                            context.pending_membership_handoff.is_some()
                                && context.shard.primary_node_id == self.node_id
                        });
                    retiring.insert(key, handing_off);
                    handing_off
                }
            };
            if !handing_off {
                records.push(record);
            }
        }
        if self.replication.recovery_exchanges.is_empty()
            && !self
                .publication_execution
                .current()
                .is_some_and(|owner| owner.concurrent_inline_enabled())
        {
            return self.recover_prepared_operations_pass(records, should_cancel);
        }
        // The intent scan and hydration share one live exchange. A newer
        // epoch can list both the retiring prepare and its replacement.
        // Only the original drives recovery of that pair in this pass.
        sort_prepared_operations(&mut records);
        let mut remaining = Vec::new();
        let mut handled = BTreeSet::new();
        let mut first_unknown = None;
        let mut first_retryable = None;
        let mut pending = false;
        for record in records {
            if should_cancel() {
                return Ok(DfsPreparedRecoveryPass {
                    completed: false,
                    first_unsettled: first_unknown,
                });
            }
            if let Some(intent) = &record.terminal_intent {
                let key = (record.shard_id.clone(), intent.intent_id.clone());
                if handled.contains(&key)
                    && crate::metadata_records::recovered_operation_id(
                        &record.operation_id,
                        record.owner_epoch,
                    )
                    .is_some()
                    && record
                        .completed_request_completion
                        .as_ref()
                        .is_some_and(|c| crate::posix::owner_write::proves_completion(&record, c))
                {
                    continue;
                }
                match self.recover_browser_write_step(&record, can_yield) {
                    Ok(BrowserWriteRecovery::Ordinary) => {}
                    Ok(step) => {
                        // The intent table also contains the opening of
                        // each sealed write. Its projection pass must not
                        // start a second recovery or staging driver.
                        independent.insert((
                            intent.object_id.clone(),
                            intent.intent_id.clone(),
                            intent.target_version.clone(),
                        ));
                        pending |= matches!(step, BrowserWriteRecovery::Pending);
                        handled.insert(key);
                        continue;
                    }
                    Err(error) if error.is_commit_outcome_unknown() => {
                        // A failed exchange still owns its rows. Give other
                        // operations their own chance at the durable cut.
                        handled.insert(key);
                        let cancelled = error.is_cancellation();
                        first_unknown.get_or_insert(error);
                        if cancelled {
                            return Ok(DfsPreparedRecoveryPass {
                                completed: false,
                                first_unsettled: first_unknown,
                            });
                        }
                        continue;
                    }
                    Err(error) if recovery_refusal_is_retryable(&record.file_system_id, &error) => {
                        handled.insert(key);
                        first_retryable.get_or_insert(error);
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            }
            remaining.push(record);
        }
        self.replication
            .recovery_exchanges
            .retain(|key, _| handled.contains(key));
        let mut pass = self.recover_prepared_operations_pass(remaining, should_cancel)?;
        // An unknown commit in either part of the pass takes precedence
        // over a retryable refusal.
        pass.first_unsettled = first_unknown.or_else(|| match pass.first_unsettled {
            Some(error) if error.is_commit_outcome_unknown() => Some(error),
            other => first_retryable.or(other),
        });
        pass.completed &= pass.first_unsettled.is_none() && !pending;
        Ok(pass)
    }

    /// Only maintenance can park without a caller. Keep the same response
    /// owner across the intent scan and hydration: either can encounter
    /// the original operation or its successor's replacement first.
    pub(crate) fn recover_browser_write_step(
        &mut self,
        record: &DfsPreparedOperationRecord,
        can_yield: bool,
    ) -> Result<BrowserWriteRecovery, DfsError> {
        use crate::inline_preparation::InlineWrite;
        use tokio::sync::oneshot::{channel, error::TryRecvError};
        let Some(data) = self
            .publication_execution
            .current()
            .filter(|owner| {
                owner.concurrent_inline_enabled() || !self.replication.recovery_exchanges.is_empty()
            })
            .map(|owner| sinomo_core::local::SinomoDataDir::new(owner.data_root()))
        else {
            return Ok(BrowserWriteRecovery::Ordinary);
        };
        if self
            .publication_execution
            .current()
            .is_some_and(|owner| owner.serves_prepare(&record.digest))
        {
            return Ok(BrowserWriteRecovery::Handled);
        }
        if !crate::inline_preparation::independent_body(record)
            || !record
                .completed_request_completion
                .as_ref()
                .is_some_and(|completion| {
                    crate::posix::owner_write::proves_completion(record, completion)
                })
        {
            return Ok(BrowserWriteRecovery::Ordinary);
        }
        let Some(intent) = &record.terminal_intent else {
            return Ok(BrowserWriteRecovery::Ordinary);
        };
        if self.recovery_is_held(&record.digest) {
            return Ok(BrowserWriteRecovery::Handled);
        }
        if !self
            .retained_metadata_replica_context(&record.file_system_id, &record.shard_id)?
            .is_some_and(|context| {
                context.shard.primary_node_id == self.node_id
                    && context.write_set.is_some()
                    && context.pending_membership_handoff.is_none()
                    && context.shard.epoch >= record.owner_epoch
            })
        {
            return Ok(BrowserWriteRecovery::Ordinary);
        }
        if !can_yield {
            // A synchronous rebind must rebuild its complete visible
            // projection now. Only the host maintenance turn can park
            // an exchange and consume its wake. Reservations and old-
            // epoch read fences remain in the durable tables throughout.
            crate::runtime_host::request_daemon_dfs_maintenance_reconciliation(
                &crate::runtime_host::DfsRuntimePaths::new(&data),
            )
            .map_err(|error| DfsError::Metadata {
                message: error.to_string(),
            })?;
            return Ok(BrowserWriteRecovery::Handled);
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return Ok(BrowserWriteRecovery::Ordinary);
        };
        let id = (record.shard_id.clone(), intent.intent_id.clone());
        let pending = &mut self.replication.recovery_exchanges;
        if pending.len() >= 2 && !pending.contains_key(&id) {
            // A finished round wakes the pass. Do not start an additional
            // synchronous exchange under the lane while capacity is full.
            return Ok(BrowserWriteRecovery::Pending);
        }
        let exchange = match pending.get_mut(&id).map(|rx| rx.try_recv()) {
            Some(Err(TryRecvError::Empty)) => return Ok(BrowserWriteRecovery::Pending),
            Some(Ok(answer)) => answer,
            _ => Default::default(),
        };
        pending.remove(&id);
        let previous = std::mem::replace(
            &mut self.namespace_execution.inline_write,
            InlineWrite::Recovering(exchange),
        );
        let outcome = self.recover_one_prepared_operation(record.clone());
        let active = std::mem::replace(&mut self.namespace_execution.inline_write, previous);
        if let InlineWrite::Recovering(mut exchange) = active
            && exchange.waiting()
        {
            // The new task can run before this maintenance pass returns.
            // It retains only a release receiver, never the admission itself.
            let mut released = self
                .publication_execution
                .current()
                .and_then(|owner| owner.recovery_release())
                .ok_or_else(|| DfsError::Metadata {
                    message: "prepared write recovery lost its execution admission".into(),
                })?;
            let (mut tx, rx) = channel();
            self.replication.recovery_exchanges.insert(id, rx);
            runtime.spawn(async move {
                tokio::select! {
                    biased;
                    _ = tx.closed() => return,
                    _ = released.changed() => {}
                }
                tokio::select! {
                    biased;
                    _ = tx.closed() => return,
                    _ = exchange.wait(None) => {}
                }
                if tx.send(exchange).is_ok() {
                    let paths = crate::runtime_host::DfsRuntimePaths::new(&data);
                    if let Err(error) =
                        crate::runtime_host::request_daemon_dfs_maintenance_reconciliation(&paths)
                    {
                        tracing::debug!(%error, "prepared write recovery wake failed");
                    }
                }
            });
            Ok(BrowserWriteRecovery::Pending)
        } else {
            // Only a refusal of the durable body itself can put it on
            // hold. Admission and exchange setup errors still reach the owner.
            if let Err(error) = outcome {
                if error.is_commit_outcome_unknown()
                    || error.is_cancellation()
                    || recovery_refusal_is_retryable(&record.file_system_id, &error)
                {
                    return Err(error);
                }
                self.hold_refused_prepare(&record.digest, &error);
            }
            Ok(BrowserWriteRecovery::Handled)
        }
    }

    /// [`Self::recover_durable_namespace_prepares_pass`] over the durable
    /// prepares of the local copy of `shard_id` only.
    pub(crate) fn recover_durable_namespace_prepares_on_shard_pass(
        &mut self,
        shard_id: &DfsMetadataShardId,
        should_cancel: &(dyn Fn() -> bool + Sync),
    ) -> Result<DfsPreparedRecoveryPass, DfsError> {
        let Some(backend) = self.metadata_backend.as_ref() else {
            return Ok(DfsPreparedRecoveryPass {
                completed: true,
                first_unsettled: None,
            });
        };
        let records = backend.prepared_operations_on_shard(shard_id)?;
        self.recover_prepared_operations_pass(records, should_cancel)
    }

    fn recover_prepared_operations_pass(
        &mut self,
        mut records: Vec<crate::DfsPreparedOperationRecord>,
        should_cancel: &(dyn Fn() -> bool + Sync),
    ) -> Result<DfsPreparedRecoveryPass, DfsError> {
        let mut pass = DfsPreparedRecoveryPass {
            completed: true,
            first_unsettled: None,
        };
        let mut first_retryable = None;
        sort_prepared_operations(&mut records);
        for record in records {
            if should_cancel() {
                pass.completed = false;
                return Ok(pass);
            }
            // A body recovery refused under this record waits for an event
            // that can change that; this pass leaves it.
            if self.recovery_is_held(&record.digest) {
                continue;
            }
            // A destination's adoption prepare is recovered when its move's
            // coordinator sends the adoption again, under the source's claim
            // of it (see `posix/cross_shard/source_reservation.rs`).
            if crate::metadata_records::is_adoption_operation_id(&record.digest.operation_id) {
                continue;
            }
            let digest = record.digest.clone();
            // Current complete bodies already seal W receipts and terminal
            // intent, so content and namespace use the same recovery decision.
            // Each body has its own requirements: one that does not recover
            // now leaves the others to recover.
            match self.recover_one_prepared_operation(record) {
                Ok(_) => {}
                Err(error) if error.is_commit_outcome_unknown() => {
                    // The other bodies are still attempted, but the pass is
                    // not complete: its owner runs recovery again.
                    let cancelled = error.is_cancellation();
                    pass.first_unsettled.get_or_insert(error);
                    if cancelled {
                        pass.completed = false;
                        return Ok(pass);
                    }
                }
                Err(error) if error.is_cancellation() => return Err(error),
                Err(error) if recovery_refusal_is_retryable(&digest.file_system_id, &error) => {
                    // Not now: the pass is not complete, and its owner runs
                    // recovery again on its own events.
                    first_retryable.get_or_insert(error);
                }
                Err(error) => self.hold_refused_prepare(&digest, &error),
            }
        }
        if pass.first_unsettled.is_none() {
            pass.first_unsettled = first_retryable;
        }
        pass.completed = pass.first_unsettled.is_none() && !should_cancel();
        Ok(pass)
    }

    fn recovery_is_held(&self, digest: &DfsPreparedOperationDigest) -> bool {
        crate::prepare_recovery_holds::is_held(&self.node_id, digest)
            && crate::prepare_recovery_holds::held_under(
                &self.node_id,
                digest,
                self.recovery_record(digest).as_ref(),
            )
    }

    /// The shard record recovery of `digest` runs under on this node, if the
    /// node holds one.
    fn recovery_record(
        &self,
        digest: &DfsPreparedOperationDigest,
    ) -> Option<crate::DfsMetadataShardConfig> {
        self.control_plane.as_ref()?;
        self.retained_metadata_replica_context(&digest.file_system_id, &digest.shard_id)
            .ok()
            .flatten()
            .map(|context| context.shard)
    }

    /// Report `digest`, a body recovery refused with `error`, and hold it
    /// back from later passes under the shard's current record.
    fn hold_refused_prepare(&self, digest: &DfsPreparedOperationDigest, error: &DfsError) {
        let record = self.recovery_record(digest);
        let attempts = crate::prepare_recovery_holds::hold(&self.node_id, digest, record.clone());
        tracing::warn!(
            target: "sinomo.dfs",
            event = "dfs.metadata.prepare.recovery_held",
            node = %self.node_id,
            file_system = %digest.file_system_id,
            shard = %digest.shard_id.0,
            operation = %digest.operation_id,
            owner_epoch = digest.owner_epoch,
            prepare_sequence = digest.prepare_sequence,
            record_epoch = ?record.as_ref().map(|record| record.epoch),
            attempts,
            %error,
            "recovery refused a prepared body; later passes leave it until the shard's record changes"
        );
    }

    /// Recover the live prepares of at most `max_requests` of `requests`,
    /// each on its authority shard, and return how many requests recovered
    /// any. A request's prepares recover in journal order, its row prepares
    /// first; the first whose commit outcome stays unknown ends that
    /// request's turn, since what follows it depends on it.
    ///
    /// `pass` is maintenance's pass over pending requests. There, a body
    /// that does not recover ends only its own request's turn: a body
    /// recovery refuses is reported and held back (see
    /// `prepare_recovery_holds.rs`), a held one is left, and the first
    /// retryable refusal is returned once the other requests had theirs. A
    /// request's own admission (`pass` false) is answered with the first
    /// error, as its caller's own retry is the event that tries it again.
    pub(crate) fn recover_durable_namespace_prepares_for_requests(
        &mut self,
        requests: &BTreeSet<(DfsMetadataShardId, NodeId, String)>,
        max_requests: usize,
        pass: bool,
    ) -> Result<usize, DfsError> {
        let Some(backend) = self.metadata_backend.as_ref() else {
            return Ok(0);
        };
        let mut pending = Vec::new();
        for (shard_id, requester, request) in requests {
            if pending.len() >= max_requests {
                break;
            }
            let mut records =
                backend.prepared_operations_for_request(shard_id, requester, request)?;
            if !records.is_empty() {
                sort_prepared_operations(&mut records);
                pending.push(records);
            }
        }
        let mut recovered = 0;
        let mut first_retryable = None;
        for records in pending {
            let mut done_any = false;
            for record in records {
                if pass && self.recovery_is_held(&record.digest) {
                    break;
                }
                let digest = record.digest.clone();
                // An unknown outcome leaves the request pending; its admission
                // answers the caller with that unknown outcome. Cancellation
                // still stops this caller, which keeps the unfinished turn.
                match self.recover_one_prepared_operation(record) {
                    Ok(done) => done_any |= done,
                    Err(error) if error.is_commit_outcome_unknown() && !error.is_cancellation() => {
                        break;
                    }
                    Err(error) if !pass || error.is_cancellation() => return Err(error),
                    Err(error) if recovery_refusal_is_retryable(&digest.file_system_id, &error) => {
                        first_retryable.get_or_insert(error);
                        break;
                    }
                    Err(error) => {
                        self.hold_refused_prepare(&digest, &error);
                        break;
                    }
                }
            }
            recovered += usize::from(done_any);
        }
        match first_retryable {
            Some(error) => Err(error),
            None => Ok(recovered),
        }
    }

    /// Abort `record` if it is a row prepare of a request whose final
    /// outcome the shard already holds: a request's receipt and its
    /// completed row are final, so a row prepare that would replace either
    /// can never commit. Only the shard's current primary, at `epoch`, does
    /// so. Returns whether `record` was such a prepare.
    fn retire_obsolete_namespace_admission(
        &mut self,
        record: &DfsPreparedOperationRecord,
        epoch: u64,
    ) -> Result<bool, DfsError> {
        let rows = record
            .metadata_effects
            .iter()
            .filter_map(|effect| match effect {
                DfsPreparedMetadataEffect::PutNamespaceRequest { request } => {
                    Some(request.as_ref().clone())
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if rows.is_empty() {
            return Ok(false);
        }
        let backend = self
            .metadata_backend
            .as_mut()
            .ok_or_else(|| DfsError::Metadata {
                message: "namespace admission recovery requires the current backend".into(),
            })?;
        let mut obsolete = false;
        for row in &rows {
            let outcome = backend.namespace_request_admission_snapshot(
                &record.digest.shard_id,
                &row.requester_node_id,
                &row.request_id,
            )?;
            if crate::metadata_backend::prepared_operation::namespace_request_row_replaces_final_outcome(
                outcome.receipt.is_some(),
                outcome.request.as_ref(),
                row,
            ) {
                obsolete = true;
                break;
            }
        }
        if !obsolete {
            return Ok(false);
        }
        let operation_id =
            crate::metadata_records::retired_admission_operation_id(&record.digest.operation_id);
        if let Some(retiring) = backend.prepared_operation_record(&operation_id)? {
            // An earlier retirement whose own commit is unknown, or that an
            // earlier primary prepared, recovers as any other prepare.
            if retiring.status == DfsPreparedOperationStatus::Prepared {
                return self.recover_one_prepared_operation(retiring);
            }
            return Ok(true);
        }
        self.publish_metadata_effects_on_shard(
            DfsPreparedOperationScope {
                file_system_id: record.digest.file_system_id.clone(),
                shard_id: record.digest.shard_id.clone(),
                owner_epoch: epoch,
                operation_id,
            },
            Vec::new(),
            Vec::new(),
            vec![DfsPreparedMetadataEffect::ResolvePreparedOperation {
                digest: record.digest.clone(),
                status: DfsPreparedOperationStatus::Aborted,
            }],
        )?;
        Ok(true)
    }

    /// Recover `record`, a prepared body, at this node if it is its shard's
    /// primary. Whoever calls this for its own work tries the body even if
    /// passes hold it back; a recovery ends that hold.
    pub(crate) fn recover_one_prepared_operation(
        &mut self,
        record: DfsPreparedOperationRecord,
    ) -> Result<bool, DfsError> {
        let digest = record.digest.clone();
        let recovered = self.recover_prepared_operation_body(record)?;
        if recovered {
            crate::prepare_recovery_holds::release(&self.node_id, &digest);
        }
        Ok(recovered)
    }

    fn recover_prepared_operation_body(
        &mut self,
        record: DfsPreparedOperationRecord,
    ) -> Result<bool, DfsError> {
        if record.status != DfsPreparedOperationStatus::Prepared {
            return Ok(false);
        }
        if record.metadata_effects.iter().any(|effect| matches!(effect,
            DfsPreparedMetadataEffect::PutNamespaceJob { job }
                if job.kind == DfsNamespaceJobKind::ParentCountParticipant)) {
            // A participant recovers under its own id, never a recover: id:
            // its coordinator sends each phase under that id.
            record.validate()?;
            let (participant, _) = record.metadata_effects.iter().find_map(|effect| match effect {
                DfsPreparedMetadataEffect::PutNamespaceJob { job } => job.parent_count_participant(),
                _ => None,
            }).ok_or_else(|| DfsError::Metadata { message: "parent prepare omitted its declared participant".into() })?;
            participant.validate_phase_payload(&record.payload)?;
            let participant = participant.clone();
            return self.recover_parent_count_participant_prepare(&record, &participant);
        }
        if self.control_plane.is_none() {
            if record.digest.owner_epoch == 0 {
                if self.retire_obsolete_namespace_admission(&record, 0)? {
                    return Ok(true);
                }
                let committed = self.commit_stored_prepared_operation(&record.digest)?;
                self.finish_recovered_prepared_publication(
                    &committed.payload,
                    committed.published,
                )?;
                return Ok(true);
            }
            return Ok(false);
        };
        let Some(context) = self.retained_metadata_replica_context(
            &record.digest.file_system_id,
            &record.digest.shard_id,
        )?
        else {
            return Ok(false);
        };
        let shard = context.shard;
        if shard.primary_node_id != self.node_id || shard.epoch < record.digest.owner_epoch {
            return Ok(false);
        }
        if self.retire_obsolete_namespace_admission(&record, shard.epoch)? {
            return Ok(true);
        }
        if shard.epoch != record.digest.owner_epoch {
            let operation_id = crate::metadata_records::recovery_operation_id(
                &record.digest.operation_id,
                shard.epoch,
            );
            if let Some(digest) = self
                .metadata_backend
                .as_ref()
                .expect("recovery backend")
                .prepared_operation_digest(&operation_id)?
            {
                let committed = self.commit_stored_prepared_operation(&digest)?;
                self.finish_recovered_prepared_publication(
                    &committed.payload,
                    committed.published,
                )?;
                return Ok(true);
            }
            let mut payload = (*record.payload).clone();
            payload.operation_id = operation_id;
            payload.owner_epoch = shard.epoch;
            if let Some(intent) = payload.prepared_intent.as_mut() {
                intent.owner_epoch = shard.epoch;
            }
            if let Some(intent) = payload.terminal_intent.as_mut() {
                intent.owner_epoch = shard.epoch;
            }
            payload
                .metadata_effects
                .push(DfsPreparedMetadataEffect::ResolvePreparedOperation {
                    digest: record.digest.clone(),
                    status: DfsPreparedOperationStatus::Superseded,
                });
            // Original read-set, content evidence, effects and caller identity
            // remain immutable. The new owner certifies a new complete body;
            // old reservation retirement is atomic with this guarded commit.
            let committed = self.publish_prepared_operation(payload)?;
            self.finish_recovered_prepared_publication(&committed.payload, committed.published)?;
            return Ok(true);
        }
        let committed = self.commit_stored_prepared_operation(&record.digest)?;
        self.finish_recovered_prepared_publication(&committed.payload, committed.published)?;
        Ok(true)
    }

    pub(crate) fn finish_recovered_prepared_publication(
        &mut self,
        payload: &DfsPreparedOperationPayload,
        published: bool,
    ) -> Result<(), DfsError> {
        if published {
            // Keep the real commit's follow-up work even if rebuilding a local
            // projection fails. Recovery must publish its commit marker too.
            self.record_message_committed_work(DfsMessageCommittedWork {
                publish_metadata: true,
                semantic_changes: true,
                repair_maintenance: payload.terminal_intent.is_some(),
                namespace_maintenance: payload.metadata_effects.iter().any(|effect| {
                    matches!(effect, DfsPreparedMetadataEffect::PutNamespaceJob { .. })
                }),
                ..Default::default()
            });
        }
        self.refresh_recorded_prepared_rows(payload)?;
        if let Some(intent) = payload.terminal_intent.as_ref() {
            self.refresh_committed_write_projection(&intent.intent_id)?;
        }
        Ok(())
    }

    /// Map each durable write intent to the exact local metadata shard that
    /// contains it. A combined snapshot loses this provenance, so recovery
    /// intentionally uses shard-scoped snapshots. Historical copies can
    /// legitimately survive a shard move; duplicate keys are therefore
    /// omitted from this adoption map so recovery fails closed instead of
    /// assigning ambiguous work to whichever shard happened to scan last.
    pub(crate) fn durable_write_intent_shards_until_cancelled(
        &self,
        should_cancel: &(dyn Fn() -> bool + Sync),
    ) -> Result<Option<BTreeMap<(DfsObjectId, String), DfsMetadataShardId>>, DfsError> {
        let Some(backend) = self.metadata_backend.as_ref() else {
            return Ok(Some(BTreeMap::new()));
        };
        if should_cancel() {
            return Ok(None);
        };
        let mut intent_shards = BTreeMap::new();
        let mut ambiguous_intents = BTreeSet::new();
        for status in backend.metadata_shard_statuses()? {
            if should_cancel() {
                return Ok(None);
            }
            let mut cursor = None;
            loop {
                if should_cancel() {
                    return Ok(None);
                }
                let Some(page) = backend.write_intents_on_shard_page(
                    &status.shard_id,
                    cursor.as_ref(),
                    DFS_METADATA_OBJECT_INTENT_PAGE_SIZE,
                )?
                else {
                    break;
                };
                for intent in page.intents {
                    if should_cancel() {
                        return Ok(None);
                    }
                    let key = (intent.object_id, intent.intent_id);
                    if ambiguous_intents.contains(&key) {
                        continue;
                    }
                    if intent_shards
                        .insert(key.clone(), status.shard_id.clone())
                        .is_some()
                    {
                        intent_shards.remove(&key);
                        ambiguous_intents.insert(key);
                    }
                }
                let Some(next_cursor) = page.next_cursor else {
                    break;
                };
                cursor = Some(next_cursor);
            }
        }
        Ok(Some(intent_shards))
    }

    /// Recover current complete bodies under the current certified owner.
    /// A new epoch creates a new digest and atomically resolves the old reservation.
    pub(crate) fn adopt_prepared_write_intent_for_recovery(
        &mut self,
        intent: &mut DfsWriteIntentRecord,
        durable_shard_id: Option<&DfsMetadataShardId>,
    ) -> Result<bool, DfsError> {
        if !matches!(
            intent.status,
            DfsWriteIntentStatus::Staging | DfsWriteIntentStatus::ReceiptsPending
        ) {
            return Ok(false);
        }
        let Some(shard_id) = durable_shard_id else {
            return Ok(false);
        };
        let operation_id = format!("write:{}", intent.intent_id);
        let record = self
            .metadata_backend
            .as_ref()
            .ok_or_else(|| DfsError::Metadata {
                message: "current intent recovery requires an actual prepared backend".into(),
            })?
            .prepared_operation_record(&operation_id)?;
        if let Some(record) = record {
            if record.digest.shard_id != *shard_id {
                return Ok(false);
            }
            if !self.recover_one_prepared_operation(record)? {
                return Ok(false);
            }
            if let Some(current) = self
                .metadata_backend
                .as_ref()
                .expect("recovery backend")
                .get_intent(&intent.object_id, &intent.intent_id)?
            {
                *intent = current;
                return Ok(true);
            }
            return Err(DfsError::Metadata {
                message: "committed recovery lost its sealed terminal intent".into(),
            });
        }
        // A current create can durably admit its intent/receipt before the
        // sealed content body or first visible object exists. Its saved object
        // is an identity anchor only; the same certified shard check below
        // still owns adoption. Transient transfer recovery grants neither a
        // content receipt nor a visible namespace entry.
        let object = match self.current_read_object_metadata(&intent.object_id) {
            Ok(object) => object,
            Err(DfsError::UnknownObject { object_id })
                if object_id == intent.object_id
                    && intent.publication.is_current()
                    && intent.base_version.is_none() =>
            {
                match intent.object_metadata.as_ref().filter(|object| {
                    object.object_id == intent.object_id
                        && object.file_system_id == intent.file_system_id
                }) {
                    Some(object) => object.clone(),
                    None => return Err(DfsError::UnknownObject { object_id }),
                }
            }
            Err(error) => return Err(error),
        };
        let Some(shard) =
            self.certified_local_recovery_shard(&object, shard_id, intent.owner_epoch)?
        else {
            return Ok(false);
        };
        if intent.owner_epoch < shard.epoch {
            // A run after publication finished an earlier body over the
            // intent's row adopts the row as that body left it.
            let mut supplied = Some(intent.clone());
            let (object_id, intent_id) = (intent.object_id.clone(), intent.intent_id.clone());
            let adopted = self.publish_from_current_rows(|service| {
                let mut adopted = match supplied.take() {
                    Some(supplied) => supplied,
                    None => service
                        .metadata_backend
                        .as_ref()
                        .expect("recovery backend")
                        .get_intent(&object_id, &intent_id)?
                        .ok_or_else(|| DfsError::Metadata {
                            message: "adopted intent lost its durable row".into(),
                        })?,
                };
                if adopted.owner_epoch >= shard.epoch {
                    return Ok::<_, DfsError>(adopted);
                }
                adopted.owner_epoch = shard.epoch;
                adopted.updated_at = Some(OffsetDateTime::now_utc());
                service.publish_object_metadata_effects(
                    &object,
                    vec![DfsPreparedMetadataEffect::PutIntent {
                        intent: adopted.clone(),
                    }],
                )?;
                Ok(adopted)
            })?;
            *intent = adopted;
        }
        Ok(intent.owner_epoch == shard.epoch)
    }

    /// Every recovered write uses the same complete current publication path.
    pub(crate) fn apply_recovered_commit_ready_intent(
        &mut self,
        intent_id: &str,
    ) -> Result<(), DfsError> {
        if self.coordinator.intent(intent_id).is_some_and(|intent|
            intent.publication.current_precondition().is_some()) {
            self.try_apply_committed_intent_if_ready(intent_id)
        } else {
            self.apply_committed_intent(intent_id)
        }
    }
}

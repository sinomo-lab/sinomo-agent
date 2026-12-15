//! Sole current effect projector, shared by durable commit and replica recovery.
use super::*;
use crate::metadata_records::{
    DfsPreparedOperationCommitReference, DfsPreparedOperationDigest, DfsPreparedOperationRecord,
    DfsPreparedOperationStatus,
};

/// The checked effect of one frame against its predecessor tables. Only the
/// replica that proves that same cut may retain it across writer acquisitions.
#[derive(Clone, Debug)]
pub(crate) struct ValidatedTransition {
    record: DfsPreparedOperationRecord,
    outcome: Option<DfsPreparedOperationEviction>,
}

impl ValidatedTransition {
    fn table_op(&self) -> DfsMetadataTableOp {
        match &self.record.committed_entry {
            Some(entry) => DfsMetadataTableOp::CommitPreparedOperationV7 {
                digest: self.record.digest.clone(),
                committed_entry: entry.clone(),
            },
            None => DfsMetadataTableOp::PutPreparedOperationV7 {
                record: Box::new(self.record.clone()),
            },
        }
    }
}

impl DfsMetadataTables {
    pub(super) fn apply_prepared_operation_v7_with_rollback(
        &mut self,
        record: DfsPreparedOperationRecord,
        rollback: &mut DfsMetadataTableRollback,
    ) -> Result<()> {
        if let Some(prepare) = self.validate_prepare_for_insert(record)? {
            self.install_validated_transition(prepare, rollback)?;
        }
        Ok(())
    }

    pub(crate) fn validate_prepare_for_insert(
        &mut self,
        record: DfsPreparedOperationRecord,
    ) -> Result<Option<ValidatedTransition>> {
        record.validate()?;
        if let Some(outcome) = self.prepared_operation_evictions.get(&record.operation_id) {
            // The digest binds the body: the prepare of a committed write,
            // replayed after its commit left its outcome in the body's
            // place, changes nothing. A collected body stays refused.
            if outcome.digest == record.digest
                && outcome.status == DfsPreparedOperationStatus::Committed
                && record.payload.commit_leaves_outcome_in_rows()
            {
                return Ok(None);
            }
            return Err(MetadataBackendError::Serde(
                "prepared identity has already been terminally evicted".into(),
            ));
        }
        if let Some(previous) = self.prepared_operations_v7.get(&record.operation_id) {
            if previous.digest != record.digest || previous.payload != record.payload {
                return Err(MetadataBackendError::Serde(
                    "current operation id reuses another immutable body".into(),
                ));
            }
            return Ok(None);
        }
        if record.status != DfsPreparedOperationStatus::Prepared {
            return Err(MetadataBackendError::Serde(
                "journal prepare must be nonterminal".into(),
            ));
        }
        crate::metadata_backend::prepared_operation::validate_preparation_against_tables(
            self,
            &record.shard_id,
            &record,
        )?;
        Ok(Some(ValidatedTransition {
            record,
            outcome: None,
        }))
    }

    fn install_validated_prepare(
        &mut self,
        record: DfsPreparedOperationRecord,
        rollback: &mut DfsMetadataTableRollback,
    ) {
        if let Some(intent) = &record.prepared_intent {
            self.apply_with_rollback(
                DfsMetadataTableOp::PutIntent {
                    intent: intent.clone(),
                },
                rollback,
            );
        }
        for receipt in &record.content_receipts {
            // A receipt sealed for a holder that has not answered is a plan.
            // The commit records it, and only for a holder that confirmed.
            if crate::single_round::receipt_is_planned(receipt) {
                continue;
            }
            self.apply_with_rollback(
                DfsMetadataTableOp::PutReceipt {
                    receipt: receipt.clone(),
                },
                rollback,
            );
        }
        if let Some(completion) = &record.completed_request {
            let key = (
                completion.requester_node_id.clone(),
                completion.request_id.clone(),
            );
            if !self.namespace_requests.contains_key(&key) {
                let mut pending = completion.clone();
                pending.status = DfsNamespaceRequestStatus::Pending;
                pending.result = None;
                pending.posix_coordination_result = None;
                pending.recovery_attempts = 0;
                pending.last_recovery_error = None;
                pending.updated_at = pending.created_at;
                self.apply_with_rollback(
                    DfsMetadataTableOp::put_namespace_request(pending),
                    rollback,
                );
            }
        }
        self.put_prepared_operation_indexed(record);
    }

    pub(super) fn validate_prepared_operation_v7_commit(
        &self,
        digest: &DfsPreparedOperationDigest,
        entry: &DfsPreparedOperationCommitReference,
    ) -> Result<()> {
        if let Some(witness) = self.prepared_operation_evictions.get(&digest.operation_id) {
            witness.validate()?;
            if witness.digest == *digest && witness.committed_entry.as_deref() == Some(entry) {
                return Ok(());
            }
            return Err(MetadataBackendError::Serde(
                "commit changes an evicted terminal identity".into(),
            ));
        }
        let record = self
            .prepared_operations_v7
            .get(&digest.operation_id)
            .ok_or_else(|| {
                MetadataBackendError::Serde("commit has no durable complete preparation".into())
            })?;
        record.validate()?;
        entry.validate(digest)?;
        if record.digest != *digest
            || matches!(
                record.status,
                DfsPreparedOperationStatus::Aborted | DfsPreparedOperationStatus::Superseded
            )
        {
            return Err(MetadataBackendError::Serde(
                "current commit dependency/scope/terminal state mismatch".into(),
            ));
        }
        if record
            .committed_entry
            .as_ref()
            .is_some_and(|previous| previous.as_ref() != entry)
        {
            return Err(MetadataBackendError::Serde(
                "exact current commit replay changes its retained journal slot".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn commit_prepared_operation_v7_with_rollback(
        &mut self,
        digest: &DfsPreparedOperationDigest,
        entry: &DfsPreparedOperationCommitReference,
        rollback: &mut DfsMetadataTableRollback,
    ) -> Result<()> {
        if let Some(commit) = self.validate_commit_for_install(digest, entry)? {
            self.install_validated_transition(commit, rollback)?;
        }
        Ok(())
    }

    pub(crate) fn validate_commit_for_install(
        &self,
        digest: &DfsPreparedOperationDigest,
        entry: &DfsPreparedOperationCommitReference,
    ) -> Result<Option<ValidatedTransition>> {
        self.validate_prepared_operation_v7_commit(digest, entry)?;
        if self
            .prepared_operation_evictions
            .contains_key(&digest.operation_id)
        {
            return Ok(None);
        }
        let mut record = self
            .prepared_operations_v7
            .get(&digest.operation_id)
            .expect("checked current record")
            .clone();
        if record.committed_entry.is_some() {
            return Ok(None);
        }
        crate::metadata_backend::prepared_operation::validate_prepared_operation_commit(
            self,
            &record,
            &entry.unconfirmed_holders,
        )?;
        record.status = DfsPreparedOperationStatus::Committed;
        record.committed_entry = Some(Box::new(entry.clone()));
        record.validate()?;
        let outcome = if record.payload.commit_leaves_outcome_in_rows() {
            let outcome = DfsPreparedOperationEviction {
                digest: record.digest.clone(),
                status: record.status,
                committed_entry: record.committed_entry.clone(),
            };
            outcome.validate()?;
            Some(outcome)
        } else {
            None
        };
        Ok(Some(ValidatedTransition { record, outcome }))
    }

    pub(crate) fn install_validated_transition(
        &mut self,
        transition: ValidatedTransition,
        rollback: &mut DfsMetadataTableRollback,
    ) -> Result<DfsMetadataTableOp> {
        let op = transition.table_op();
        rollback.record(self, &op);
        let ValidatedTransition { record, outcome } = transition;
        let Some(entry) = record.committed_entry.as_deref() else {
            self.install_validated_prepare(record, rollback);
            return Ok(op);
        };
        let digest = &record.digest;
        // The commit point counted W confirmed holders without the ones its
        // record lists: they get no receipt and are no location of the
        // version, in the same table batch that makes the version visible.
        let without_unconfirmed =
            crate::metadata_backend::prepared_operation::committed_transaction_without_unconfirmed_holders(
                &record,
                &entry.unconfirmed_holders,
            );
        let transaction = without_unconfirmed.as_ref().unwrap_or(&record.transaction);
        for effect in &record.metadata_effects {
            crate::metadata_backend::prepared_operation::apply_metadata_effect_with_rollback(
                self, effect, rollback,
            )?;
        }
        for receipt in &record.content_receipts {
            if crate::single_round::receipt_is_planned(receipt)
                && !entry.unconfirmed_holders.contains(&receipt.replica_node_id)
            {
                self.apply_with_rollback(
                    DfsMetadataTableOp::PutReceipt {
                        receipt: receipt.clone(),
                    },
                    rollback,
                );
            }
        }
        if !transaction.objects.is_empty()
            || !transaction.versions.is_empty()
            || !transaction.advisory_lock_states.is_empty()
            || transaction.file_version_pins.is_some()
            || transaction.content_reference_identity.is_some()
        {
            // The commit already owns exclusive mutable tables and a rollback
            // for the complete replay batch. Use the same ordered planner once
            // instead of copying unrelated history and applying its result again.
            crate::metadata_namespace_transaction::preapply_namespace_transaction_table_ops_at(
                self,
                transaction,
                entry.created_at,
                None,
                rollback,
            );
        }
        if let Some(terminal) = &record.terminal_intent {
            // The same commit publishes the complete terminal write witness.
            // It still owns unfinished N repair and a running content-copy
            // job's result recovery. History GC alone compacts that owner once
            // those durable lifetimes are complete; a retry receipt cannot
            // execute its remaining work.
            self.apply_with_rollback(
                DfsMetadataTableOp::PutIntent {
                    intent: terminal.clone(),
                },
                rollback,
            );
        }
        let request_op = if let Some(request) = &record.completed_request {
            self.missing_namespace_request_completion_op(std::borrow::Cow::Borrowed(request))
        } else {
            record
                .completed_request_completion
                .as_ref()
                .and_then(|completion| {
                    self.missing_compact_namespace_request_completion_op(completion)
                })
        };
        if let Some(op) = request_op {
            self.apply_with_rollback(op, rollback);
        }
        if let Some(outcome) = outcome {
            if let Some(prepared) = self.prepared_operations_v7.remove(&digest.operation_id) {
                self.unindex_namespace_prepare_footprint(&prepared);
                self.unindex_namespace_prepare_request(&prepared);
                if let Some(intent) = &prepared.terminal_intent {
                    self.refresh_receipt_reservations(&intent.object_id);
                }
            }
            self.prepared_operation_evictions
                .insert(digest.operation_id.clone(), outcome);
        } else {
            self.put_prepared_operation_indexed(record);
        }
        Ok(op)
    }
}

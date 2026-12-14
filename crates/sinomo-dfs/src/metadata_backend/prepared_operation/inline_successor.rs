//! An authorized commit may carry a second request's hidden prepare through
//! the same journal sync. Its writer owns no authorization to commit that
//! second request. The ordinary prepare and commit records recover separately.

use super::*;
use crate::metadata_journal::{DfsMetadataJournalFrame, journal_segment_id};

impl LocalSobjMetadataBackend {
    /// Check both identities at the writer cut, while the first prepare still
    /// reserves its rows. Do not join an existing opening or finish a predecessor
    /// here. Those cases need the successor's normal admission and recovery.
    pub(super) fn can_pair_inline_successor(
        &self,
        current: &DfsPreparedOperationRecord,
        next: &DfsPreparedOperationPayload,
    ) -> bool {
        let Some(slot) = self.next_sequence.checked_add(1) else {
            return false;
        };
        if slot == u64::MAX
            || journal_segment_id(self.next_sequence) != journal_segment_id(slot)
            || current.digest.prepare_sequence != self.materialized_through_sequence
            || current.digest.prepare_sequence.checked_add(1) != Some(self.next_sequence)
            || current.status != DfsPreparedOperationStatus::Prepared
            || next.owner_epoch == 0
            || self.instance_authority_epoch != Some(next.owner_epoch)
            || current.owner_epoch != next.owner_epoch
            || current.file_system_id != next.file_system_id
            || current.shard_id != next.shard_id
            || current.operation_id == next.operation_id
            || !self.tables.file_systems.contains_key(&next.file_system_id)
            || self
                .tables
                .prepared_operations_v7
                .contains_key(&next.operation_id)
            || self
                .tables
                .prepared_operation_evictions
                .contains_key(&next.operation_id)
            // A declined pairing is not a refusal of the current request.
            // Leave reporting the guard to the successor's own admission.
            || self.tables.source_reservation_refusal(next).is_some()
        {
            return false;
        }
        let Some((first, original)) = self.held_overwrite(&current.payload) else {
            return false;
        };
        let Some((second, request)) = self.held_overwrite(next) else {
            return false;
        };
        let key = request.request_key();
        let tables = &self.tables;
        first.object_id != second.object_id
            && original.request_key() != key
            && current.transaction.transaction_id != next.transaction.transaction_id
            && !tables.namespace_requests.contains_key(&key)
            && !tables.namespace_request_receipts.contains_key(&key)
            && !tables.namespace_prepare_request_owners.contains_key(&key)
            && !tables.namespace_request_history_expired(&key.0, &key.1)
            && !tables
                .namespace_transaction_receipts
                .contains_key(&request.transaction_id)
            && tables
                .intent_record(&second.object_id, &second.intent_id)
                .is_none()
            && !tables.intent_receipt_retention.operation_history_expired(
                &second.object_id,
                &key.0,
                &second.intent_id,
                crate::intent::stable_operation_order_token(&key.1).as_deref(),
            )
            && tables.prepared_operation_reservations(next).is_empty()
    }

    fn held_overwrite<'a>(
        &self,
        payload: &'a DfsPreparedOperationPayload,
    ) -> Option<(&'a DfsWriteIntentRecord, &'a DfsNamespaceRequestCompletion)> {
        let transaction = &payload.transaction;
        let [target] = transaction.objects.as_slice() else {
            return None;
        };
        let [path] = payload.expected_path_occupants.as_slice() else {
            return None;
        };
        let intent = payload.prepared_intent.as_ref()?;
        let completion = payload.completed_request_completion.as_ref()?;
        let base = self.tables.objects.get(&target.object_id)?;
        (payload.expected_journal_sequence.is_none()
            && payload.journal_operation_id.is_none()
            && payload.metadata_effects.is_empty()
            && payload.completed_request.is_none()
            && payload.expected_object_versions.len() == 1
            && transaction.versions.len() == 1
            && transaction.advisory_lock_states.is_empty()
            && transaction.extension_expectations.is_empty()
            && transaction.file_version_pins.is_none()
            && transaction.content_reference_identity.is_none()
            && transaction.contribution_digest.is_none()
            && matches!(intent.publication, crate::DfsWritePublication::Current)
            && !intent.touch_parent_on_create
            && intent.create_predecessor_object_id.is_none()
            && intent.object_metadata.as_ref() == Some(base)
            && intent.base_version.as_ref() == Some(&base.version)
            && base.version != target.version
            && base.file_system_id == payload.file_system_id
            && base.path == target.path
            && path.path == normalize_path(&target.path)
            && path.expected_object_id.as_ref() == Some(&target.object_id)
            && base.kind == DfsObjectKind::File
            && target.kind == DfsObjectKind::File
            && base.content_hash.is_some()
            && base.namespace_link_count.unwrap_or(1) == 1
            && target.policy == sinomo_core::DfsObjectPolicy::ReplicatedEventual
            && completion.file_system_id == payload.file_system_id
            && completion.authority_shard_id == payload.shard_id
            && completion.transaction_id == transaction.transaction_id
            && target.version
                == crate::intent::stable_write_target_version(
                    &completion.requester_node_id,
                    &target.object_id,
                    &completion.request_id,
                )
            && crate::posix::owner_write::proves_completion(payload, completion))
        .then_some((intent, completion))
    }

    /// Use the slot after the provisional commit without advancing the
    /// writer. The caller preapplies the checked table operation in that order.
    pub(super) fn plan_inline_successor(
        &self,
        mut payload: DfsPreparedOperationPayload,
        private: bool,
    ) -> Result<(DfsMetadataJournalFrame<'static>, DfsMetadataTableOp)> {
        payload.normalize();
        let sequence = self.next_sequence + 1;
        let record = self.fresh_prepare_record(payload, sequence, None)?;
        let mut frame = DfsMetadataJournalFrame::local(
            &self.shard_id,
            sequence,
            DfsMetadataMutation::PrepareOperationV7 {
                file_system_id: record.file_system_id.clone(),
                operation_id: record.operation_id.clone(),
                record: Box::new(record.clone()),
            },
        )?;
        frame.private_projection = private;
        Ok((
            frame,
            DfsMetadataTableOp::PutPreparedOperationV7 {
                record: Box::new(record),
            },
        ))
    }
}

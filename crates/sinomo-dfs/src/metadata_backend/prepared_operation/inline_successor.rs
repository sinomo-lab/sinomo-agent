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
        tracing::trace!(target: "sinomo.perf", inline_append = "Writer",
            successor_state = if current.digest.prepare_sequence == self.next_sequence {
                "new_prepare"
            } else if current.digest.prepare_sequence == self.materialized_through_sequence {
                "tail_prepare"
            } else {
                "non_tail_prepare"
            }, "inline successor writer check");
        if slot == u64::MAX
            || journal_segment_id(self.next_sequence) != journal_segment_id(slot)
            || self.materialized_through_sequence.checked_add(1) != Some(self.next_sequence)
            || current.digest.prepare_sequence > self.next_sequence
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
        let Some((first, original)) = self
            .held_overwrite(&current.payload)
            .or_else(|| self.held_create(&current.payload, None))
        else {
            return false;
        };
        let predecessor = (current.digest.prepare_sequence == self.materialized_through_sequence
            && first.touch_parent_on_create)
            .then_some(&*current.payload);
        let Some((second, request)) = self
            .held_overwrite(next)
            .or_else(|| self.held_create(next, predecessor))
        else {
            return false;
        };
        // A commit already owns the exact live prepare and its row reservations.
        // An independent append can advance the tail without touching either
        // overwrite. Both still match their live base and path above, and the
        // projector checks the new prepare again against the post-commit rows.
        // Keep the adjacent-slot rule for creates, which also change a parent.
        if current.digest.prepare_sequence < self.materialized_through_sequence
            && (first.touch_parent_on_create || second.touch_parent_on_create)
        {
            return false;
        }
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
            && tables
                .prepared_operation_reservations(next)
                .iter()
                .all(|reservation| {
                    predecessor.is_some()
                        && second.touch_parent_on_create
                        && reservation.digest == current.digest
                })
    }

    fn held_create<'a>(
        &self,
        payload: &'a DfsPreparedOperationPayload,
        predecessor: Option<&DfsPreparedOperationPayload>,
    ) -> Option<(&'a DfsWriteIntentRecord, &'a DfsNamespaceRequestCompletion)> {
        let intent = payload.prepared_intent.as_ref()?;
        let result = payload.completed_request_completion.as_ref()?;
        let target = payload
            .transaction
            .objects
            .iter()
            .find(|row| row.object_id == intent.object_id)?;
        let parent = payload
            .transaction
            .objects
            .iter()
            .find(|row| row.kind == DfsObjectKind::Directory)?;
        let old = self.tables.objects.get(&parent.object_id)?;
        let expected = predecessor
            .and_then(|before| {
                before
                    .transaction
                    .objects
                    .iter()
                    .find(|row| row.object_id == parent.object_id)
            })
            .unwrap_or(old);
        let mut touched = expected.clone();
        touched.version = parent.version.clone();
        touched.modified_at_unix_nanos = parent.modified_at_unix_nanos;
        touched.changed_at_unix_nanos = parent.changed_at_unix_nanos;
        touched.last_modified_by_event_id = parent.last_modified_by_event_id.clone();
        (intent.touch_parent_on_create
            && intent.base_version.is_none()
            && intent.create_predecessor_object_id.is_none()
            && matches!(intent.publication, crate::DfsWritePublication::Current)
            && target.kind == DfsObjectKind::File
            && target.policy == sinomo_core::DfsObjectPolicy::ReplicatedEventual
            && target.namespace_link_count == Some(1)
            && target
                .path
                .rsplit_once('/')
                .is_some_and(|(dir, _)| dir == parent.path.trim_end_matches('/'))
            && old.kind == DfsObjectKind::Directory
            && touched == *parent
            && parent.version != expected.version
            && parent.modified_at_unix_nanos > expected.modified_at_unix_nanos
            && parent.changed_at_unix_nanos > expected.changed_at_unix_nanos
            && payload.expected_journal_sequence.is_none()
            && payload.journal_operation_id.is_none()
            && payload.metadata_effects.is_empty()
            && payload.completed_request.is_none()
            && payload.transaction.objects.len() == 2
            && payload.transaction.versions.len() == 2
            && payload.transaction.file_version_pins.is_none()
            && payload.transaction.advisory_lock_states.is_empty()
            && payload.transaction.extension_expectations.is_empty()
            && payload.transaction.content_reference_identity.is_none()
            && payload.transaction.contribution_digest.is_none()
            && payload.expected_object_versions.len() == 2
            && payload.expected_path_occupants.len() == 2
            && result.file_system_id == payload.file_system_id
            && result.authority_shard_id == payload.shard_id
            && result.transaction_id == payload.transaction.transaction_id
            && payload.expected_path_occupants.iter().any(|e| {
                e.path == normalize_path(&parent.path)
                    && e.expected_object_id.as_ref() == Some(&parent.object_id)
            })
            && payload.expected_object_versions.iter().any(|e| {
                e.object_id == parent.object_id
                    && e.expected_version.as_ref() == Some(&expected.version)
            })
            && payload
                .expected_object_versions
                .iter()
                .any(|e| e.object_id == target.object_id && e.expected_version.is_none())
            && payload
                .expected_path_occupants
                .iter()
                .any(|e| e.path == normalize_path(&target.path) && e.expected_object_id.is_none())
            && target.object_id
                == crate::intent::stable_create_object_id(
                    &result.requester_node_id,
                    &target.path,
                    &result.request_id,
                )
            && target.version
                == crate::intent::stable_write_target_version(
                    &result.requester_node_id,
                    &target.object_id,
                    &result.request_id,
                )
            && crate::posix::owner_write::proves_completion(payload, result))
        .then_some((intent, result))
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

    /// Use the slot after the provisional first frame without advancing the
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

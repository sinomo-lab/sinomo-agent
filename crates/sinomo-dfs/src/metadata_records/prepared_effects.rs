use super::*;

/// Current typed row effects sealed before publication. No journal writer or
/// alternate prepare/commit family is encoded by an effect.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(tag = "type", rename_all = "kebab-case", deny_unknown_fields)]
pub enum DfsPreparedMetadataEffect {
    PutFileSystem {
        file_system: DfsFileSystem,
    },
    PutObject {
        object: DfsObjectMetadata,
    },
    PutVersion {
        version: DfsObjectVersionRecord,
    },
    RemoveVersion {
        object_id: DfsObjectId,
        version: DfsVersion,
    },
    PutVersionPin {
        pin: DfsMetadataVersionPinRecord,
    },
    RemoveVersionPin {
        object_id: DfsObjectId,
        version: DfsVersion,
        pin_id: String,
    },
    ReconcileCrossShardPinTransfer {
        versions: Vec<DfsObjectVersionRecord>,
        transfer: DfsCrossShardPinTransferRecord,
    },
    RemoveCrossShardPinTransfer {
        object_id: DfsObjectId,
        transfer_id: String,
    },
    FinalizeCrossShardSourceEviction {
        tombstone: DfsObjectMetadata,
        removed_pins: Vec<DfsMetadataVersionPinRecord>,
        removed_pin_transfers: Vec<DfsCrossShardPinTransferRecord>,
    },
    PutReceipt {
        receipt: DfsReplicaReceiptRecord,
    },
    RemoveReceipt {
        object_id: DfsObjectId,
        version: DfsVersion,
        replica_node_id: NodeId,
    },
    WithdrawReceipt {
        withdrawal: DfsReplicaReceiptWithdrawalRecord,
    },
    PutIntent {
        intent: DfsWriteIntentRecord,
    },
    RemoveRetainedRepairOwner {
        object_id: DfsObjectId,
        intent_id: String,
    },
    PutIntentReceipt {
        receipt: DfsWriteIntentReceipt,
    },
    RemoveIntentReceipt {
        object_id: DfsObjectId,
        intent_id: String,
        retention: DfsWriteIntentReceiptRetentionState,
    },
    MergeIntentReceiptRetention {
        retention: DfsWriteIntentReceiptRetentionState,
    },
    PutAdvisoryLockState {
        state: DfsAdvisoryLockStateRecord,
    },
    MergeContentReferenceOutcomeRetention {
        object_id: DfsObjectId,
        retention: DfsContentReferenceOutcomeRetention,
    },
    PutNamespaceTransactionReceipt {
        receipt: DfsNamespaceTransactionReceipt,
    },
    RemoveNamespaceTransactionReceipt {
        transaction_id: String,
        retention: DfsNamespaceReceiptRetentionState,
    },
    PutNamespaceJob {
        job: DfsNamespaceJobRecord,
    },
    PutNamespaceJobReceipt {
        receipt: DfsNamespaceJobReceipt,
    },
    RemoveNamespaceJobReceipt {
        job_id: String,
        retention: DfsNamespaceReceiptRetentionState,
    },
    PutNamespaceRequest {
        request: Box<DfsNamespaceRequestRecord>,
    },
    PutNamespaceRequestReceipt {
        receipt: Box<DfsNamespaceRequestReceipt>,
    },
    RemoveNamespaceRequestReceipt {
        requester_node_id: NodeId,
        request_id: String,
        retention: DfsNamespaceReceiptRetentionState,
    },
    RemovePreparedOperation {
        digest: DfsPreparedOperationDigest,
    },
    ResolvePreparedOperation {
        digest: DfsPreparedOperationDigest,
        status: DfsPreparedOperationStatus,
    },
}
/// The receipt `effects` record when they record nothing else: one replica
/// receipt and, at most, that receipt's object row at the receipt's version
/// with the replica among its locations. `None` for every other set of
/// effects.
pub(crate) fn sole_receipt_effect(
    effects: &[DfsPreparedMetadataEffect],
) -> Option<&DfsReplicaReceiptRecord> {
    match effects {
        [DfsPreparedMetadataEffect::PutReceipt { receipt }] => Some(receipt),
        [
            DfsPreparedMetadataEffect::PutReceipt { receipt },
            DfsPreparedMetadataEffect::PutObject { object },
        ] if object.file_system_id == receipt.receipt.file_system_id
            && object.object_id == receipt.receipt.object_id
            && object.version == receipt.receipt.committed_version
            && object.kind != DfsObjectKind::Tombstone
            && receipt
                .content_hash
                .as_deref()
                .is_some_and(|hash| object.content_hash.as_deref() == Some(hash))
            && object.current_locations.contains(&receipt.replica_node_id) =>
        {
            Some(receipt)
        }
        _ => None,
    }
}

/// Why a prepared change is not a receipt that its shard primary may record
/// without the acknowledgement of its write set, given the rows it is applied
/// to: the version the receipt names and the current row of its object.
///
/// Such a change states a fact its holder already made durable. It adds one
/// receipt for content the shard already records for that version and, at
/// most, that holder to the locations of the unchanged current object row.
/// Losing it leaves the holder a missing replica; it removes no copy and
/// changes no visible version. Every other change keeps the commit rule of
/// its shard.
pub(crate) fn receipt_recorded_alone_refusal(
    payload: &DfsPreparedOperationPayload,
    version: Option<&DfsObjectVersionRecord>,
    current_object: Option<&DfsObjectMetadata>,
) -> Option<&'static str> {
    let transaction = &payload.transaction;
    if !transaction.objects.is_empty()
        || !transaction.versions.is_empty()
        || !transaction.advisory_lock_states.is_empty()
        || !transaction.extension_expectations.is_empty()
        || transaction.content_reference_identity.is_some()
        || transaction.contribution_digest.is_some()
        || transaction.file_version_pins.is_some()
        || !payload.content_receipts.is_empty()
        || !payload.required_replica_node_ids.is_empty()
        || payload.prepared_intent.is_some()
        || payload.terminal_intent.is_some()
        || payload.completed_request.is_some()
        || payload.completed_request_completion.is_some()
    {
        return Some("the change publishes more than a content receipt");
    }
    let Some(receipt) = sole_receipt_effect(&payload.metadata_effects) else {
        return Some("the change publishes more than a content receipt");
    };
    if crate::single_round::receipt_is_planned(receipt) {
        return Some("a planned holder has not confirmed this receipt");
    }
    if receipt.receipt.file_system_id != payload.file_system_id {
        return Some("the receipt names another filesystem");
    }
    let Some(version) = version else {
        return Some("the shard records no such version");
    };
    if receipt.content_hash.is_none()
        || version.content_hash != receipt.content_hash
        || version.file_system_id != receipt.receipt.file_system_id
        || version.object_id != receipt.receipt.object_id
        || version.version != receipt.receipt.committed_version
    {
        return Some("the receipt names content the shard does not record for that version");
    }
    if let [_, DfsPreparedMetadataEffect::PutObject { object }] =
        payload.metadata_effects.as_slice()
    {
        let Some(current) = current_object else {
            return Some("the receipt's object has no current row");
        };
        let mut expected = current.clone();
        if !expected
            .current_locations
            .contains(&receipt.replica_node_id)
        {
            expected
                .current_locations
                .push(receipt.replica_node_id.clone());
        }
        if expected != *object {
            return Some("the receipt changes more of its object than the holder's location");
        }
    }
    None
}

impl DfsPreparedMetadataEffect {
    pub(crate) fn into_table_op(self) -> DfsMetadataTableOp {
        match self {
            Self::PutFileSystem { file_system } => {
                DfsMetadataTableOp::PutFileSystem { file_system }
            }
            Self::PutObject { object } => DfsMetadataTableOp::PutObject { object },
            Self::PutVersion { version } => DfsMetadataTableOp::PutVersion { version },
            Self::RemoveVersion { object_id, version } => {
                DfsMetadataTableOp::RemoveVersion { object_id, version }
            }
            Self::PutVersionPin { pin } => DfsMetadataTableOp::PutVersionPin { pin },
            Self::RemoveVersionPin {
                object_id,
                version,
                pin_id,
            } => DfsMetadataTableOp::RemoveVersionPin {
                object_id,
                version,
                pin_id,
            },
            Self::ReconcileCrossShardPinTransfer { versions, transfer } => {
                DfsMetadataTableOp::ReconcileCrossShardPinTransfer { versions, transfer }
            }
            Self::RemoveCrossShardPinTransfer {
                object_id,
                transfer_id,
            } => DfsMetadataTableOp::RemoveCrossShardPinTransfer {
                object_id,
                transfer_id,
            },
            Self::FinalizeCrossShardSourceEviction {
                tombstone,
                removed_pins,
                removed_pin_transfers,
            } => DfsMetadataTableOp::FinalizeCrossShardSourceEviction {
                tombstone,
                removed_pins,
                removed_pin_transfers,
            },
            Self::PutReceipt { receipt } => DfsMetadataTableOp::PutReceipt { receipt },
            Self::RemoveReceipt {
                object_id,
                version,
                replica_node_id,
            } => DfsMetadataTableOp::RemoveReceipt {
                object_id,
                version,
                replica_node_id,
            },
            Self::WithdrawReceipt { withdrawal } => {
                DfsMetadataTableOp::WithdrawReceipt { withdrawal }
            }
            Self::PutIntent { intent } => DfsMetadataTableOp::PutIntent { intent },
            Self::RemoveRetainedRepairOwner {
                object_id,
                intent_id,
            } => DfsMetadataTableOp::RemoveRetainedRepairOwner {
                object_id,
                intent_id,
            },
            Self::PutIntentReceipt { receipt } => DfsMetadataTableOp::PutIntentReceipt { receipt },
            Self::RemoveIntentReceipt {
                object_id,
                intent_id,
                retention,
            } => DfsMetadataTableOp::RemoveIntentReceipt {
                object_id,
                intent_id,
                retention,
            },
            Self::MergeIntentReceiptRetention { retention } => {
                DfsMetadataTableOp::MergeIntentReceiptRetention { retention }
            }
            Self::PutAdvisoryLockState { state } => {
                DfsMetadataTableOp::PutAdvisoryLockState { state }
            }
            Self::MergeContentReferenceOutcomeRetention {
                object_id,
                retention,
            } => DfsMetadataTableOp::MergeContentReferenceOutcomeRetention {
                object_id,
                retention,
            },
            Self::PutNamespaceTransactionReceipt { receipt } => {
                DfsMetadataTableOp::PutNamespaceTransactionReceipt { receipt }
            }
            Self::RemoveNamespaceTransactionReceipt {
                transaction_id,
                retention,
            } => DfsMetadataTableOp::RemoveNamespaceTransactionReceipt {
                transaction_id,
                retention,
            },
            Self::PutNamespaceJob { job } => DfsMetadataTableOp::PutNamespaceJob { job },
            Self::PutNamespaceJobReceipt { receipt } => {
                DfsMetadataTableOp::PutNamespaceJobReceipt { receipt }
            }
            Self::RemoveNamespaceJobReceipt { job_id, retention } => {
                DfsMetadataTableOp::RemoveNamespaceJobReceipt { job_id, retention }
            }
            Self::PutNamespaceRequest { request } => {
                DfsMetadataTableOp::PutNamespaceRequest { request }
            }
            Self::PutNamespaceRequestReceipt { receipt } => {
                DfsMetadataTableOp::PutNamespaceRequestReceipt { receipt }
            }
            Self::RemoveNamespaceRequestReceipt {
                requester_node_id,
                request_id,
                retention,
            } => DfsMetadataTableOp::RemoveNamespaceRequestReceipt {
                requester_node_id,
                request_id,
                retention,
            },
            Self::RemovePreparedOperation { digest } => {
                DfsMetadataTableOp::RemovePreparedOperation { digest }
            }
            Self::ResolvePreparedOperation { digest, status } => {
                DfsMetadataTableOp::ResolvePreparedOperation { digest, status }
            }
        }
    }
}

impl DfsPreparedMetadataEffect {
    pub fn affected_object_ids(&self) -> std::collections::BTreeSet<DfsObjectId> {
        let mut ids = std::collections::BTreeSet::new();
        match self {
            Self::PutObject { object } => {
                ids.insert(object.object_id.clone());
            }
            Self::PutVersion { version } => {
                ids.insert(version.object_id.clone());
            }
            Self::PutVersionPin { pin } => {
                ids.insert(pin.object_id.clone());
            }
            Self::PutReceipt { receipt } => {
                ids.insert(receipt.receipt.object_id.clone());
            }
            Self::WithdrawReceipt { withdrawal } => {
                ids.insert(withdrawal.object_id.clone());
            }
            Self::PutIntent { intent } => {
                ids.insert(intent.object_id.clone());
            }
            Self::PutIntentReceipt { receipt } => {
                ids.insert(receipt.object_id.clone());
            }
            Self::PutAdvisoryLockState { state } => {
                ids.insert(state.object_id.clone());
            }
            Self::MergeContentReferenceOutcomeRetention { object_id, .. }
            | Self::RemoveVersion { object_id, .. }
            | Self::RemoveVersionPin { object_id, .. }
            | Self::RemoveCrossShardPinTransfer { object_id, .. }
            | Self::RemoveReceipt { object_id, .. }
            | Self::RemoveRetainedRepairOwner { object_id, .. }
            | Self::RemoveIntentReceipt { object_id, .. } => {
                ids.insert(object_id.clone());
            }
            Self::FinalizeCrossShardSourceEviction { tombstone, .. } => {
                ids.insert(tombstone.object_id.clone());
            }
            Self::ReconcileCrossShardPinTransfer { versions, .. } => {
                ids.extend(versions.iter().map(|version| version.object_id.clone()))
            }
            _ => {}
        }
        ids
    }
    pub fn namespace_jobs(&self) -> Option<&DfsNamespaceJobRecord> {
        match self {
            Self::PutNamespaceJob { job } => Some(job),
            _ => None,
        }
    }
}

#[cfg(test)]
mod recorded_alone_tests {
    use super::*;
    use sinomo_core::events::EventId;
    use sinomo_core::{DfsObjectPolicy, DfsWriteReceipt};

    fn node(name: &str) -> NodeId {
        NodeId::from_legacy_named(name).unwrap()
    }

    fn object() -> DfsObjectMetadata {
        DfsObjectMetadata {
            object_id: DfsObjectId::from_legacy_named("obj_recorded_alone").unwrap(),
            file_system_id: DfsFileSystemId::from_legacy_named("fs_recorded_alone").unwrap(),
            path: "/recorded/alone.bin".into(),
            namespace_link_count: (DfsObjectKind::File).initial_namespace_link_count(),
            kind: DfsObjectKind::File,
            tombstone_provenance: None,
            owner_node_id: node("node_recorded_alone_owner"),
            current_locations: vec![node("node_recorded_alone_owner")],
            content_hash: Some("hash-a".into()),
            content_size_bytes: Some(7),
            link_target_object_id: None,
            mode: 0o644,
            uid: 0,
            gid: 0,
            accessed_at_unix_nanos: 0,
            modified_at_unix_nanos: 0,
            created_at_unix_nanos: 0,
            changed_at_unix_nanos: 0,
            version: DfsVersion::from_legacy_named("version_recorded_alone").unwrap(),
            policy: DfsObjectPolicy::ReplicatedEventual,
            created_by_event_id: None,
            last_modified_by_event_id: None,
        }
    }

    fn version_row(object: &DfsObjectMetadata) -> DfsObjectVersionRecord {
        DfsObjectVersionRecord {
            content_durability: None,
            retention: Default::default(),
            module_metadata: Default::default(),
            file_system_id: object.file_system_id.clone(),
            object_id: object.object_id.clone(),
            version: object.version.clone(),
            content_hash: object.content_hash.clone(),
            size_bytes: object.content_size_bytes,
            locations: object.current_locations.clone(),
            created_by_event_id: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
            visible: true,
        }
    }

    fn receipt(object: &DfsObjectMetadata, hash: &str) -> DfsReplicaReceiptRecord {
        DfsReplicaReceiptRecord {
            receipt: DfsWriteReceipt {
                file_system_id: object.file_system_id.clone(),
                object_id: object.object_id.clone(),
                committed_version: object.version.clone(),
                owner_node_id: object.owner_node_id.clone(),
                event_id: EventId::from_legacy_named("evt_recorded_alone").unwrap(),
            },
            replica_node_id: node("node_recorded_alone_replica"),
            content_hash: Some(hash.into()),
            received_at: time::OffsetDateTime::UNIX_EPOCH,
            generation: 0,
        }
    }

    fn payload(
        object: &DfsObjectMetadata,
        effects: Vec<DfsPreparedMetadataEffect>,
    ) -> DfsPreparedOperationPayload {
        DfsPreparedOperationPayload::for_metadata_effects(
            DfsPreparedOperationScope {
                file_system_id: object.file_system_id.clone(),
                shard_id: DfsMetadataShardId::new("root"),
                owner_epoch: 3,
                operation_id: "metadata:recorded-alone".into(),
            },
            vec![DfsNamespaceObjectVersionExpectation {
                object_id: object.object_id.clone(),
                expected_version: Some(object.version.clone()),
            }],
            Vec::new(),
            effects,
            time::OffsetDateTime::UNIX_EPOCH,
        )
        .unwrap()
    }

    fn located(object: &DfsObjectMetadata) -> DfsObjectMetadata {
        let mut located = object.clone();
        located
            .current_locations
            .push(node("node_recorded_alone_replica"));
        located
    }

    /// One receipt for content the shard records for that version, with at
    /// most its holder added to the unchanged object row, is the only change
    /// a primary records without its write set.
    #[test]
    fn only_a_receipt_and_its_location_are_recorded_alone() {
        let object = object();
        let version = version_row(&object);
        let put = |hash: &str| DfsPreparedMetadataEffect::PutReceipt {
            receipt: receipt(&object, hash),
        };
        let refusal = |effects: Vec<DfsPreparedMetadataEffect>,
                       version: Option<&DfsObjectVersionRecord>,
                       current: Option<&DfsObjectMetadata>| {
            receipt_recorded_alone_refusal(&payload(&object, effects), version, current)
        };
        assert_eq!(
            refusal(vec![put("hash-a")], Some(&version), Some(&object)),
            None
        );
        assert_eq!(
            refusal(
                vec![
                    put("hash-a"),
                    DfsPreparedMetadataEffect::PutObject {
                        object: located(&object)
                    }
                ],
                Some(&version),
                Some(&object),
            ),
            None
        );
        // The holder is already a location of the row.
        assert_eq!(
            refusal(
                vec![
                    put("hash-a"),
                    DfsPreparedMetadataEffect::PutObject {
                        object: located(&object)
                    }
                ],
                Some(&version),
                Some(&located(&object)),
            ),
            None
        );
        assert!(refusal(vec![put("hash-a")], None, Some(&object)).is_some());
        assert!(
            refusal(vec![put("hash-b")], Some(&version), Some(&object)).is_some(),
            "a receipt for content the version does not record"
        );
        let mut changed = located(&object);
        changed.mode = 0o600;
        assert!(
            refusal(
                vec![
                    put("hash-a"),
                    DfsPreparedMetadataEffect::PutObject { object: changed }
                ],
                Some(&version),
                Some(&object),
            )
            .is_some(),
            "an object row that changes more than the holder's location"
        );
        let mut dropped = located(&object);
        dropped.current_locations.remove(0);
        assert!(
            refusal(
                vec![
                    put("hash-a"),
                    DfsPreparedMetadataEffect::PutObject { object: dropped }
                ],
                Some(&version),
                Some(&object),
            )
            .is_some(),
            "an object row that drops another location"
        );
        assert!(
            refusal(
                vec![
                    put("hash-a"),
                    DfsPreparedMetadataEffect::PutObject {
                        object: located(&object)
                    }
                ],
                Some(&version),
                None,
            )
            .is_some()
        );
        assert!(
            refusal(
                vec![
                    put("hash-a"),
                    DfsPreparedMetadataEffect::RemoveReceipt {
                        object_id: object.object_id.clone(),
                        version: object.version.clone(),
                        replica_node_id: object.owner_node_id.clone(),
                    }
                ],
                Some(&version),
                Some(&object),
            )
            .is_some(),
            "a change that also removes a copy keeps the commit rule"
        );
        assert!(
            refusal(
                vec![DfsPreparedMetadataEffect::PutVersion {
                    version: version.clone()
                }],
                Some(&version),
                Some(&object),
            )
            .is_some()
        );
    }
}

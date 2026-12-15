//! Routed namespace request and response lifecycle.
//!
//! This module owns metadata-primary namespace routing: serving routed
//! namespace commands, collecting response journal batches, applying synced
//! path objects on requesters, and settling pending namespace operations. The
//! generic data-plane dispatcher remains in `service_protocol`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use sinomo_core::node::NodeId;

use crate::protocol::{DFS_NAMESPACE_INLINE_CONTENT_MAX_BYTES, DfsNamespaceLookupRangeRequest};
use crate::service_record_follow::DfsFollowedNamespaceRoute;
use crate::*;
use crate::{posix_model, posix_path};

fn namespace_change_poll_shard_from_snapshot(
    file_system_id: &DfsFileSystemId,
    request: &DfsNamespaceChangePollRequest,
    shards: &[DfsMetadataShardConfig],
) -> Result<DfsMetadataShardConfig, DfsError> {
    if request.cursor.file_system_id != *file_system_id {
        return Err(DfsError::Distributed {
            message: format!(
                "namespace change cursor filesystem {} does not match request filesystem {file_system_id}",
                request.cursor.file_system_id
            ),
        });
    }
    crate::dfs_namespace_change_shards_for_subtree(file_system_id, &request.root_path, shards)?
        .into_iter()
        .find(|shard| shard.shard_id == request.cursor.shard_id.0)
        .ok_or_else(|| DfsError::Distributed {
            message: format!(
                "namespace change cursor shard {} is not assigned to subtree {} in the current topology",
                request.cursor.shard_id.0, request.root_path
            ),
        })
}

const NAMESPACE_LOOKUP_REDIRECT_WITHOUT_NEWER_RECORD: &str =
    "routed namespace lookup was refused for its authority and no newer shard record followed";

/// A lookup its target refused, naming another primary, while this
/// requester's projection showed no newer record within the lookup's budget.
fn namespace_lookup_redirect_without_newer_record() -> DfsError {
    DfsError::Distributed {
        message: NAMESPACE_LOOKUP_REDIRECT_WITHOUT_NEWER_RECORD.to_string(),
    }
}

pub(crate) fn is_namespace_lookup_redirect_without_newer_record(error: &DfsError) -> bool {
    matches!(
        error,
        DfsError::Distributed { message }
            if message == NAMESPACE_LOOKUP_REDIRECT_WITHOUT_NEWER_RECORD
    )
}

pub(crate) fn dfs_error_from_posix_namespace_sync(error: posix_model::DfsPosixError) -> DfsError {
    match error {
        posix_model::DfsPosixError::Dfs(error) => error,
        other => DfsError::Distributed {
            message: other.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durable_namespace_prepare_keeps_ambiguous_failure_pending() {
        let error = posix_model::DfsPosixError::Dfs(DfsError::Distributed {
            message: "downstream operation failed after durable prepare".to_string(),
        });

        assert!(
            !namespace_execution_must_remain_pending(&error, false, false),
            "an ordinary deterministic distributed rejection remains terminal"
        );
        assert!(
            namespace_execution_must_remain_pending(&error, true, false),
            "once a hidden request-owned prepare is durable, recovery—not a contradictory rejection—owns the terminal result"
        );
        assert!(
            namespace_execution_must_remain_pending(&error, false, true),
            "once a request-owned namespace job is durable, its recovery owns the terminal result"
        );
    }

    #[test]
    fn stable_mkdir_replays_durable_result_after_service_restart() {
        let node = crate::test_runtime::DfsTestRuntime::ordered_node_ids("native-stable-mkdir", 1)
            .remove(0);
        let mut runtime =
            crate::test_runtime::DfsTestRuntime::new("native-stable-mkdir", node.clone()).unwrap();
        runtime.start_nodes().unwrap();
        let mut service = runtime.client(&node).unwrap();
        let first = service
            .posix_mkdir_with_create_attrs_and_operation_id(
                "/services/cloud-directory",
                DfsPosixCreateAttrs::new(0o750, 1000, 1000),
                "cloud-create-directory-17",
            )
            .unwrap();
        drop(service);
        runtime.stop_node(&node).unwrap();
        runtime.reopen_node(node.clone()).unwrap();
        let mut service = runtime.client(&node).unwrap();
        let replay = service
            .posix_mkdir_with_create_attrs_and_operation_id(
                "/services/cloud-directory",
                DfsPosixCreateAttrs::new(0o750, 1000, 1000),
                "cloud-create-directory-17",
            )
            .unwrap();
        assert_eq!(replay.object_id, first.object_id);
        assert_eq!(replay.version, first.version);
        assert!(matches!(
            service.posix_mkdir_with_create_attrs_and_operation_id(
                "/services/cloud-directory",
                DfsPosixCreateAttrs::new(0o700, 1000, 1000),
                "cloud-create-directory-17"
            ),
            Err(DfsPosixError::Conflict { .. })
        ));
        drop(service);
        runtime.close().unwrap();
    }

    #[test]
    fn local_eventual_batch_response_does_not_pin_metadata_for_empty_sync_payload() {
        let operation = DfsNamespaceOperation::CommitLocalEventualBatch {
            transaction: DfsNamespaceTransaction {
                content_reference_identity: None,
                extension_expectations: Vec::new(),
                contribution_digest: None,
                file_version_pins: None,
                transaction_id: "visible-batch-response-sync".to_string(),
                file_system_id: sifs_file_system_id(),
                objects: Vec::new(),
                versions: Vec::new(),
                advisory_lock_states: Vec::new(),
                created_at: time::OffsetDateTime::UNIX_EPOCH,
            },
            writes: Vec::new(),
        };

        assert!(
            !namespace_operation_returns_synced_response_objects(&operation),
            "a routed bulk commit returns no path objects and must not refresh every metadata shard"
        );
        assert!(!namespace_request_returns_synced_response_objects(
            false,
            &DfsNamespaceOperation::MkdirAll {
                path: "/services/no-local-replay".to_string(),
            },
        ));
        assert!(namespace_request_returns_synced_response_objects(
            false,
            &DfsNamespaceOperation::LookupPath {
                path: "/services/lookup.txt".to_string(),
                inline_range: None,
            },
        ));
        assert!(namespace_request_returns_synced_response_objects(
            true,
            &DfsNamespaceOperation::MkdirAll {
                path: "/services/read-own-write".to_string(),
            },
        ));
        assert!(namespace_result_was_fused_into_committed_prepare(
            true,
            &DfsNamespaceResult::Applied,
        ));
    }

    #[test]
    fn lookup_paths_pins_one_consistent_metadata_snapshot() {
        let node = crate::test_runtime::DfsTestRuntime::ordered_node_ids("native-pinned-lookup", 1)
            .remove(0);
        let mut runtime =
            crate::test_runtime::DfsTestRuntime::new("native-pinned-lookup", node.clone()).unwrap();
        runtime.start_nodes().unwrap();
        let mut service = runtime.client(&node).unwrap();
        let mut paths = Vec::new();
        for index in 0..128 {
            // Delegated writes resolve through Main; seal each bounded RPC
            // observation window so close still verifies complete coverage.
            if index % 16 == 0 {
                runtime.checkpoint_rpc_observation_window().unwrap();
            }
            let path = format!("/services/pinned-{index:03}.txt");
            service
                .posix_write_file(
                    &path,
                    b"actual bytes",
                    crate::DfsWriteOptions::replicated_eventual(vec![node.clone()]),
                )
                .unwrap();
            paths.push(path);
        }
        drop(service);
        // The shard authority answers the lookup from its own store.
        let mut service = runtime.metadata_primary_service("/services").unwrap();
        crate::metadata_read_snapshot::reset_metadata_durable_table_probes();
        let objects = service
            .synced_namespace_objects_for_operation(
                &sifs_file_system_id(),
                &DfsNamespaceOperation::LookupPaths { paths },
            )
            .unwrap();
        assert_eq!(objects.len(), 128);
        assert!(
            crate::metadata_read_snapshot::metadata_durable_table_probes() <= 1,
            "one request retains one actual durable generation"
        );
        drop(service);
        runtime.close().unwrap();
    }
}

/// Stamps that name a newer epoch of a shard than the receiver's record:
/// how often a receiver waited on its projection for one, and how often it
/// refused one, by receiving node.
#[cfg(test)]
pub(crate) mod stamp_ahead_test {
    use sinomo_core::node::NodeId;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    static WAITS: Mutex<BTreeMap<NodeId, usize>> = Mutex::new(BTreeMap::new());
    static REFUSALS: Mutex<BTreeMap<NodeId, usize>> = Mutex::new(BTreeMap::new());

    fn note(counts: &Mutex<BTreeMap<NodeId, usize>>, node: &NodeId) {
        *counts
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entry(node.clone())
            .or_default() += 1;
    }

    fn count(counts: &Mutex<BTreeMap<NodeId, usize>>, node: &NodeId) -> usize {
        counts
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(node)
            .copied()
            .unwrap_or_default()
    }

    pub(crate) fn note_wait(node: &NodeId) {
        note(&WAITS, node);
    }

    pub(crate) fn note_refusal(node: &NodeId) {
        note(&REFUSALS, node);
    }

    pub(crate) fn waits(node: &NodeId) -> usize {
        count(&WAITS, node)
    }

    pub(crate) fn refusals(node: &NodeId) -> usize {
        count(&REFUSALS, node)
    }
}

fn namespace_authority_shards_match(
    stamped: &[DfsMetadataShardConfig],
    current: &[DfsMetadataShardConfig],
) -> bool {
    if stamped.len() != current.len() {
        return false;
    }
    let mut matched = vec![false; current.len()];
    for stamped_shard in stamped {
        let Some((index, _)) = current
            .iter()
            .enumerate()
            .find(|(index, current_shard)| !matched[*index] && *current_shard == stamped_shard)
        else {
            return false;
        };
        matched[index] = true;
    }
    true
}

fn metadata_path_is_direct_child_of_posix_dir(directory_path: &str, metadata_path: &str) -> bool {
    let child_path = if metadata_path.is_empty() {
        "/".to_string()
    } else {
        format!("/{metadata_path}")
    };
    if child_path == directory_path {
        return false;
    }
    let prefix = if directory_path == "/" {
        "/".to_string()
    } else {
        format!("{}/", directory_path.trim_end_matches('/'))
    };
    let Some(rest) = child_path.strip_prefix(&prefix) else {
        return false;
    };
    !rest.is_empty() && !rest.contains('/')
}

fn namespace_operation_should_replay_journal_batches(operation: &DfsNamespaceOperation) -> bool {
    !matches!(
        operation,
        DfsNamespaceOperation::WriteFile { .. }
            | DfsNamespaceOperation::MetadataQuery { .. }
            | DfsNamespaceOperation::PollNamespaceChanges { .. }
            | DfsNamespaceOperation::LookupPath { .. }
            | DfsNamespaceOperation::LookupPaths { .. }
            | DfsNamespaceOperation::AdvisoryLock { .. }
            | DfsNamespaceOperation::FileSync { .. }
            | DfsNamespaceOperation::DirectorySync { .. }
            | DfsNamespaceOperation::VerifyObjectFamilyAdoption { .. }
    )
}

fn namespace_operation_returns_synced_response_objects(operation: &DfsNamespaceOperation) -> bool {
    matches!(
        operation,
        DfsNamespaceOperation::LookupPath { .. }
            | DfsNamespaceOperation::LookupPaths { .. }
            | DfsNamespaceOperation::ReconcilePlacement { .. }
            | DfsNamespaceOperation::Mkdir { .. }
            | DfsNamespaceOperation::MkdirWithAttrs { .. }
            | DfsNamespaceOperation::MkdirAtNoLinks { .. }
            | DfsNamespaceOperation::MkdirAtNoLinksWithAttrs(_)
            | DfsNamespaceOperation::MkdirAll { .. }
    )
}

fn namespace_request_returns_synced_response_objects(
    include_metadata_journal_batches: bool,
    operation: &DfsNamespaceOperation,
) -> bool {
    // Lookup and placement use the owner's object result directly. Other
    // mutations request object payloads only for foreground response replay.
    matches!(
        operation,
        DfsNamespaceOperation::LookupPath { .. }
            | DfsNamespaceOperation::LookupPaths { .. }
            | DfsNamespaceOperation::ReconcilePlacement { .. }
    ) || (include_metadata_journal_batches
        && namespace_operation_returns_synced_response_objects(operation))
}

fn namespace_result_was_fused_into_committed_prepare(
    durable_prepare_recorded: bool,
    result: &DfsNamespaceResult,
) -> bool {
    durable_prepare_recorded && matches!(result, DfsNamespaceResult::Applied)
}

fn namespace_operation_requires_fresh_authority(operation: &DfsNamespaceOperation) -> bool {
    matches!(
        operation,
        DfsNamespaceOperation::AdvisoryLock { .. }
            // Abort replay is owned by the original exact durable write intent.
            | DfsNamespaceOperation::AbortPendingWrite { .. }
            // Placement has its own durable job, checked config permit and
            // deterministic per-object/version repair identity. A generic
            // namespace receipt duplicates that owner and turns a remote
            // no-op into a journal write back to its maintenance coordinator.
            | DfsNamespaceOperation::ReconcilePlacement { .. }
            | DfsNamespaceOperation::FileSync { .. }
            | DfsNamespaceOperation::DirectorySync { .. }
            | DfsNamespaceOperation::VerifyObjectFamilyAdoption { .. }
    )
}

/// A phase a namespace job's coordinator sends to another shard's primary.
/// Its request id is the phase id, derived from the job and the phase, so a
/// re-send says the same whichever node coordinates the job. The receiver
/// answers it from state keyed by job and phase, never from a request row.
pub(crate) fn namespace_operation_is_job_phase(operation: &DfsNamespaceOperation) -> bool {
    matches!(
        operation,
        DfsNamespaceOperation::AdoptObjectAtPath { .. }
            | DfsNamespaceOperation::FinalizeObjectFamilyAdoption { .. }
            | DfsNamespaceOperation::VerifyObjectFamilyAdoption { .. }
            | DfsNamespaceOperation::AdoptHardlinkAlias { .. }
            | DfsNamespaceOperation::InstallHardlinkTargetFence { .. }
            | DfsNamespaceOperation::CommitHardlinkTargetFence { .. }
            | DfsNamespaceOperation::ParentCountParticipant { .. }
            | DfsNamespaceOperation::ReleaseDirectoryMoveDestination { .. }
    )
}

/// Whether `result`, a job phase's answer, decides the phase: its effect, or
/// a refusal whose typed cause its job acts on. A rejection with no typed
/// cause is a transport or internal failure, such as a receiver that may
/// already have taken the effect failing after it, or a refusal by a frozen
/// shard or over its coordinator's record; one whose prepare's commit is
/// unknown may still apply. Neither decides the phase: its outcome stays
/// unknown and its job sends the same phase again.
pub(crate) fn job_phase_answer_decides(result: &DfsNamespaceResult) -> bool {
    match result {
        DfsNamespaceResult::Applied => true,
        DfsNamespaceResult::Rejected { posix_error, .. } => !matches!(
            posix_error,
            None | Some(crate::DfsNamespacePosixError::CommitOutcomeUnknown { .. })
        ),
    }
}

pub(crate) fn namespace_operation_uses_durable_request_admission(
    operation: &DfsNamespaceOperation,
) -> bool {
    !namespace_operation_requires_fresh_authority(operation)
        // A job phase is answered from its job's rows and its own recorded
        // prepares; its job is its only driver.
        && !namespace_operation_is_job_phase(operation)
        && !matches!(
            operation,
            DfsNamespaceOperation::MetadataQuery { .. }
                | DfsNamespaceOperation::PollNamespaceChanges { .. }
                | DfsNamespaceOperation::LookupPath { .. }
                | DfsNamespaceOperation::LookupPaths { .. }
                // Progress is already owned by the exact durable job. A new
                // Pending row would reacquire its retained physical writer.
                | DfsNamespaceOperation::ResumeNamespaceJobBounded { .. }
        )
}

/// Operations whose complete mutation is carried by one request-owned
/// namespace prepare can share that prepare's durable table batch instead of
/// forcing a standalone Pending journal write first.
///
/// The transaction planner still verifies that the exact operation is proven
/// complete. Symlink-resolved or otherwise non-proving transactions fall back
/// to a standalone Pending admission before their prepare.
fn namespace_operation_can_fuse_durable_request_admission(
    operation: &DfsNamespaceOperation,
) -> bool {
    matches!(
        operation,
        DfsNamespaceOperation::WriteFile { .. }
            | DfsNamespaceOperation::MkdirAll { .. }
            | DfsNamespaceOperation::CommitLocalEventualBatch { .. }
    )
}

fn namespace_prepare_matches_routed_command(
    prepare: &DfsPreparedOperationPayload,
    requester_node_id: &NodeId,
    command: &DfsNamespaceCommand,
    shard_id: &DfsMetadataShardId,
    command_digest: &str,
) -> bool {
    let expected_operation_id =
        namespace_request_operation_id(requester_node_id, &command.request_id);
    let attachment_matches = prepare.completed_request.as_ref().is_some_and(|request| {
        request.file_system_id == command.file_system_id
            && request.requester_node_id == *requester_node_id
            && request.request_id == command.request_id
            && request.operation_id == expected_operation_id
            && request.authority_shard_id == *shard_id
            && request.command_digest == command_digest
    }) || prepare.completed_request_completion.as_ref().is_some_and(
        |completion| {
            completion.file_system_id == command.file_system_id
                && completion.requester_node_id == *requester_node_id
                && completion.request_id == command.request_id
                && completion.operation_id == expected_operation_id
                && completion.authority_shard_id == *shard_id
                && completion.command_digest == command_digest
        },
    );
    attachment_matches
        && prepare.file_system_id == command.file_system_id
        && prepare.shard_id == *shard_id
}

/// Whether `prepare` is one of this command's own prepares: the prepare that
/// completes it, or a row prepare that admits it under the same command.
fn namespace_prepare_belongs_to_routed_command(
    prepare: &DfsPreparedOperationRecord,
    requester_node_id: &NodeId,
    command: &DfsNamespaceCommand,
    shard_id: &DfsMetadataShardId,
    command_digest: &str,
) -> bool {
    if prepare.completed_request.is_some() || prepare.completed_request_completion.is_some() {
        return namespace_prepare_matches_routed_command(
            &prepare.payload,
            requester_node_id,
            command,
            shard_id,
            command_digest,
        );
    }
    prepare.file_system_id == command.file_system_id
        && prepare.shard_id == *shard_id
        && prepare
            .payload
            .metadata_effects
            .iter()
            .filter_map(|effect| match effect {
                DfsPreparedMetadataEffect::PutNamespaceRequest { request } => Some(request),
                _ => None,
            })
            .filter(|request| {
                request.requester_node_id == *requester_node_id
                    && request.request_id == command.request_id
            })
            .all(|request| {
                request.file_system_id == command.file_system_id
                    && request.authority_shard_id == *shard_id
                    && request.command_digest == command_digest
                    && request.operation_id
                        == namespace_request_operation_id(requester_node_id, &command.request_id)
            })
}

pub(crate) fn namespace_operation_response_retry_safe(operation: &DfsNamespaceOperation) -> bool {
    namespace_operation_uses_durable_request_admission(operation)
        || matches!(
            operation,
            DfsNamespaceOperation::MetadataQuery { .. }
                | DfsNamespaceOperation::PollNamespaceChanges { .. }
                | DfsNamespaceOperation::LookupPath { .. }
                | DfsNamespaceOperation::LookupPaths { .. }
                | DfsNamespaceOperation::AdvisoryLock { .. }
                | DfsNamespaceOperation::FileSync { .. }
                | DfsNamespaceOperation::DirectorySync { .. }
                | DfsNamespaceOperation::FinalizeObjectFamilyAdoption { .. }
                | DfsNamespaceOperation::VerifyObjectFamilyAdoption { .. }
                | DfsNamespaceOperation::ReconcilePlacement { .. }
                | DfsNamespaceOperation::ResumeNamespaceJobBounded { .. }
                // Answered from their job's state, so a repeat is answered
                // as the first delivery was.
                | DfsNamespaceOperation::AdoptObjectAtPath { .. }
                | DfsNamespaceOperation::AdoptHardlinkAlias { .. }
                | DfsNamespaceOperation::InstallHardlinkTargetFence { .. }
                | DfsNamespaceOperation::CommitHardlinkTargetFence { .. }
                | DfsNamespaceOperation::ParentCountParticipant { .. }
                | DfsNamespaceOperation::ReleaseDirectoryMoveDestination { .. }
        )
}

/// Current source custody is fresh authorization context, not retry identity.
/// Every semantic adoption field remains in the stable command digest.
struct NamespaceOperationIdentity<'a>(&'a DfsNamespaceOperation);
impl serde::Serialize for NamespaceOperationIdentity<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let DfsNamespaceOperation::AdoptObjectAtPath {
            object,
            source_path,
            pin_transfer_id,
            versions,
            version_pins,
            version_pin_set_fingerprint,
            receipts,
            intents,
            intent_receipts,
            intent_receipt_retention,
            content_reference_outcomes,
            content_reference_outcome_retention,
            advisory_lock_state,
            ..
        } = self.0
        else {
            return self.0.serialize(serializer);
        };
        #[derive(serde::Serialize)]
        struct Adoption<'a> {
            object: &'a DfsObjectMetadata,
            source_path: &'a String,
            #[serde(skip_serializing_if = "Option::is_none")]
            pin_transfer_id: &'a Option<String>,
            #[serde(skip_serializing_if = "Vec::is_empty")]
            versions: &'a Vec<DfsObjectVersionRecord>,
            #[serde(skip_serializing_if = "Vec::is_empty")]
            version_pins: &'a Vec<DfsMetadataVersionPinRecord>,
            #[serde(skip_serializing_if = "Option::is_none")]
            version_pin_set_fingerprint: &'a Option<String>,
            #[serde(skip_serializing_if = "Vec::is_empty")]
            receipts: &'a Vec<DfsReplicaReceiptRecord>,
            #[serde(skip_serializing_if = "Vec::is_empty")]
            intents: &'a Vec<DfsWriteIntentRecord>,
            #[serde(skip_serializing_if = "Vec::is_empty")]
            intent_receipts: &'a Vec<DfsWriteIntentReceipt>,
            #[serde(skip_serializing_if = "DfsWriteIntentReceiptRetentionState::is_empty")]
            intent_receipt_retention: &'a DfsWriteIntentReceiptRetentionState,
            #[serde(skip_serializing_if = "Vec::is_empty")]
            content_reference_outcomes: &'a Vec<DfsNamespaceTransactionReceipt>,
            #[serde(skip_serializing_if = "Option::is_none")]
            content_reference_outcome_retention:
                &'a Option<crate::DfsContentReferenceOutcomeRetention>,
            #[serde(skip_serializing_if = "Option::is_none")]
            advisory_lock_state: &'a Option<DfsAdvisoryLockStateRecord>,
        }
        let mut variant = serializer.serialize_map(Some(1))?;
        variant.serialize_entry(
            "adopt-object-at-path",
            &Adoption {
                object,
                source_path,
                pin_transfer_id,
                versions,
                version_pins,
                version_pin_set_fingerprint,
                receipts,
                intents,
                intent_receipts,
                intent_receipt_retention,
                content_reference_outcomes,
                content_reference_outcome_retention,
                advisory_lock_state,
            },
        )?;
        variant.end()
    }
}

pub fn namespace_command_digest(command: &DfsNamespaceCommand) -> Result<String, DfsError> {
    if let DfsNamespaceOperation::WriteFile {
        path,
        bytes,
        expected,
    } = &command.operation
    {
        let (hash, size) = bytes.identity();
        return crate::posix::owner_write::command_digest(
            &command.file_system_id,
            &command.requesting_node_id,
            path,
            expected.as_ref(),
            &hash,
            size,
        )
        .map_err(|e| DfsError::Serialization {
            message: e.to_string(),
        });
    }
    let encoded = serde_json::to_vec(&(
        &command.file_system_id,
        &command.requesting_node_id,
        NamespaceOperationIdentity(&command.operation),
    ))
    .map_err(|source| DfsError::Distributed {
        message: format!("failed to encode namespace command digest: {source}"),
    })?;
    Ok(format!("blake3:{}", blake3::hash(&encoded).to_hex()))
}

fn stable_namespace_operation_file_system_id(operation: &DfsNamespaceOperation) -> DfsFileSystemId {
    match operation {
        DfsNamespaceOperation::ContentReference { request } => {
            request.identity.file_system_id.clone()
        }
        _ => sifs_file_system_id(),
    }
}

const DFS_NAMESPACE_OPERATION_ID_MAX_BYTES: usize = 256;

pub(crate) fn validate_namespace_operation_id(operation_id: &str) -> Result<(), DfsError> {
    if operation_id.is_empty()
        || operation_id.len() > DFS_NAMESPACE_OPERATION_ID_MAX_BYTES
        || operation_id.chars().any(char::is_control)
    {
        return Err(DfsError::Serialization {
            message: format!(
                "namespace operation id must contain 1..={DFS_NAMESPACE_OPERATION_ID_MAX_BYTES} bytes and no control characters"
            ),
        });
    }
    Ok(())
}

fn namespace_reconciliation_conflict(
    command: &DfsNamespaceCommand,
    reason: impl Into<String>,
) -> Option<DfsNamespacePosixError> {
    command
        .operation
        .routing_path()
        .map(|path| DfsNamespacePosixError::Conflict {
            path: path.to_string(),
            reason: reason.into(),
        })
}

fn stable_namespace_operation_receipt_from_request(
    operation_id: &str,
    request: &DfsNamespaceRequestRecord,
    result: DfsNamespaceResult,
) -> DfsStableNamespaceOperationReceipt {
    DfsStableNamespaceOperationReceipt {
        operation_id: operation_id.to_string(),
        file_system_id: request.file_system_id.clone(),
        requesting_node_id: request.requester_node_id.clone(),
        authority_shard_id: request.authority_shard_id.clone(),
        command_digest: request.command_digest.clone(),
        result,
        posix_coordination_result: request.posix_coordination_result.clone(),
    }
}

fn stable_namespace_operation_receipt_from_receipt(
    operation_id: &str,
    receipt: &DfsNamespaceRequestReceipt,
) -> DfsStableNamespaceOperationReceipt {
    DfsStableNamespaceOperationReceipt {
        operation_id: operation_id.to_string(),
        file_system_id: receipt.file_system_id.clone(),
        requesting_node_id: receipt.requester_node_id.clone(),
        authority_shard_id: receipt.authority_shard_id.clone(),
        command_digest: receipt.command_digest.clone(),
        result: receipt.result.clone(),
        posix_coordination_result: receipt.posix_coordination_result.clone(),
    }
}

fn classify_stable_namespace_operation(
    operation_id: &str,
    file_system_id: &DfsFileSystemId,
    requester_node_id: &NodeId,
    command_digest: &str,
    command: &DfsNamespaceCommand,
    snapshot: Option<&DfsNamespaceRequestAdmissionSnapshot>,
    locally_authoritative: bool,
) -> DfsStableNamespaceOperationReconciliation {
    let Some(snapshot) = snapshot else {
        return DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired {
            reason: format!(
                "namespace operation {operation_id} has no locally readable durable authority shard"
            ),
        };
    };
    if let Some(receipt) = snapshot.receipt.as_ref() {
        if receipt.file_system_id != *file_system_id
            || receipt.requester_node_id != *requester_node_id
            || receipt.request_id != operation_id
            || receipt.command_digest != command_digest
        {
            return DfsStableNamespaceOperationReconciliation::Conflict {
                reason: format!(
                    "namespace operation id {operation_id} is bound to a different durable command digest"
                ),
            };
        }
        return match &receipt.result {
            DfsNamespaceResult::Applied => DfsStableNamespaceOperationReconciliation::Applied {
                receipt: stable_namespace_operation_receipt_from_receipt(operation_id, receipt),
            },
            DfsNamespaceResult::Rejected { reason, .. } => {
                DfsStableNamespaceOperationReconciliation::Conflict {
                    reason: format!(
                        "namespace operation {operation_id} terminated without applying: {reason}"
                    ),
                }
            }
        };
    }
    if let Some(request) = snapshot.request.as_ref() {
        if request.file_system_id != *file_system_id
            || request.requester_node_id != *requester_node_id
            || request.request_id != operation_id
            || request.command_digest != command_digest
        {
            return DfsStableNamespaceOperationReconciliation::Conflict {
                reason: format!(
                    "namespace operation id {operation_id} is bound to a different durable command digest"
                ),
            };
        }
        return match request.status {
            DfsNamespaceRequestStatus::Pending => {
                DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired {
                    reason: format!(
                        "namespace operation {operation_id} has a durable pending admission awaiting recovery"
                    ),
                }
            }
            DfsNamespaceRequestStatus::Completed => match request.result.clone() {
                Some(result @ DfsNamespaceResult::Applied) => {
                    DfsStableNamespaceOperationReconciliation::Applied {
                        receipt: stable_namespace_operation_receipt_from_request(
                            operation_id,
                            request,
                            result,
                        ),
                    }
                }
                Some(DfsNamespaceResult::Rejected { reason, .. }) => {
                    DfsStableNamespaceOperationReconciliation::Conflict {
                        reason: format!(
                            "namespace operation {operation_id} terminated without applying: {reason}"
                        ),
                    }
                }
                None => DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired {
                    reason: format!(
                        "namespace operation {operation_id} is marked completed without a durable result"
                    ),
                },
            },
        };
    }
    if let Some(prepare) = snapshot.prepared.last() {
        if !namespace_prepare_matches_routed_command(
            &prepare.payload,
            requester_node_id,
            command,
            &prepare.digest.shard_id,
            command_digest,
        ) {
            return DfsStableNamespaceOperationReconciliation::Conflict {
                reason: format!(
                    "namespace operation id {operation_id} owns a prepare for a different durable command digest"
                ),
            };
        }
        return DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired {
            reason: format!(
                "namespace operation {operation_id} has a durable hidden prepare awaiting recovery"
            ),
        };
    }
    if snapshot.history_expired {
        return DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired {
            reason: format!(
                "namespace operation {operation_id} has no exact receipt and its durable history expired"
            ),
        };
    }
    if locally_authoritative {
        DfsStableNamespaceOperationReconciliation::NotApplied
    } else {
        DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired {
            reason: format!(
                "namespace operation {operation_id} has no local exact receipt and this node is not the current namespace authority"
            ),
        }
    }
}

pub(crate) fn namespace_request_operation_id(
    requester_node_id: &NodeId,
    request_id: &str,
) -> String {
    let identity = format!("{requester_node_id}\0{request_id}");
    format!(
        "req-{}",
        &blake3::hash(identity.as_bytes()).to_hex().as_str()[..24]
    )
}

enum DurableNamespaceRequestAdmission {
    Execute {
        shard_id: DfsMetadataShardId,
        record: DfsNamespaceRequestRecord,
        persisted: bool,
        replaying_pending: bool,
    },
    Replay {
        result: DfsNamespaceResult,
        posix_coordination_result: Option<DfsPosixCoordinationResult>,
        /// The request's identity, which names a cross-shard job it ran.
        origin: crate::DfsNamespaceJobOrigin,
        created_at: time::OffsetDateTime,
    },
    Reject {
        reason: String,
        posix_error: Option<DfsNamespacePosixError>,
    },
}

pub(crate) const DFS_NAMESPACE_REQUEST_RECOVERY_BATCH_LIMIT: usize = 64;
const DFS_NAMESPACE_REQUEST_RECOVERY_SCAN_PAGE_LIMIT: usize = 4;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct DfsNamespaceRequestRecoveryReport {
    pub(crate) scanned: usize,
    pub(crate) resolved: usize,
    pub(crate) remaining: usize,
    pub(crate) failures: Vec<String>,
}

fn transaction_has_object_at(
    transaction: &DfsNamespaceTransaction,
    path: &str,
    predicate: impl Fn(&DfsObjectMetadata) -> bool,
) -> bool {
    let Ok(path) = posix_path::normalize_posix_path(path) else {
        return false;
    };
    transaction.objects.iter().any(|object| {
        posix_path::normalize_posix_path(&object.path).is_ok_and(|candidate| candidate == path)
            && predicate(object)
    })
}

fn namespace_transaction_proves_operation_completed(
    operation: &DfsNamespaceOperation,
    transaction: &DfsNamespaceTransaction,
) -> bool {
    match operation {
        DfsNamespaceOperation::ContentReference { request } => {
            if transaction.file_system_id != request.identity.file_system_id
                || transaction.transaction_id != format!("file-history:{}", request.operation_id)
            {
                return false;
            }
            let Some(pins) = &transaction.file_version_pins else {
                return false;
            };
            let (candidates, pin_id) = match &request.operation {
                DfsContentReferenceOperation::CaptureCurrent { reference_id, .. }
                | DfsContentReferenceOperation::Retain { reference_id } => {
                    (&pins.add, reference_id)
                }
                DfsContentReferenceOperation::Release { reference_id } => {
                    (&pins.remove, reference_id)
                }
            };
            candidates.iter().any(|pin| {
                pin.file_system_id == request.identity.file_system_id
                    && pin.object_id == request.identity.object_id
                    && pin.version == request.identity.version
                    && content_reference_record_id(pin)
                        == content_reference_storage_id(&request.namespace, pin_id)
            })
        }
        DfsNamespaceOperation::Mkdir { path }
        | DfsNamespaceOperation::MkdirWithAttrs { path, .. }
        | DfsNamespaceOperation::MkdirAtNoLinks { path, .. }
        | DfsNamespaceOperation::MkdirAtNoLinksWithAttrs(crate::DfsMkdirAtNoLinksWithAttrs { path, .. })
        | DfsNamespaceOperation::MkdirAll { path } => {
            transaction_has_object_at(transaction, path, |object| {
                object.kind == DfsObjectKind::Directory
            })
        }
        DfsNamespaceOperation::Rmdir { path }
        | DfsNamespaceOperation::ConditionalRmdir { path, .. }
        | DfsNamespaceOperation::Unlink { path }
        | DfsNamespaceOperation::ConditionalUnlink { path, .. } => {
            transaction_has_object_at(transaction, path, |object| {
                object.kind == DfsObjectKind::Tombstone
            })
        }
        DfsNamespaceOperation::Rename { from, to }
        | DfsNamespaceOperation::ConditionalRename { from, to, .. }
        | DfsNamespaceOperation::RenameSingleNamespaceAtomic { from, to, .. } => {
            transaction_has_object_at(transaction, from, |object| {
                object.kind == DfsObjectKind::Tombstone
            }) && transaction_has_object_at(transaction, to, |object| {
                object.kind != DfsObjectKind::Tombstone
            })
        }
        DfsNamespaceOperation::Hardlink { link_path, .. } => {
            transaction_has_object_at(transaction, link_path, |object| {
                object.kind == DfsObjectKind::Hardlink
            })
        }
        DfsNamespaceOperation::CommitHardlinkTargetFence {
            target_path,
            committed_target,
            ..
        } => transaction_has_object_at(transaction, target_path, |object| {
            object == committed_target && object.kind != DfsObjectKind::Tombstone
        }),
        DfsNamespaceOperation::SetMode { .. }
        | DfsNamespaceOperation::SetOwner { .. }
        | DfsNamespaceOperation::SetSymlinkOwner { .. }
        | DfsNamespaceOperation::SetTimes { .. } => !transaction.objects.is_empty(),
        DfsNamespaceOperation::RecordAccess { object_id, .. } => transaction
            .objects
            .iter()
            .any(|object| &object.object_id == object_id),
        DfsNamespaceOperation::TouchDirectoryModified { path } => {
            transaction_has_object_at(transaction, path, |object| {
                object.kind == DfsObjectKind::Directory
            })
        }
        DfsNamespaceOperation::CommitLocalEventualBatch {
            transaction: expected,
            ..
        } => expected.transaction_id == transaction.transaction_id,
        // Object publication precedes verification of the complete family and
        // its quorum barrier. Only the full-family producer can complete this
        // request with its exact coordination receipt.
        DfsNamespaceOperation::AdoptObjectAtPath { .. } => false,
        DfsNamespaceOperation::AdoptHardlinkAlias { alias, .. } => {
            transaction.objects.iter().any(|candidate| {
                candidate.object_id == alias.object_id && candidate.path == alias.path
            })
        }
        DfsNamespaceOperation::WriteFile { .. }
        | DfsNamespaceOperation::BeginContentCopy { .. }
        | DfsNamespaceOperation::MetadataQuery { .. }
        | DfsNamespaceOperation::PollNamespaceChanges { .. }
        | DfsNamespaceOperation::InstallHardlinkTargetFence { .. }
        | DfsNamespaceOperation::ParentCountParticipant { .. }
        | DfsNamespaceOperation::ReleaseDirectoryMoveDestination { .. }
        | DfsNamespaceOperation::RenameDirectoryBounded { .. }
        | DfsNamespaceOperation::ResumeNamespaceJobBounded { .. }
        | DfsNamespaceOperation::ClearDirRecursive { .. }
        | DfsNamespaceOperation::ReconcilePlacement { .. }
        | DfsNamespaceOperation::AbortPendingWrite { .. }
        | DfsNamespaceOperation::LookupPath { .. }
        | DfsNamespaceOperation::LookupPaths { .. }
        | DfsNamespaceOperation::AdvisoryLock { .. }
        | DfsNamespaceOperation::FileSync { .. }
        | DfsNamespaceOperation::DirectorySync { .. }
        | DfsNamespaceOperation::FinalizeObjectFamilyAdoption { .. }
        | DfsNamespaceOperation::VerifyObjectFamilyAdoption { .. } => false,
    }
}

fn namespace_execution_error_is_retriable(error: &posix_model::DfsPosixError) -> bool {
    matches!(
        error,
        posix_model::DfsPosixError::PendingWrite { .. }
            | posix_model::DfsPosixError::SymlinkContentPending { .. }
            | posix_model::DfsPosixError::PartialBulkCommit { .. }
            | posix_model::DfsPosixError::Metadata(
                MetadataBackendError::Io { .. }
                    | MetadataBackendError::MembershipHandoffFrozen { .. }
                    | MetadataBackendError::Conflict { .. }
                    | MetadataBackendError::PredecessorFinished { .. }
            )
            | posix_model::DfsPosixError::Dfs(
                DfsError::Network { .. }
                    | DfsError::StaleOwnerEpoch { .. }
                    | DfsError::MetadataShardMembershipHandoffParked { .. }
                    | DfsError::CommitContentRepairPending { .. }
                    | DfsError::Metadata { .. }
                    | DfsError::ContentStore { .. }
                    | DfsError::Busy { .. }
                    | DfsError::ShardStorageClosed { .. }
                    | DfsError::Cancelled { .. }
                    // A body computed before an earlier one over its rows
                    // was finished; nothing of it was prepared.
                    | DfsError::PredecessorFinished { .. }
                    // A durably prepared change that may still commit.
                    | DfsError::MetadataCommitOutcomeUnknown { .. }
            )
    )
}

/// The wire form of a request whose durable prepare has not committed yet.
fn namespace_prepare_outcome_unknown(
    prepare: &crate::DfsPreparedOperationRecord,
) -> crate::DfsNamespacePosixError {
    crate::DfsNamespacePosixError::CommitOutcomeUnknown {
        file_system_id: prepare.digest.file_system_id.clone(),
        shard_id: prepare.digest.shard_id.0.clone(),
        epoch: prepare.digest.owner_epoch,
        operation_id: prepare.digest.operation_id.clone(),
        cause: crate::DfsCommitOutcomeUnknownCause::Interrupted {
            detail: "the durable prepare is awaiting recovery".into(),
        },
        current_primary_node_id: None,
    }
}

fn namespace_execution_must_remain_pending(
    error: &posix_model::DfsPosixError,
    durable_prepare_recorded: bool,
    durable_job_recorded: bool,
) -> bool {
    durable_prepare_recorded
        || durable_job_recorded
        || namespace_execution_error_is_retriable(error)
}

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    fn namespace_operation_authority_shards_from_snapshot(
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
        shards: &[DfsMetadataShardConfig],
    ) -> Result<Vec<DfsMetadataShardConfig>, DfsError> {
        match operation {
            DfsNamespaceOperation::MetadataQuery { query } => {
                let shard = shards
                    .iter()
                    .find(|shard| {
                        shard.file_system_id == *file_system_id
                            && shard.shard_id == query.shard_id.0
                            && shard.epoch == query.epoch
                    })
                    .filter(|_| query.file_system_id == *file_system_id)
                    .ok_or_else(|| DfsError::Metadata {
                        message: "history query names a stale or foreign shard authority".into(),
                    })?;
                if matches!(
                    query.selection,
                    crate::DfsMetadataSelection::StatAtPathV1 { .. }
                ) && shards
                    .iter()
                    .all(|s| s.primary_node_id == shard.primary_node_id)
                {
                    return Ok(shards.to_vec());
                }
                Ok(vec![shard.clone()])
            }
            DfsNamespaceOperation::PollNamespaceChanges { request } => {
                Ok(vec![namespace_change_poll_shard_from_snapshot(
                    file_system_id,
                    request,
                    shards,
                )?])
            }
            _ => Self::affected_namespace_shards_from_snapshot(file_system_id, operation, shards),
        }
    }

    fn namespace_operation_authority_shards(
        &mut self,
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
    ) -> Result<Vec<DfsMetadataShardConfig>, DfsError> {
        if self.control_plane.is_none() {
            return Ok(Vec::new());
        }
        let snapshot = self
            .metadata_shard_config_snapshot(file_system_id)?
            .unwrap_or_default();
        Self::namespace_operation_authority_shards_from_snapshot(
            file_system_id,
            operation,
            &snapshot,
        )
    }

    /// Reference commands keep their requested locator in the durable digest.
    /// Fresh effects are scheduled at the stable object's canonical authority;
    /// stable reconciliation continues to use the original locator's history.
    pub(crate) fn namespace_operation_effect_authority_shards(
        &mut self,
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
    ) -> Result<Vec<DfsMetadataShardConfig>, DfsError> {
        let DfsNamespaceOperation::ContentReference { request } = operation else {
            return self.namespace_operation_authority_shards(file_system_id, operation);
        };
        if request.identity.file_system_id != *file_system_id {
            return Err(DfsError::Metadata {
                message: "foreign content reference filesystem".into(),
            });
        }
        let local_object = self
            .metadata_backend
            .as_ref()
            .map(|backend| backend.get_object(&request.identity.object_id))
            .transpose()?
            .flatten()
            .filter(|object| {
                object.file_system_id == *file_system_id
                    && object.object_id == request.identity.object_id
                    && object.tombstone_provenance.is_none()
            });
        if let Some(object) = local_object {
            let shards =
                self.namespace_shards_for_exact_paths(file_system_id, [object.path.as_str()])?;
            if matches!(shards.as_slice(), [shard] if shard.primary_node_id == self.node_id) {
                // An authoritative source owner must not query unrelated
                // shards (including the blocked caller) to rediscover its
                // own identity while handling a routed reference command.
                self.ensure_object_not_in_cross_shard_flight(&object)?;
                return Ok(shards);
            }
        }
        let object = self.resolve_file_version_current_object(&request.identity)?;
        self.namespace_shards_for_exact_paths(
            file_system_id,
            [object
                .as_ref()
                .map_or(request.path.as_str(), |object| object.path.as_str())],
        )
    }

    fn namespace_operation_effect_authority_shards_from_snapshot(
        &self,
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
        shards: &[DfsMetadataShardConfig],
    ) -> Result<Vec<DfsMetadataShardConfig>, DfsError> {
        let DfsNamespaceOperation::ContentReference { request } = operation else {
            return Self::namespace_operation_authority_shards_from_snapshot(
                file_system_id,
                operation,
                shards,
            );
        };
        if request.identity.file_system_id != *file_system_id {
            return Err(DfsError::Metadata {
                message: "foreign content reference filesystem".into(),
            });
        }
        let object = self
            .metadata_backend
            .as_ref()
            .map(|backend| backend.get_object(&request.identity.object_id))
            .transpose()?
            .flatten()
            .filter(|object| {
                object.file_system_id == *file_system_id
                    && object.object_id == request.identity.object_id
                    && object.tombstone_provenance.is_none()
            });
        // Missing source metadata may still have an exact terminal receipt in
        // the requested locator's history. Fresh execution independently fails
        // its stable-object checks; this fallback grants no content authority.
        let path = object
            .as_ref()
            .map_or(request.path.as_str(), |object| object.path.as_str());
        let paths = Self::normalized_namespace_paths([path], false, "content reference")?;
        Self::namespace_shards_for_normalized_paths_from_snapshot(
            file_system_id,
            shards,
            paths.iter().map(String::as_str),
        )
    }

    pub(crate) fn namespace_operation_dispatch_shard(
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
        authority_shards: &[DfsMetadataShardConfig],
    ) -> Result<Option<DfsMetadataShardConfig>, DfsError> {
        if let DfsNamespaceOperation::ContentReference { .. } = operation {
            let [shard] = authority_shards else {
                return Err(DfsError::Metadata {
                    message: "content reference has no unique identity authority".into(),
                });
            };
            if shard.file_system_id != *file_system_id {
                return Err(DfsError::Metadata {
                    message: "foreign content reference authority".into(),
                });
            }
            return Ok(Some(shard.clone()));
        }
        if let DfsNamespaceOperation::MetadataQuery { query } = operation {
            return authority_shards
                .iter()
                .find(|shard| {
                    shard.shard_id == query.shard_id.0
                        && shard.file_system_id == *file_system_id
                        && shard.epoch == query.epoch
                })
                .cloned()
                .map(Some)
                .ok_or_else(|| DfsError::Metadata {
                    message: "history query authority changed".into(),
                });
        }
        if let DfsNamespaceOperation::PollNamespaceChanges { request } = operation {
            return authority_shards
                .iter()
                .find(|shard| shard.shard_id == request.cursor.shard_id.0)
                .cloned()
                .map(Some)
                .ok_or_else(|| DfsError::Distributed {
                    message: format!(
                        "namespace change cursor shard {} has no current dispatch authority",
                        request.cursor.shard_id.0
                    ),
                });
        }
        let Some(routing_path) = operation.routing_path() else {
            return Ok(None);
        };
        crate::control_plane::select_metadata_shard_config_for_path_strict_default_sifs_split(
            file_system_id,
            authority_shards,
            routing_path,
        )
        .map_err(DfsError::from)
    }

    /// Inspect the durable receipt/admission for one caller-owned namespace
    /// mutation without routing or executing that mutation.
    ///
    /// Exact receipts on a local replica can prove `Applied`. Only a current
    /// dispatch authority with a history-complete absence may report
    /// `NotApplied`; pending prepares, expired history, and off-authority
    /// absence remain fail-closed.
    fn reconcile_stable_namespace_operation_locally_for_requester(
        &mut self,
        operation_id: &str,
        operation: &DfsNamespaceOperation,
        requester_node_id: &NodeId,
        authority_shards: &[DfsMetadataShardConfig],
        locally_authoritative: bool,
    ) -> Result<DfsStableNamespaceOperationReconciliation, DfsError> {
        let file_system_id = stable_namespace_operation_file_system_id(operation);
        let mut command = DfsNamespaceCommand {
            storage_revision: None,
            coordinator_shard: None,
            request_id: operation_id.to_string(),
            file_system_id: file_system_id.clone(),
            requesting_node_id: requester_node_id.clone(),
            include_metadata_journal_batches: false,
            metadata_journal_after_sequences: Vec::new(),
            authority_shards: authority_shards.to_vec(),
            operation: operation.clone(),
        };
        let snapshot = if let Some(backend) = self.metadata_backend.as_mut() {
            let local_shard_ids = backend
                .metadata_shard_statuses()?
                .into_iter()
                .map(|status| status.shard_id)
                .collect::<BTreeSet<_>>();
            let local_authority_shard = authority_shards
                .iter()
                .map(|shard| DfsMetadataShardId::new(shard.shard_id.clone()))
                .find(|shard_id| local_shard_ids.contains(shard_id));
            match local_authority_shard {
                Some(shard_id) => Some(backend.namespace_request_admission_snapshot(
                    &shard_id,
                    requester_node_id,
                    operation_id,
                )?),
                None => None,
            }
        } else {
            None
        };
        let command_digest = namespace_command_digest(&command)?;
        Ok(classify_stable_namespace_operation(
            operation_id,
            &file_system_id,
            requester_node_id,
            &command_digest,
            &command,
            snapshot.as_ref(),
            locally_authoritative,
        ))
    }

    fn wait_for_stable_namespace_reconciliation(
        &mut self,
        request_id: &str,
        deadline: Option<std::time::Instant>,
    ) -> Result<DfsStableNamespaceOperationReconciliation, DfsError> {
        // The probe ends on the authority's answer, on the network's verdict
        // for its send (an error from processing incoming work), on
        // cancellation, or at the caller's deadline if it set one.
        let incoming_waker = self.transport.incoming_wait_waker();
        let cancellation_waker: crate::service_state::DfsCancellationWaker =
            std::sync::Arc::new(move || {
                if let Some(waker) = &incoming_waker {
                    waker();
                }
            });
        let _cancellation_wake = self.register_cancellation_waker(&cancellation_waker);
        loop {
            self.process_incoming()?;
            if let Some(result) = self
                .stable_namespace_reconciliation_results
                .remove(request_id)
            {
                self.stable_namespace_reconciliation_targets
                    .remove(request_id);
                return Ok(result);
            }
            if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
                self.stable_namespace_reconciliation_targets
                    .remove(request_id);
                return Ok(
                    DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired {
                        reason: format!(
                            "stable namespace reconciliation {request_id} timed out before the current authority replied"
                        ),
                    },
                );
            }
            self.check_cancelled("stable namespace reconciliation")?;
            let wait = deadline.map_or(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT, |deadline| {
                deadline.saturating_duration_since(std::time::Instant::now())
            });
            self.transport
                .wait_for_incoming(wait)
                .map_err(DfsError::from_network)?;
        }
    }

    pub fn reconcile_stable_namespace_operation(
        &mut self,
        operation_id: &str,
        operation: &DfsNamespaceOperation,
    ) -> Result<DfsStableNamespaceOperationReconciliation, DfsError> {
        validate_namespace_operation_id(operation_id)?;
        if !namespace_operation_uses_durable_request_admission(operation) {
            return Err(DfsError::Serialization {
                message: format!(
                    "namespace operation {operation_id} does not use durable mutation admission and cannot be reconciled as a stable mutation"
                ),
            });
        }
        let file_system_id = stable_namespace_operation_file_system_id(operation);
        if self.control_plane.is_none() {
            return Ok(
                DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired {
                    reason: format!(
                        "namespace operation {operation_id} ran without a clustered durable-admission authority"
                    ),
                },
            );
        }

        let requester_node_id = self.node_id.clone();
        // The probe changes nothing, so it is sent again like a read: one
        // that cannot be delivered asks for the primary's verification and
        // goes, after the record changes or on the re-send timer, to the
        // primary the projection names then.
        let mut resend = crate::service_record_follow::DfsRecordFollowResend::new();
        let request_id = loop {
            self.refresh_control_plane_latest()?;
            let authority_shards =
                self.namespace_operation_authority_shards(&file_system_id, operation)?;
            let dispatch = Self::namespace_operation_dispatch_shard(
                &file_system_id,
                operation,
                &authority_shards,
            )?
            .ok_or_else(|| DfsError::Distributed {
                message: format!(
                    "stable namespace reconciliation for {operation_id} has no current dispatch authority"
                ),
            })?;
            if dispatch.primary_node_id == self.node_id
                && !self.transport.delegates_local_namespace_authority()
            {
                return self.reconcile_stable_namespace_operation_locally_for_requester(
                    operation_id,
                    operation,
                    &requester_node_id,
                    &authority_shards,
                    true,
                );
            }
            let request_id = self.next_request_id();
            let authority_node_id = dispatch.primary_node_id.clone();
            self.stable_namespace_reconciliation_targets
                .insert(request_id.clone(), authority_node_id.clone());
            let sent = self.send_dfs_message_if_routable(
                &authority_node_id,
                DfsNetworkMessage::StableNamespaceReconciliationRequest(
                    DfsStableNamespaceReconciliationRequest {
                        request_id: request_id.clone(),
                        operation_id: operation_id.to_string(),
                        requesting_node_id: requester_node_id.clone(),
                        operation: Box::new(operation.clone()),
                        authority_shards,
                        dispatch_authority_shard: dispatch.clone(),
                    },
                ),
            );
            let undelivered = match sent {
                Ok(true) => break request_id,
                Ok(false) => None,
                Err(error @ (DfsError::Network { .. } | DfsError::NetworkDelivery { .. }))
                    if !crate::error::dfs_error_is_closed_shard_storage(&error) =>
                {
                    Some(error)
                }
                Err(error) => {
                    self.stable_namespace_reconciliation_targets
                        .remove(&request_id);
                    return Err(error);
                }
            };
            self.stable_namespace_reconciliation_targets
                .remove(&request_id);
            if self.follow_undelivered_probe(&dispatch, &mut resend)? {
                continue;
            }
            return match undelivered {
                Some(error) => Err(error),
                None => Ok(
                    DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired {
                        reason: format!(
                            "stable namespace reconciliation authority {authority_node_id} is unroutable"
                        ),
                    },
                ),
            };
        };
        let reconciliation = self.wait_for_stable_namespace_reconciliation(
            &request_id,
            self.transport.operation_deadline(),
        )?;
        if let DfsStableNamespaceOperationReconciliation::Applied { receipt } = &reconciliation {
            let command = DfsNamespaceCommand {
                storage_revision: None,
                coordinator_shard: None,
                request_id: operation_id.to_string(),
                file_system_id: file_system_id.clone(),
                requesting_node_id: requester_node_id.clone(),
                include_metadata_journal_batches: false,
                metadata_journal_after_sequences: Vec::new(),
                authority_shards: Vec::new(),
                operation: operation.clone(),
            };
            let digest = namespace_command_digest(&command)?;
            if receipt.operation_id != operation_id
                || receipt.file_system_id != file_system_id
                || receipt.requesting_node_id != requester_node_id
                || receipt.command_digest != digest
            {
                return Err(DfsError::Metadata {
                    message: "stable namespace outcome does not match the requested command identity and digest".into(),
                });
            }
        }
        Ok(reconciliation)
    }

    pub(crate) fn handle_stable_namespace_reconciliation_request(
        &mut self,
        source_node_id: NodeId,
        request: DfsStableNamespaceReconciliationRequest,
    ) -> Result<NetworkedDfsServiceEvent, DfsError> {
        let reconciliation = if source_node_id != request.requesting_node_id {
            DfsStableNamespaceOperationReconciliation::Conflict {
                reason: "stable namespace reconciliation source does not match requester identity"
                    .to_string(),
            }
        } else {
            self.refresh_control_plane_latest()?;
            let file_system_id = stable_namespace_operation_file_system_id(&request.operation);
            let current_authority_shards =
                self.namespace_operation_authority_shards(&file_system_id, &request.operation)?;
            let current_dispatch = Self::namespace_operation_dispatch_shard(
                &file_system_id,
                &request.operation,
                &current_authority_shards,
            )?;
            if current_authority_shards != request.authority_shards
                || current_dispatch.as_ref() != Some(&request.dispatch_authority_shard)
                || request.dispatch_authority_shard.primary_node_id != self.node_id
            {
                DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired {
                    reason: "stable namespace reconciliation authority moved after dispatch"
                        .to_string(),
                }
            } else {
                self.reconcile_stable_namespace_operation_locally_for_requester(
                    &request.operation_id,
                    &request.operation,
                    &request.requesting_node_id,
                    &request.authority_shards,
                    true,
                )?
            }
        };
        self.send_dfs_message_if_routable(
            &source_node_id,
            DfsNetworkMessage::StableNamespaceReconciliationResponse(
                DfsStableNamespaceReconciliationResponse {
                    request_id: request.request_id.clone(),
                    reconciliation,
                },
            ),
        )?;
        Ok(NetworkedDfsServiceEvent::StableReconciliationServed {
            request_id: request.request_id,
            requester_node_id: source_node_id,
            kind: "namespace".to_string(),
        })
    }

    pub(crate) fn handle_stable_namespace_reconciliation_response(
        &mut self,
        authority_node_id: NodeId,
        response: DfsStableNamespaceReconciliationResponse,
    ) -> Result<NetworkedDfsServiceEvent, DfsError> {
        let Some(expected_authority) = self
            .stable_namespace_reconciliation_targets
            .get(&response.request_id)
        else {
            return Ok(NetworkedDfsServiceEvent::RemoteResponseDiscarded {
                request_id: response.request_id,
                source_node_id: authority_node_id,
                reason: "untracked stable namespace reconciliation response".to_string(),
            });
        };
        if expected_authority != &authority_node_id {
            return Ok(NetworkedDfsServiceEvent::RemoteResponseDiscarded {
                request_id: response.request_id,
                source_node_id: authority_node_id,
                reason: format!(
                    "stable namespace reconciliation response did not come from authority {expected_authority}"
                ),
            });
        }
        self.stable_namespace_reconciliation_results
            .insert(response.request_id.clone(), response.reconciliation);
        Ok(NetworkedDfsServiceEvent::StableReconciliationCompleted {
            request_id: response.request_id,
            authority_node_id,
            kind: "namespace".to_string(),
        })
    }

    /// Whether `request` started a job this node recorded as parked on a
    /// shard's storage, at the step its record still runs next.
    fn namespace_request_job_is_parked(
        &self,
        request: &DfsNamespaceRequestRecord,
    ) -> Result<bool, DfsError> {
        let Some(job_id) = crate::maintenance::storage_waits::parked_job_of_request(
            &self.node_id,
            &request.file_system_id,
            &request.requester_node_id,
            &request.request_id,
        ) else {
            return Ok(false);
        };
        let Some(backend) = self.metadata_backend.as_ref() else {
            return Ok(false);
        };
        Ok(backend.get_namespace_job(&job_id)?.is_some_and(|job| {
            !crate::maintenance::storage_waits::job_storage_waits(&self.node_id, &job).is_empty()
        }))
    }

    pub(crate) fn recover_pending_namespace_requests_bounded(
        &mut self,
        max_requests: usize,
    ) -> Result<DfsNamespaceRequestRecoveryReport, DfsError> {
        let mut report = DfsNamespaceRequestRecoveryReport::default();
        if max_requests == 0 || self.control_plane.is_none() || self.metadata_backend.is_none() {
            return Ok(report);
        }
        let resumed_request = self.pending_namespace_request_recovery.take();
        let mut locally_authoritative = Vec::new();
        let mut locally_authoritative_count = 0usize;
        if let Some(original) = resumed_request.as_ref() {
            let current = self
                .metadata_backend
                .as_ref()
                .expect("metadata backend checked above")
                .get_namespace_request(&original.requester_node_id, &original.request_id)?
                .ok_or_else(|| DfsError::Metadata {
                    message: "remote recovery lost its original durable request".into(),
                })?;
            if !original.matches_immutable_payload(&current) {
                return Err(DfsError::Metadata {
                    message: "remote recovery changed its immutable durable request".into(),
                });
            }
            locally_authoritative.push(current);
            locally_authoritative_count = 1;
        }
        let mut shard_snapshots = BTreeMap::<DfsFileSystemId, Vec<DfsMetadataShardConfig>>::new();
        // Under a maintenance host that sends them, a recovered request's
        // reads on other nodes' primaries are handed off rather than waited
        // for. A request whose handed-off read came back runs first, with its
        // answer.
        let reads = self.handed_off_reads_root();
        let mut due = BTreeSet::new();
        if let Some(root) = reads.as_deref()
            && resumed_request.is_none()
        {
            for owner in crate::read_handoff::due_owners(root) {
                let crate::read_handoff::DfsReadOwner::Request {
                    requester_node_id,
                    request_id,
                } = &owner
                else {
                    continue;
                };
                // The rest wait for the next pass, which has room for them.
                if locally_authoritative.len() >= max_requests {
                    break;
                }
                let current = self
                    .metadata_backend
                    .as_ref()
                    .expect("metadata backend checked above")
                    .get_namespace_request(requester_node_id, request_id)?
                    .filter(|request| {
                        request.status == DfsNamespaceRequestStatus::Pending
                            && !namespace_operation_is_job_phase(&request.operation)
                    });
                match current {
                    Some(request)
                        if self.pending_namespace_request_authority_is_local(
                            &request,
                            &mut shard_snapshots,
                        ) =>
                    {
                        due.insert((requester_node_id.clone(), request_id.clone()));
                        locally_authoritative_count = locally_authoritative_count.saturating_add(1);
                        locally_authoritative.push(request);
                    }
                    // The request ended or no longer runs here.
                    _ => crate::read_handoff::forget(root, &owner),
                }
            }
        }
        let mut cursor = self.pending_namespace_request_recovery_cursor.take();
        let scan_started_after_cursor = cursor.is_some();
        let scan_page_entry_limit =
            max_requests.clamp(1, DFS_NAMESPACE_REQUEST_RECOVERY_BATCH_LIMIT);
        let mut scanned_pages = 0usize;
        'scan: while resumed_request.is_none()
            && locally_authoritative.len() < max_requests
            && scanned_pages < DFS_NAMESPACE_REQUEST_RECOVERY_SCAN_PAGE_LIMIT
        {
            let page = self
                .metadata_backend
                .as_ref()
                .expect("metadata backend checked above")
                .list_pending_namespace_requests_page(cursor.as_ref(), scan_page_entry_limit)?;
            scanned_pages = scanned_pages.saturating_add(1);
            let page_len = page.requests.len();
            let page_next_cursor = page.next_cursor;
            for (page_index, request) in page.requests.into_iter().enumerate() {
                let request_cursor = DfsPendingNamespaceRequestPageCursor {
                    updated_at: request.updated_at,
                    requester_node_id: request.requester_node_id.clone(),
                    request_id: request.request_id.clone(),
                };
                if due.contains(&(
                    request.requester_node_id.clone(),
                    request.request_id.clone(),
                )) {
                    continue;
                }
                // A job phase's only driver is its job, which re-sends it;
                // a row an earlier build admitted it with is never run.
                if namespace_operation_is_job_phase(&request.operation) {
                    continue;
                }
                if self.pending_namespace_request_authority_is_local(&request, &mut shard_snapshots)
                {
                    locally_authoritative_count = locally_authoritative_count.saturating_add(1);
                    locally_authoritative.push(request);
                    if locally_authoritative.len() >= max_requests {
                        let has_unscanned_records =
                            page_index.saturating_add(1) < page_len || page_next_cursor.is_some();
                        cursor = has_unscanned_records.then_some(request_cursor);
                        break 'scan;
                    }
                }
            }
            cursor = page_next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        let wrapped_at_end = scan_started_after_cursor && cursor.is_none();
        self.pending_namespace_request_recovery_cursor = cursor;
        report.remaining = locally_authoritative_count.saturating_add(usize::from(
            self.pending_namespace_request_recovery_cursor.is_some() || wrapped_at_end,
        ));

        if !locally_authoritative.is_empty() {
            let request_keys = locally_authoritative
                .iter()
                .map(|request| {
                    (
                        request.authority_shard_id.clone(),
                        request.requester_node_id.clone(),
                        request.request_id.clone(),
                    )
                })
                .collect::<BTreeSet<_>>();
            let recovered = self.recover_durable_namespace_prepares_for_requests(
                &request_keys,
                max_requests,
                true,
            )?;
            report.scanned = report.scanned.saturating_add(recovered);
            report.resolved = report.resolved.saturating_add(recovered);
            report.remaining = report.remaining.saturating_sub(recovered);
            if recovered > 0 {
                let mut unresolved = Vec::with_capacity(locally_authoritative.len());
                for request in locally_authoritative {
                    let backend = self
                        .metadata_backend
                        .as_ref()
                        .expect("metadata backend checked above");
                    if backend
                        .get_namespace_request_receipt(
                            &request.requester_node_id,
                            &request.request_id,
                        )?
                        .is_some()
                    {
                        continue;
                    }
                    let current = backend
                        .get_namespace_request(&request.requester_node_id, &request.request_id)?
                        .ok_or_else(|| DfsError::Metadata {
                            message: format!(
                                "recovered namespace request {}/{} disappeared from durable metadata",
                                request.requester_node_id, request.request_id
                            ),
                        })?;
                    if current.status != DfsNamespaceRequestStatus::Completed {
                        unresolved.push(current);
                    }
                }
                locally_authoritative = unresolved;
            }
        }

        for mut request in locally_authoritative
            .into_iter()
            .take(max_requests.saturating_sub(report.scanned))
        {
            report.scanned = report.scanned.saturating_add(1);
            let owner = crate::read_handoff::DfsReadOwner::request(
                &request.requester_node_id,
                &request.request_id,
            );
            // A request that waits for its handed-off read runs again when
            // the answer, or the event its parked read waits for, comes.
            // A request whose job's step another node refused as busy, or
            // whose phase decided nothing, runs again on that step's events
            // (see `maintenance/phase_resends.rs`), as the jobs pass leaves it;
            // one with an answer to take, or a phase's result, runs now.
            let due_now = resumed_request.is_some()
                || due.contains(&(
                    request.requester_node_id.clone(),
                    request.request_id.clone(),
                ));
            if reads.as_deref().is_some_and(|root| {
                crate::read_handoff::waiting(root, &owner)
                    || (!due_now
                        && crate::maintenance::phase_resends::request_parked(root, &owner))
            }) {
                continue;
            }
            // A request whose job is parked on a shard's storage runs again
            // when that storage activates, whose event drops the park.
            if self.namespace_request_job_is_parked(&request)? {
                continue;
            }
            // A request a served call still drives is that call's: it runs
            // here only once the last such call ends, which marks it due.
            if crate::maintenance::job_claims::served_request_driven(
                &self.node_id,
                &request.requester_node_id,
                &request.request_id,
                reads
                    .as_deref()
                    .map(|root| (root.to_path_buf(), owner.clone())),
            ) {
                continue;
            }

            let command = DfsNamespaceCommand {
                storage_revision: None,
                coordinator_shard: None,
                request_id: request.request_id.clone(),
                file_system_id: request.file_system_id.clone(),
                requesting_node_id: request.requester_node_id.clone(),
                include_metadata_journal_batches: false,
                metadata_journal_after_sequences: Vec::new(),
                authority_shards: Vec::new(),
                operation: request.operation.clone(),
            };
            let requester_node_id = request.requester_node_id.clone();
            let host_reruns = self.read_handoff.host_reruns;
            self.read_handoff.host_reruns |= reads.is_some();
            self.remote_busy_refusal = None;
            let (attempt, handed_off) = match reads.as_deref() {
                Some(root) => self.run_with_handed_off_reads(root, owner.clone(), |service| {
                    service.handle_namespace_request_internal(
                        requester_node_id,
                        command,
                        true,
                        false,
                        None,
                        None,
                    )
                }),
                None => (
                    self.handle_namespace_request_internal(
                        requester_node_id,
                        command,
                        true,
                        false,
                        None,
                        None,
                    ),
                    false,
                ),
            };
            self.read_handoff.host_reruns = host_reruns;
            if handed_off {
                // The request handed its read to the host and recorded nothing
                // after it: it stays pending and runs again with the answer.
                continue;
            }
            if std::mem::take(&mut self.read_handoff.awaits_job_claim) {
                // Another driver steps its job, or another request's job runs
                // at its paths: the request stays pending, and the claim's
                // release, or a job's end on the node, marks it due.
                continue;
            }
            let cut_short = self
                .cancellation
                .as_ref()
                .is_some_and(crate::DfsCancellationFlag::is_cancelled);
            if self.remote_namespace_phase.is_some() {
                // Actual owned work is a yield, never a rejection diagnostic.
                // The host retains this SAME full durable request, releases its
                // service/admission, and installs the real completion before replay.
                self.pending_namespace_request_recovery = Some(Box::new(request));
                return Ok(report);
            }
            let current = self
                .metadata_backend
                .as_ref()
                .expect("metadata backend checked above")
                .get_namespace_request(&request.requester_node_id, &request.request_id)?;
            let compacted = self
                .metadata_backend
                .as_ref()
                .expect("metadata backend checked above")
                .get_namespace_request_receipt(&request.requester_node_id, &request.request_id)?
                .is_some();
            if compacted
                || current
                    .is_some_and(|current| current.status == DfsNamespaceRequestStatus::Completed)
            {
                report.resolved = report.resolved.saturating_add(1);
                report.remaining = report.remaining.saturating_sub(1);
                continue;
            }
            // A run that foreground work cancelled before it finished is no
            // failed attempt: the request stays pending and runs again first,
            // once the admission the cancelling work took is released.
            if cut_short && let Some(root) = reads.as_deref() {
                crate::read_handoff::resume(
                    root,
                    &crate::read_handoff::DfsReadOwner::request(
                        &request.requester_node_id,
                        &request.request_id,
                    ),
                );
                continue;
            }
            // The request's job step that another node refused as busy, a
            // read or a phase, waits for that node's notice or its re-send
            // timer, as the jobs pass leaves it (see
            // `maintenance/phase_resends.rs`).
            if let Some(root) = reads.as_deref() {
                self.park_request_busy_refusal(root, &owner);
            }

            let detail = match attempt {
                Ok((
                    NetworkedDfsServiceEvent::RemoteNamespaceServed {
                        result: DfsNamespaceResult::Rejected { reason, .. },
                        ..
                    },
                    _,
                )) => reason,
                Ok(_) => "namespace request remained pending after recovery execution".to_string(),
                Err(error) => error.to_string(),
            };
            request.recovery_attempts = request.recovery_attempts.saturating_add(1);
            request.last_recovery_error = Some(detail.clone());
            request.updated_at = time::OffsetDateTime::now_utc();
            match self.publish_namespace_request_record(&request) {
                Ok(_) => {}
                Err(error) => report.failures.push(format!(
                    "namespace request {}/{} recovery diagnostics failed: {error}",
                    request.requester_node_id, request.request_id
                )),
            }
            report.failures.push(format!(
                "namespace request {}/{} remains recoverable: {detail}",
                request.requester_node_id, request.request_id
            ));
        }
        Ok(report)
    }

    /// End the continuation of the pending `request`, whose remote phase
    /// failed definitely with `error`: the request is answered with the
    /// failure, as its own run would have been had it sent the phase in
    /// place. A request no longer pending here keeps the answer it has.
    pub(crate) fn answer_failed_namespace_request_continuation(
        &mut self,
        request: &crate::DfsNamespaceRequestRecord,
        error: &DfsError,
    ) -> Result<(), DfsError> {
        let Some(current) = self
            .metadata_backend
            .as_ref()
            .ok_or_else(|| DfsError::Metadata {
                message: "namespace continuation lost its durable request backend".into(),
            })?
            .get_namespace_request(&request.requester_node_id, &request.request_id)?
        else {
            return Ok(());
        };
        if current.status != DfsNamespaceRequestStatus::Pending
            || !request.matches_immutable_payload(&current)
        {
            return Ok(());
        }
        let failure = posix_model::DfsPosixError::Dfs(error.clone());
        let shard_id = current.authority_shard_id.clone();
        self.complete_durable_namespace_request(
            &shard_id,
            current,
            DfsNamespaceResult::Rejected {
                current_primary_node_id: None,
                posix_error: posix_model::namespace_posix_error_for(&failure),
                reason: failure.to_string(),
            },
            None,
        )?;
        Ok(())
    }

    /// Whether this node is primary of the shard that admitted `request`,
    /// so its recovery runs here.
    fn pending_namespace_request_authority_is_local(
        &mut self,
        request: &crate::DfsNamespaceRequestRecord,
        shard_snapshots: &mut BTreeMap<DfsFileSystemId, Vec<DfsMetadataShardConfig>>,
    ) -> bool {
        if !shard_snapshots.contains_key(&request.file_system_id) {
            let shards = self
                .metadata_shard_config_snapshot(&request.file_system_id)
                .ok()
                .flatten()
                .unwrap_or_default();
            shard_snapshots.insert(request.file_system_id.clone(), shards);
        }
        shard_snapshots
            .get(&request.file_system_id)
            .is_some_and(|snapshot| {
                Self::affected_namespace_shards_from_snapshot(
                    &request.file_system_id,
                    &request.operation,
                    snapshot,
                )
                .is_ok_and(|shards| {
                    shards.iter().any(|shard| {
                        shard.shard_id == request.authority_shard_id.0
                            && shard.primary_node_id == self.node_id
                    })
                })
            })
    }

    fn admit_durable_namespace_request(
        &mut self,
        requester_node_id: &NodeId,
        command: &mut DfsNamespaceCommand,
        shard_id: DfsMetadataShardId,
        recovering: bool,
        continuation: Option<&DfsPreparedOperationDigest>,
    ) -> Result<DurableNamespaceRequestAdmission, DfsError> {
        let admission = self
            .metadata_backend
            .as_mut()
            .ok_or_else(|| DfsError::Metadata {
                message: "routed namespace mutation requires durable request admission".to_string(),
            })?
            .namespace_request_admission_snapshot(
                &shard_id,
                requester_node_id,
                &command.request_id,
            )?;
        let digest = namespace_command_digest(command)?;
        let DfsNamespaceRequestAdmissionSnapshot {
            request: existing,
            receipt,
            prepared,
            history_expired,
        } = admission;
        if let Some(receipt) = receipt {
            if receipt.file_system_id != command.file_system_id || receipt.command_digest != digest
            {
                return Ok(DurableNamespaceRequestAdmission::Reject {
                    reason: format!(
                        "namespace request id {}/{} was already used for a different command",
                        requester_node_id, command.request_id
                    ),
                    posix_error: namespace_reconciliation_conflict(
                        command,
                        "durable operation id was already bound to a different command; reconcile the original outcome",
                    ),
                });
            }
            return Ok(DurableNamespaceRequestAdmission::Replay {
                origin: crate::DfsNamespaceJobOrigin {
                    requester_node_id: receipt.requester_node_id,
                    request_id: receipt.request_id,
                    operation_id: receipt.operation_id,
                },
                created_at: receipt.created_at,
                result: receipt.result,
                posix_coordination_result: receipt.posix_coordination_result,
            });
        }
        // A live write-set continuation has already matched the exact native
        // digest and command. Let its final prepare reach the guarded commit
        // below instead of rediscovering it as an unrelated interrupted write.
        let continuing_final = |record: &DfsPreparedOperationRecord| {
            Some(&record.digest) == continuation
                && record.completed_request_completion.is_some()
                && namespace_prepare_matches_routed_command(
                    &record.payload,
                    requester_node_id,
                    command,
                    &shard_id,
                    &digest,
                )
        };
        // The request's live prepares, in journal order: the row prepares
        // that admit it and the prepare that completes it. A successor
        // holds them when the request's earlier primary prepared them on
        // the write set and was lost before their commit reached it.
        let live = prepared
            .into_iter()
            .filter(|record| !continuing_final(record))
            .collect::<Vec<_>>();
        if let Some(existing) = existing.as_ref()
            && (existing.file_system_id != command.file_system_id
                || existing.command_digest != digest)
        {
            return Ok(DurableNamespaceRequestAdmission::Reject {
                reason: format!(
                    "namespace request id {}/{} was already used for a different command",
                    requester_node_id, command.request_id
                ),
                posix_error: namespace_reconciliation_conflict(
                    command,
                    "durable operation id was already bound to a different command; reconcile the original outcome",
                ),
            });
        }
        if !live.is_empty() {
            // A live prepare of this same request on another shard this node
            // is primary of is the request's own: an earlier attempt was
            // admitted there, before this node also became primary of the
            // shard the retry is admitted on.
            let mut own = Vec::with_capacity(live.len());
            for record in &live {
                let belongs = namespace_prepare_belongs_to_routed_command(
                    record,
                    requester_node_id,
                    command,
                    &shard_id,
                    &digest,
                ) || (record.digest.shard_id != shard_id
                    && namespace_prepare_belongs_to_routed_command(
                        record,
                        requester_node_id,
                        command,
                        &record.digest.shard_id,
                        &digest,
                    )
                    && self
                        .retained_metadata_replica_context(
                            &record.digest.file_system_id,
                            &record.digest.shard_id,
                        )?
                        .is_some_and(|context| context.shard.primary_node_id == self.node_id));
                own.push(belongs);
            }
            if own.iter().any(|belongs| !belongs) {
                return Ok(DurableNamespaceRequestAdmission::Reject {
                    reason: format!(
                        "namespace request id {}/{} was already used for a different command",
                        requester_node_id, command.request_id
                    ),
                    posix_error: namespace_reconciliation_conflict(
                        command,
                        "durable operation id was already bound to a different command; reconcile the original outcome",
                    ),
                });
            }
            if !recovering {
                // A predecessor may already have persisted this exact body's
                // prepare. Rebuild only the live transfer state so the first
                // peer exchange carries bytes as it does for a solo write.
                // The durable record supplies every predicate and receipt.
                if let [record] = live.as_slice()
                    && self.namespace_execution.inline_write.resume_grouped(record)
                    && let Some(open) = record.prepared_intent.as_ref()
                    && let Some(named) =
                        crate::single_round::prepared_write_holders(&record.payload)
                {
                    // Preserve the first round's exact failure so the host can
                    // keep the caller's deadline and write-set continuation.
                    self.publish_grouped_inline_write(
                        record,
                        open,
                        named.holders.into_iter().collect(),
                    )?;
                    return self.admit_durable_namespace_request(
                        requester_node_id,
                        command,
                        shard_id,
                        true,
                        continuation,
                    );
                }
                // Decide from what those prepares record: recover them,
                // row prepares first, then admit again.
                // Each on the shard that holds it.
                let request_keys = live
                    .iter()
                    .map(|record| {
                        (
                            record.digest.shard_id.clone(),
                            requester_node_id.clone(),
                            command.request_id.clone(),
                        )
                    })
                    .collect::<BTreeSet<_>>();
                self.recover_durable_namespace_prepares_for_requests(
                    &request_keys,
                    request_keys.len(),
                    false,
                )?;
                return self.admit_durable_namespace_request(
                    requester_node_id,
                    command,
                    shard_id,
                    true,
                    continuation,
                );
            }
            let awaiting = live.last().expect("live prepares checked above");
            return Ok(DurableNamespaceRequestAdmission::Reject {
                reason: format!(
                    "namespace request {}/{} has a durable hidden prepare awaiting recovery",
                    requester_node_id, command.request_id
                ),
                posix_error: Some(namespace_prepare_outcome_unknown(awaiting)),
            });
        }
        if let Some(existing) = existing {
            return match existing.status {
                DfsNamespaceRequestStatus::Completed => {
                    let origin = crate::DfsNamespaceJobOrigin::from_request(&existing);
                    let Some(result) = existing.result else {
                        return Err(DfsError::Metadata {
                            message: format!(
                                "completed namespace request {}/{} has no durable result",
                                requester_node_id, command.request_id
                            ),
                        });
                    };
                    Ok(DurableNamespaceRequestAdmission::Replay {
                        origin,
                        created_at: existing.created_at,
                        result,
                        posix_coordination_result: existing.posix_coordination_result,
                    })
                }
                DfsNamespaceRequestStatus::Pending => {
                    Ok(DurableNamespaceRequestAdmission::Execute {
                        shard_id: existing.authority_shard_id.clone(),
                        record: existing,
                        persisted: true,
                        replaying_pending: true,
                    })
                }
            };
        }
        if history_expired {
            return Ok(DurableNamespaceRequestAdmission::Reject {
                reason: format!(
                    "namespace request {}/{} idempotency history expired or is unknown",
                    requester_node_id, command.request_id
                ),
                posix_error: namespace_reconciliation_conflict(
                    command,
                    "durable operation history expired; reconcile the authoritative namespace generation before retrying",
                ),
            });
        }

        // A new creation cannot resume the move that owns this path.
        // Reject through the existing guard before writing bookkeeping
        // under the move's retained writer; exact request replay stays above.
        if let DfsNamespaceOperation::Mkdir { path }
        | DfsNamespaceOperation::MkdirWithAttrs { path, .. }
        | DfsNamespaceOperation::MkdirAtNoLinks { path, .. }
        | DfsNamespaceOperation::MkdirAtNoLinksWithAttrs(crate::DfsMkdirAtNoLinksWithAttrs { path, .. })
        | DfsNamespaceOperation::BeginContentCopy { path, .. } = &command.operation
            && let Err(error) =
                self.ensure_path_not_in_cross_shard_flight(&command.file_system_id, path)
        {
            let error = posix_model::DfsPosixError::from(error);
            return Ok(DurableNamespaceRequestAdmission::Reject {
                reason: error.to_string(),
                posix_error: posix_model::namespace_posix_error_for(&error),
            });
        }

        let now = time::OffsetDateTime::now_utc();
        let record = DfsNamespaceRequestRecord {
            file_system_id: command.file_system_id.clone(),
            requester_node_id: requester_node_id.clone(),
            request_id: command.request_id.clone(),
            operation_id: namespace_request_operation_id(requester_node_id, &command.request_id),
            authority_shard_id: shard_id.clone(),
            operation: command.operation.clone(),
            command_digest: digest,
            status: DfsNamespaceRequestStatus::Pending,
            result: None,
            posix_coordination_result: None,
            recovery_attempts: 0,
            last_recovery_error: None,
            created_at: now,
            updated_at: now,
        };
        let persisted = !namespace_operation_can_fuse_durable_request_admission(&command.operation);
        if persisted {
            self.publish_namespace_request_record(&record)?;
        }
        Ok(DurableNamespaceRequestAdmission::Execute {
            shard_id,
            record,
            persisted,
            replaying_pending: false,
        })
    }

    pub(crate) fn publish_namespace_request_record(
        &mut self,
        record: &DfsNamespaceRequestRecord,
    ) -> Result<(), DfsError> {
        let backend = self
            .metadata_backend
            .as_ref()
            .ok_or_else(|| DfsError::Metadata {
                message: "durable namespace admission requires the current backend".into(),
            })?;
        if backend
            .get_namespace_request(&record.requester_node_id, &record.request_id)?
            .as_ref()
            == Some(record)
        {
            return Ok(());
        }
        let epoch = if let Some(control) = self.control_plane.as_mut() {
            let shard = DfsControlPlaneStore::new(control.as_mut())
                .get_metadata_shard(&record.file_system_id, &record.authority_shard_id.0)?
                .ok_or_else(|| DfsError::Metadata {
                    message: "namespace request row has no exact current assignment".into(),
                })?;
            if shard.primary_node_id != self.node_id {
                return Err(DfsError::StaleOwnerEpoch {
                    file_system_id: record.file_system_id.clone(),
                    local_node_id: self.node_id.clone(),
                    primary_node_id: shard.primary_node_id,
                    epoch: shard.epoch,
                });
            }
            shard.epoch
        } else {
            0
        };
        let scope = DfsPreparedOperationScope {
            file_system_id: record.file_system_id.clone(),
            shard_id: record.authority_shard_id.clone(),
            owner_epoch: epoch,
            operation_id: format!(
                "namespace-request-row:{}:{}",
                record.operation_id,
                sinomo_core::Id::generate()
            ),
        };
        let _execution = self.acquire_prepared_execution(&scope)?;
        self.publish_metadata_effects_on_shard(
            scope,
            Vec::new(),
            Vec::new(),
            vec![DfsPreparedMetadataEffect::PutNamespaceRequest {
                request: Box::new(record.clone()),
            }],
        )?;
        Ok(())
    }

    fn complete_durable_namespace_request(
        &mut self,
        shard_id: &DfsMetadataShardId,
        mut record: DfsNamespaceRequestRecord,
        result: DfsNamespaceResult,
        posix_coordination_result: Option<DfsPosixCoordinationResult>,
    ) -> Result<(DfsNamespaceResult, Option<DfsPosixCoordinationResult>), DfsError> {
        let completion = self
            .metadata_backend
            .as_mut()
            .ok_or_else(|| DfsError::Metadata {
                message: "routed namespace mutation lost its durable request backend".to_string(),
            })?
            .namespace_request_admission_snapshot(
                shard_id,
                &record.requester_node_id,
                &record.request_id,
            )?;
        if let Some(receipt) = completion.receipt {
            if receipt.command_digest != record.command_digest
                || receipt.file_system_id != record.file_system_id
            {
                return Err(DfsError::Metadata {
                    message: format!(
                        "namespace request receipt {}/{} conflicts with the active command",
                        record.requester_node_id, record.request_id
                    ),
                });
            }
            return Ok((receipt.result, receipt.posix_coordination_result));
        }
        if let Some(existing) = completion.request
            && existing.status == DfsNamespaceRequestStatus::Completed
        {
            let canonical_result = existing.result.ok_or_else(|| DfsError::Metadata {
                message: format!(
                    "completed namespace request {}/{} has no durable result",
                    record.requester_node_id, record.request_id
                ),
            })?;
            return Ok((canonical_result, existing.posix_coordination_result));
        }
        record.status = DfsNamespaceRequestStatus::Completed;
        record.result = Some(result.clone());
        record.posix_coordination_result = posix_coordination_result.clone();
        record.last_recovery_error = None;
        record.updated_at = time::OffsetDateTime::now_utc();
        if record.authority_shard_id != *shard_id {
            return Err(DfsError::Metadata {
                message: "namespace completion changed its recorded authority shard".into(),
            });
        }
        self.publish_namespace_request_record(&record)?;
        Ok((result, posix_coordination_result))
    }

    pub(crate) fn durable_namespace_request_completion_for_transaction(
        &self,
        transaction: &DfsNamespaceTransaction,
        shard_id: &DfsMetadataShardId,
    ) -> Option<DfsNamespaceRequestRecord> {
        let active = self.namespace_execution.request()?;
        if &active.authority_shard_id != shard_id
            || matches!(
                active.operation,
                DfsNamespaceOperation::CommitLocalEventualBatch { .. }
            )
            || !namespace_transaction_proves_operation_completed(&active.operation, transaction)
            || (matches!(
                active.operation,
                DfsNamespaceOperation::ContentReference { .. }
            ) && transaction.created_at != active.created_at)
        {
            return None;
        }
        let mut completed = active.clone();
        completed.status = DfsNamespaceRequestStatus::Completed;
        completed.result = Some(DfsNamespaceResult::Applied);
        completed.posix_coordination_result = None;
        completed.last_recovery_error = None;
        // Reference effects already carry their original durable admission
        // time in the canonical transaction. A foreground planner and normal
        // Main recovery must not restamp the SAME completed request body.
        completed.updated_at = if matches!(
            active.operation,
            DfsNamespaceOperation::ContentReference { .. }
        ) {
            transaction.created_at
        } else {
            time::OffsetDateTime::now_utc()
        };
        Some(completed)
    }

    pub(crate) fn compact_durable_namespace_request_completion_for_transaction(
        &self,
        transaction: &DfsNamespaceTransaction,
        shard_id: &DfsMetadataShardId,
    ) -> Option<DfsNamespaceRequestCompletion> {
        let active = self.namespace_execution.request()?;
        if &active.authority_shard_id != shard_id
            || !matches!(
                active.operation,
                DfsNamespaceOperation::CommitLocalEventualBatch { .. }
            )
            || !namespace_transaction_proves_operation_completed(&active.operation, transaction)
        {
            return None;
        }
        Some(DfsNamespaceRequestCompletion {
            file_system_id: active.file_system_id.clone(),
            requester_node_id: active.requester_node_id.clone(),
            request_id: active.request_id.clone(),
            operation_id: active.operation_id.clone(),
            authority_shard_id: active.authority_shard_id.clone(),
            command_digest: active.command_digest.clone(),
            transaction_id: transaction.transaction_id.clone(),
            result: DfsNamespaceResult::Applied,
            posix_coordination_result: None,
            created_at: active.created_at,
            completed_at: time::OffsetDateTime::now_utc(),
        })
    }

    fn synced_namespace_object_for_operation(
        &mut self,
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
    ) -> Result<Option<DfsObjectMetadata>, DfsError> {
        Ok(self
            .synced_namespace_objects_for_operation(file_system_id, operation)?
            .into_iter()
            .next())
    }

    fn synced_mkdir_all_paths(path: &str) -> Vec<String> {
        let Some(normalized) = posix_path::normalized_posix_path_key(path) else {
            return Vec::new();
        };
        if normalized == "/" {
            return vec![normalized];
        }
        let mut paths = Vec::new();
        let mut current = String::new();
        for part in normalized.trim_matches('/').split('/') {
            current.push('/');
            current.push_str(part);
            paths.push(current.clone());
        }
        paths
    }

    fn synced_namespace_objects_for_operation(
        &mut self,
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
    ) -> Result<Vec<DfsObjectMetadata>, DfsError> {
        if !namespace_operation_returns_synced_response_objects(operation) {
            return Ok(Vec::new());
        }
        let point_lookup_path = match operation {
            DfsNamespaceOperation::LookupPath { path, .. }
            | DfsNamespaceOperation::ReconcilePlacement { path, .. } => Some(path.as_str()),
            DfsNamespaceOperation::LookupPaths { paths } if paths.len() == 1 => {
                Some(paths[0].as_str())
            }
            _ => None,
        };
        let pinned_backend = self.metadata_backend.is_some();
        if let Some(backend) = self.metadata_backend.as_mut() {
            if let Some(path) = point_lookup_path {
                backend.begin_consistent_read_snapshot_for_path(file_system_id, path)?;
            } else {
                backend.begin_consistent_read_snapshot()?;
            }
        }
        let result =
            self.synced_namespace_objects_for_operation_from_pinned_view(file_system_id, operation);
        if pinned_backend {
            let backend = self
                .metadata_backend
                .as_mut()
                .expect("pinned metadata backend remains installed");
            if let Some(path) = point_lookup_path {
                backend.end_consistent_read_snapshot_for_path(file_system_id, path);
            } else {
                backend.end_consistent_read_snapshot();
            }
        }
        result
    }

    fn synced_namespace_objects_for_operation_from_pinned_view(
        &self,
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
    ) -> Result<Vec<DfsObjectMetadata>, DfsError> {
        let paths: Vec<String> = match operation {
            DfsNamespaceOperation::LookupPath { path, .. }
            | DfsNamespaceOperation::ReconcilePlacement { path, .. }
            | DfsNamespaceOperation::Mkdir { path }
            | DfsNamespaceOperation::MkdirWithAttrs { path, .. }
            | DfsNamespaceOperation::MkdirAtNoLinks { path, .. }
            | DfsNamespaceOperation::MkdirAtNoLinksWithAttrs(crate::DfsMkdirAtNoLinksWithAttrs { path, .. }) => {
                posix_path::normalized_posix_path_key(path)
                    .into_iter()
                    .collect()
            }
            DfsNamespaceOperation::MkdirAll { path } => Self::synced_mkdir_all_paths(path),
            DfsNamespaceOperation::LookupPaths { paths } => paths
                .iter()
                .filter_map(|path| posix_path::normalized_posix_path_key(path))
                .collect(),
            _ => return Ok(Vec::new()),
        };
        let include_hardlink_routing_hints =
            matches!(operation, DfsNamespaceOperation::LookupPaths { .. });
        let mut objects = Vec::new();
        let mut returned_object_ids = BTreeSet::new();
        let mut hardlink_target_ids = BTreeSet::new();
        for path in &paths {
            if let Some(object) = self.synced_namespace_object_for_path(file_system_id, path)? {
                if include_hardlink_routing_hints
                    && object.kind == DfsObjectKind::Hardlink
                    && let Some(target_object_id) = object.link_target_object_id.clone()
                {
                    hardlink_target_ids.insert(target_object_id);
                }
                returned_object_ids.insert(object.object_id.clone());
                objects.push(object);
            }
        }
        // A hardlink record contains only its target object id. Include the
        // immediate target, when this authority's pinned view can name it, as
        // a routing hint for metadata-less LookupPaths callers. The hint is
        // deliberately not a completeness claim: callers must route its path
        // to that path's current shard authority and validate the object id
        // before treating the target record as authoritative.
        for target_object_id in hardlink_target_ids {
            if returned_object_ids.contains(&target_object_id) {
                continue;
            }
            let Ok(Some(target)) = self.object_by_id(&target_object_id) else {
                continue;
            };
            returned_object_ids.insert(target.object_id.clone());
            objects.push(target);
        }
        Ok(objects)
    }

    /// The entry this node's authority holds at `path`, read under one
    /// consistent snapshot of the shards that answer `path`.
    pub(crate) fn pinned_namespace_object_for_path(
        &mut self,
        file_system_id: &DfsFileSystemId,
        path: &str,
    ) -> Result<Option<DfsObjectMetadata>, DfsError> {
        let pinned = self.metadata_backend.is_some();
        if let Some(backend) = self.metadata_backend.as_mut() {
            backend.begin_consistent_read_snapshot_for_path(file_system_id, path)?;
        }
        let object = self.synced_namespace_object_for_path(file_system_id, path);
        if pinned && let Some(backend) = self.metadata_backend.as_mut() {
            backend.end_consistent_read_snapshot_for_path(file_system_id, path);
        }
        object
    }

    fn synced_namespace_object_for_path(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
    ) -> Result<Option<DfsObjectMetadata>, DfsError> {
        let normalized_path = match posix_path::normalized_posix_path_key(path) {
            Some(path) => path,
            None => return Ok(None),
        };
        self.authoritative_metadata_object_for_path(file_system_id, &normalized_path)?
            .map(|object| self.object_metadata_with_receipt_locations(object))
            .transpose()
    }

    /// Serves a namespace operation routed from a replica. The local node must
    /// be the metadata-shard primary for every shard the operation touches.
    /// Lock and explicit sync operations run their typed authority/quorum
    /// protocol; ordinary mutations retain their existing response-journal
    /// catch-up path so the requester reads its own write.
    pub(crate) fn handle_namespace_request(
        &mut self,
        requester_node_id: NodeId,
        command: DfsNamespaceCommand,
    ) -> Result<NetworkedDfsServiceEvent, DfsError> {
        self.handle_namespace_request_internal(requester_node_id, command, false, true, None, None)
            .map(|(event, _)| event)
    }

    pub(crate) fn handle_staged_browser_write(
        &mut self,
        requester: NodeId,
        command: DfsNamespaceCommand,
        blob: crate::ContentStoreQuarantinedBlob,
    ) -> Result<NetworkedDfsServiceEvent, DfsError> {
        self.handle_namespace_request_internal(requester, command, false, true, None, Some(blob))
            .map(|(event, _)| event)
    }

    pub(crate) fn resume_browser_write_command(
        &mut self,
        requester: NodeId,
        command: DfsNamespaceCommand,
        digest: &DfsPreparedOperationDigest,
    ) -> Result<NetworkedDfsServiceEvent, DfsError> {
        if self
            .browser_write_prepare(&requester, &command, &digest.operation_id)?
            .as_ref()
            .map(|record| &record.digest)
            != Some(digest)
        {
            return Err(DfsError::Metadata {
                message: "path write lost its exact original prepare".into(),
            });
        }
        self.handle_namespace_request_internal(requester, command, false, true, Some(digest), None)
            .map(|(event, _)| event)
    }

    fn handle_namespace_request_internal(
        &mut self,
        requester_node_id: NodeId,
        mut command: DfsNamespaceCommand,
        recovering: bool,
        send_response: bool,
        continuation: Option<&DfsPreparedOperationDigest>,
        mut write_blob: Option<crate::ContentStoreQuarantinedBlob>,
    ) -> Result<(NetworkedDfsServiceEvent, Option<DfsPosixCoordinationResult>), DfsError> {
        if matches!(command.operation, DfsNamespaceOperation::WriteFile { .. })
            && requester_node_id != command.requesting_node_id
        {
            return Err(DfsError::Metadata {
                message: "path write requester differs from its authenticated source".into(),
            });
        }
        let _namespace_plan = self.namespace_execution.begin_independent_planning();
        // A reserved adoption comes only from the current primary of its
        // job's shard, the move's coordinator.
        if let DfsNamespaceOperation::AdoptObjectAtPath {
            source: Some(source),
            ..
        } = &command.operation
        {
            let coordinator = self
                .namespace_shards_for_exact_paths(
                    &command.file_system_id,
                    [source.binding.job_root.as_str()],
                )?
                .into_iter()
                .next()
                .map(|shard| shard.primary_node_id);
            if coordinator.as_ref() != Some(&requester_node_id)
                || command.requesting_node_id != requester_node_id
            {
                return Err(DfsError::Metadata {
                    message: "source adoption requester is not its original coordinator".into(),
                });
            }
        }
        let placement = match self.namespace_execution.placement.take() {
            Some(crate::placement::PlacementAdmission::Namespace(cut))
                if requester_node_id == command.requesting_node_id && cut.command == command =>
            {
                Some(cut)
            }
            _ => None,
        };
        let request_id = command.request_id.clone();
        let trace_started = Instant::now();
        let trace_operation = dfs_namespace_operation_trace_label(&command.operation);
        let trace_involved_paths = command.operation.involved_paths().len();
        let mut trace_affected_ms = 0;
        let mut trace_affected_shards = 0;
        let mut trace_admission_ms = 0;
        let mut trace_execute_ms = 0;
        let mut trace_completion_ms = 0;
        let mut affected_shard_ids: Vec<DfsMetadataShardId> = Vec::new();
        let mut journal_recipient_shard_ids = BTreeSet::<DfsMetadataShardId>::new();
        let read_only_lookup = matches!(
            &command.operation,
            DfsNamespaceOperation::MetadataQuery { .. }
                | DfsNamespaceOperation::PollNamespaceChanges { .. }
                | DfsNamespaceOperation::LookupPath { .. }
                | DfsNamespaceOperation::LookupPaths { .. }
        );
        if !read_only_lookup {
            // Mutation lanes retain the existing availability behavior: an
            // exact completed handoff can rebind the durable writer before
            // authority planning. Lookups are observation-only. In
            // particular, a stale same-shard-id stamp must reach the complete
            // affected-shard comparison below without first clearing a
            // durable handoff fence or running rebind hydration/recovery.
            for expected in &command.authority_shards {
                tracing::trace!(
                    target: "sinomo.dfs.perf",
                    node = %self.node_id,
                    request = %request_id,
                    operation = %trace_operation,
                    stamped_fs = %expected.file_system_id,
                    stamped_shard = %expected.shard_id,
                    phase = "before-rebind",
                    "namespace request prologue"
                );
                self.rebind_completed_local_metadata_shard_membership_handoff_if_frozen(expected)?;
                tracing::trace!(
                    target: "sinomo.dfs.perf",
                    node = %self.node_id,
                    request = %request_id,
                    operation = %trace_operation,
                    stamped_fs = %expected.file_system_id,
                    stamped_shard = %expected.shard_id,
                    phase = "after-rebind",
                    "namespace request prologue"
                );
            }
        }
        // The authority the requester should retry against when this node is
        // not the shard primary (the requester routed on a stale shard view).
        let mut authority_redirect: Option<NodeId> = None;
        let mut durable_replay = false;
        let mut posix_coordination_result = None;
        // The guards that refuse this request report themselves here; a job
        // step's request refused as busy is recorded on them below.
        let refusal_scope = crate::maintenance::guard_waits::DfsGuardRefusalScope::enter();
        let result = if let Err(error) = validate_namespace_operation_id(&command.request_id) {
            DfsNamespaceResult::Rejected {
                reason: error.to_string(),
                posix_error: None,
                current_primary_node_id: None,
            }
        } else if command.authority_shards.is_empty() && !recovering {
            DfsNamespaceResult::Rejected {
                reason: "current network namespace requests require an exact authority stamp"
                    .into(),
                posix_error: None,
                current_primary_node_id: None,
            }
        } else if requester_node_id != command.requesting_node_id {
            DfsNamespaceResult::Rejected {
                reason: format!(
                    "namespace request requester mismatch: frame source {}, payload requester {}",
                    requester_node_id, command.requesting_node_id
                ),
                posix_error: None,
                current_primary_node_id: None,
            }
        } else if let DfsNamespaceOperation::AdvisoryLock { command, .. } = &command.operation
            && !crate::posix::locks::advisory_lock_command_belongs_to_node(
                command,
                &requester_node_id,
            )
        {
            DfsNamespaceResult::Rejected {
                reason: format!(
                    "advisory-lock command is not owned by authenticated requester {requester_node_id}"
                ),
                posix_error: None,
                current_primary_node_id: None,
            }
        } else if let Some(reason) =
            self.job_phase_coordinator_rejection(&command, &requester_node_id)?
        {
            DfsNamespaceResult::Rejected {
                reason,
                posix_error: None,
                current_primary_node_id: None,
            }
        } else if let Err(error) =
            self.ensure_namespace_operation_not_reserved_by_directory_move(&command.operation)
        {
            DfsNamespaceResult::Rejected {
                reason: error.to_string(),
                posix_error: posix_model::namespace_posix_error_for(&error),
                current_primary_node_id: None,
            }
        } else {
            let affected_started = Instant::now();
            tracing::trace!(
                target: "sinomo.dfs.perf",
                node = %self.node_id,
                request = %request_id,
                operation = %trace_operation,
                phase = "before-affected-shards",
                "namespace request prologue"
            );
            let affected = self
                .metadata_shard_config_snapshot(&command.file_system_id)
                .and_then(|snapshot| {
                    let snapshot = snapshot.unwrap_or_default();
                    let affected = self.namespace_operation_effect_authority_shards_from_snapshot(
                        &command.file_system_id,
                        &command.operation,
                        &snapshot,
                    )?;
                    Ok((snapshot, affected))
                });
            tracing::trace!(
                target: "sinomo.dfs.perf",
                node = %self.node_id,
                request = %request_id,
                operation = %trace_operation,
                phase = "after-affected-shards",
                "namespace request prologue"
            );
            match affected {
                Err(error) => {
                    trace_affected_ms = affected_started.elapsed().as_millis();
                    DfsNamespaceResult::Rejected {
                        reason: error.to_string(),
                        posix_error: None,
                        current_primary_node_id: None,
                    }
                }
                Ok((mut shard_snapshot, mut shards)) => {
                    trace_affected_ms = affected_started.elapsed().as_millis();
                    trace_affected_shards = shards.len();
                    if !recovering
                        && !namespace_authority_shards_match(&command.authority_shards, &shards)
                        && self.refresh_control_plane_latest().is_ok()
                        && let Ok(Some(refreshed_snapshot)) =
                            self.metadata_shard_config_snapshot(&command.file_system_id)
                        && let Ok(refreshed) = self
                            .namespace_operation_effect_authority_shards_from_snapshot(
                                &command.file_system_id,
                                &command.operation,
                                &refreshed_snapshot,
                            )
                    {
                        // A long-lived lane can trail the sender's committed
                        // view. Refresh once before rejecting; matching stamps
                        // stay on the no-refresh hot path.
                        shard_snapshot = refreshed_snapshot;
                        shards = refreshed;
                        trace_affected_ms = affected_started.elapsed().as_millis();
                        trace_affected_shards = shards.len();
                    }
                    if !recovering
                        && !namespace_authority_shards_match(&command.authority_shards, &shards)
                    {
                        let current_primary_node_id = Self::namespace_operation_dispatch_shard(
                            &command.file_system_id,
                            &command.operation,
                            &shards,
                        )
                        .ok()
                        .flatten()
                        .map(|shard| shard.primary_node_id);
                        #[cfg(test)]
                        if command.authority_shards.iter().any(|stamp| {
                            shards.iter().any(|current| {
                                current.file_system_id == stamp.file_system_id
                                    && current.shard_id == stamp.shard_id
                                    && current.epoch < stamp.epoch
                            })
                        }) {
                            stamp_ahead_test::note_refusal(&self.node_id);
                        }
                        DfsNamespaceResult::Rejected {
                            reason: format!(
                                "namespace authority shard stamp does not match the receiver's current affected shard configurations: stamped {:?}, current {:?}",
                                command.authority_shards, shards
                            ),
                            posix_error: None,
                            current_primary_node_id,
                        }
                    } else {
                        // Response batches may only carry shards this node is
                        // primary for; foreign halves of coordinated operations
                        // are synced from their own primaries.
                        affected_shard_ids = shards
                            .iter()
                            .filter(|shard| shard.primary_node_id == self.node_id)
                            .map(|shard| DfsMetadataShardId::new(shard.shard_id.clone()))
                            .collect();
                        // Only the requester's own replicas are fed by them.
                        journal_recipient_shard_ids = shards
                            .iter()
                            .filter(|shard| {
                                shard.primary_node_id == self.node_id
                                    && crate::service_routed_journal::shard_lists_node(
                                        shard,
                                        &command.requesting_node_id,
                                    )
                            })
                            .map(|shard| DfsMetadataShardId::new(shard.shard_id.clone()))
                            .collect();
                        let foreign_shard = shards
                            .iter()
                            .find(|shard| shard.primary_node_id != self.node_id)
                            .cloned();
                        // The durable reservation outlives a departed
                        // foreground claim. Park before admitting any
                        // effects, so a conflicting caller never drives
                        // another write's recovery while holding the lane.
                        let observation = read_only_lookup
                            || matches!(
                                command.operation,
                                DfsNamespaceOperation::FileSync { .. }
                                    | DfsNamespaceOperation::DirectorySync { .. }
                            );
                        if (observation || self.read_handoff.host_reruns)
                            && let Some(backend) = self.metadata_backend.as_ref()
                        {
                            let preparing_content = matches!(
                                self.namespace_execution.inline_write,
                                crate::inline_preparation::InlineWrite::Candidate(_)
                            );
                            for shard in shards.iter().filter(|s| {
                                s.primary_node_id == self.node_id
                                    && (!read_only_lookup || s.epoch > 1)
                            }) {
                                let blocked = || {
                                    backend.prepared_write_blocks_namespace(
                                        shard,
                                        &command,
                                        preparing_content,
                                    )
                                };
                                if blocked()? {
                                    if self.read_handoff.host_reruns
                                        && let Some((scheduler, configuration)) =
                                            self.write_reservation_wait_sources()
                                    {
                                        // The separate read projection can
                                        // advance between lookup and subscribe.
                                        let publication = scheduler.publications.subscribe();
                                        if !blocked()? {
                                            continue;
                                        }
                                        self.namespace_execution.reservation_wait = Some(
                                            crate::inline_preparation::InlineWait::Reservation {
                                                publication,
                                                configuration,
                                                _scheduler: scheduler,
                                            },
                                        );
                                    }
                                    return Err(DfsError::Busy {
                                        path: command
                                            .operation
                                            .routing_path()
                                            .unwrap_or("/")
                                            .to_owned(),
                                    });
                                }
                            }
                        }
                        // Finish generic pending receipts left by older
                        // placement callers, without creating new ones on the
                        // normal desired-state reconciliation path.
                        let mut durable_admission =
                            if (namespace_operation_uses_durable_request_admission(
                                &command.operation,
                            ) || (recovering
                                && matches!(
                                    &command.operation,
                                    DfsNamespaceOperation::ReconcilePlacement { .. }
                                )))
                                && !affected_shard_ids.is_empty()
                            {
                                let shard_id = affected_shard_ids
                                    .iter()
                                    .min()
                                    .expect("non-empty affected shard ids")
                                    .clone();
                                let admission_started = Instant::now();
                                tracing::trace!(
                                    target: "sinomo.dfs.perf",
                                    node = %self.node_id,
                                    request = %request_id,
                                    operation = %trace_operation,
                                    phase = "before-durable-admission",
                                    "namespace request prologue"
                                );
                                let admission = match self.admit_durable_namespace_request(
                                    &requester_node_id,
                                    &mut command,
                                    shard_id,
                                    recovering,
                                    continuation,
                                ) {
                                    // The request row's own commit can be left
                                    // unknown. That is the requester's answer:
                                    // it retries the same id, and admission
                                    // answers from the row once it commits.
                                    Err(error) if error.is_commit_outcome_unknown() => {
                                        let error = posix_model::DfsPosixError::from(error);
                                        DurableNamespaceRequestAdmission::Reject {
                                            reason: error.to_string(),
                                            posix_error: posix_model::namespace_posix_error_for(
                                                &error,
                                            ),
                                        }
                                    }
                                    admission => admission?,
                                };
                                tracing::trace!(
                                    target: "sinomo.dfs.perf",
                                    node = %self.node_id,
                                    request = %request_id,
                                    operation = %trace_operation,
                                    phase = "after-durable-admission",
                                    "namespace request prologue"
                                );
                                trace_admission_ms = admission_started.elapsed().as_millis();
                                Some(admission)
                            } else {
                                None
                            };
                        let mut _content_copy_begin_owner = None;
                        if matches!(
                            &durable_admission,
                            Some(DurableNamespaceRequestAdmission::Execute { .. })
                        ) && let (DfsNamespaceOperation::BeginContentCopy { path, .. }, [shard]) =
                            (&command.operation, shards.as_slice())
                            && shard.primary_node_id == self.node_id
                        {
                            // Preserve canonical Replay/Reject before any new
                            // writer wait. An executing caller can queue while
                            // the normal recovery owner completes this SAME Begin.
                            let rejoin_started = Instant::now();
                            let Some(DurableNamespaceRequestAdmission::Execute {
                                shard_id,
                                record,
                                ..
                            }) = durable_admission.as_ref()
                            else {
                                unreachable!("executing Begin admission checked above");
                            };
                            if shard_id.0 != shard.shard_id
                                || record.authority_shard_id != *shard_id
                                || record.file_system_id != command.file_system_id
                            {
                                return Err(DfsError::Metadata {
                                    message:
                                        "content copy admission changed its recorded shard scope"
                                            .into(),
                                });
                            }
                            let scope = DfsPreparedOperationScope {
                                file_system_id: record.file_system_id.clone(),
                                shard_id: shard_id.clone(),
                                owner_epoch: shard.epoch,
                                operation_id: record.operation_id.clone(),
                            };
                            let mut path_guard = self.ensure_path_not_in_cross_shard_flight(
                                &command.file_system_id,
                                path,
                            );
                            if path_guard.is_ok() {
                                _content_copy_begin_owner =
                                    self.acquire_prepared_execution(&scope)?;
                                // Admission may have waited behind another real
                                // move. Its retained writer still requires the
                                // same normal Busy check before physical refresh.
                                path_guard = self.ensure_path_not_in_cross_shard_flight(
                                    &command.file_system_id,
                                    path,
                                );
                            }
                            durable_admission = Some(match path_guard {
                                Err(error) => {
                                    let error = posix_model::DfsPosixError::from(error);
                                    DurableNamespaceRequestAdmission::Reject {
                                        reason: error.to_string(),
                                        posix_error: posix_model::namespace_posix_error_for(&error),
                                    }
                                }
                                Ok(()) => {
                                    self.metadata_backend
                                        .as_mut()
                                        .ok_or_else(|| DfsError::Metadata {
                                            message:
                                                "content copy admission requires durable metadata"
                                                    .into(),
                                        })?
                                        .refresh_metadata_shard_attestation_view(&scope.shard_id)?;
                                    // Reuse the exact original admission parser;
                                    // completed recovery returns its immutable
                                    // Begin response rather than a newer job DTO.
                                    self.admit_durable_namespace_request(
                                        &requester_node_id,
                                        &mut command,
                                        scope.shard_id,
                                        recovering,
                                        None,
                                    )?
                                }
                            });
                            trace_admission_ms += rejoin_started.elapsed().as_millis();
                        }
                        match durable_admission {
                            Some(DurableNamespaceRequestAdmission::Replay {
                                result,
                                posix_coordination_result: replayed_coordination_result,
                                origin,
                                created_at,
                            }) => {
                                durable_replay = true;
                                posix_coordination_result = replayed_coordination_result;
                                if matches!(result, DfsNamespaceResult::Applied) {
                                    self.record_replayed_request_job_answers(
                                        &command.file_system_id,
                                        &command.operation,
                                        &origin,
                                        created_at,
                                    )
                                    .map_err(dfs_error_from_posix_namespace_sync)?;
                                }
                                result
                            }
                            Some(DurableNamespaceRequestAdmission::Reject {
                                reason,
                                posix_error,
                            }) => {
                                durable_replay = true;
                                DfsNamespaceResult::Rejected {
                                    reason,
                                    posix_error,
                                    current_primary_node_id: None,
                                }
                            }
                            Some(DurableNamespaceRequestAdmission::Execute {
                                persisted: false,
                                replaying_pending: false,
                                ..
                            }) if self.control_plane.is_some()
                                && shards.len() != 1
                                && matches!(
                                    &command.operation,
                                    DfsNamespaceOperation::CommitLocalEventualBatch { .. }
                                ) =>
                            {
                                // A fresh atomic batch cannot span physical
                                // writers. Reject before publishing even a
                                // request completion; retained outcomes and
                                // pending recovery were handled separately.
                                let DfsNamespaceOperation::CommitLocalEventualBatch {
                                    transaction,
                                    ..
                                } = &command.operation
                                else {
                                    unreachable!()
                                };
                                DfsNamespaceResult::Rejected {
                                    reason: format!(
                                        "clustered local-eventual batch {} must resolve to exactly one metadata shard, found [{}]",
                                        transaction.transaction_id,
                                        shards
                                            .iter()
                                            .map(|shard| shard.shard_id.as_str())
                                            .collect::<Vec<_>>()
                                            .join(", "),
                                    ),
                                    posix_error: None,
                                    current_primary_node_id: None,
                                }
                            }
                            mut durable_execute => {
                                // A request whose earlier runs only yielded
                                // reads runs again as the fresh request it was:
                                // its pending row records no execution yet.
                                if let Some(DurableNamespaceRequestAdmission::Execute {
                                    record,
                                    replaying_pending,
                                    ..
                                }) = durable_execute.as_mut()
                                    && *replaying_pending
                                    && self.read_yield_fresh_requests.contains(&(
                                        record.requester_node_id.clone(),
                                        record.request_id.clone(),
                                    ))
                                {
                                    *replaying_pending = false;
                                }
                                let replaying_pending_request = durable_execute.as_ref().and_then(
                                    |admission| match admission {
                                        DurableNamespaceRequestAdmission::Execute {
                                            record,
                                            replaying_pending: true,
                                            ..
                                        } => Some(record.clone()),
                                        DurableNamespaceRequestAdmission::Execute { .. }
                                        | DurableNamespaceRequestAdmission::Replay { .. }
                                        | DurableNamespaceRequestAdmission::Reject { .. } => None,
                                    },
                                );
                                self.namespace_execution.begin_request(
                                    durable_execute.as_ref().and_then(
                                        |admission| match admission {
                                            DurableNamespaceRequestAdmission::Execute {
                                                record,
                                                ..
                                            } => Some(record.clone()),
                                            DurableNamespaceRequestAdmission::Replay { .. }
                                            | DurableNamespaceRequestAdmission::Reject { .. } => {
                                                None
                                            }
                                        },
                                    ),
                                );
                                let execute_started = Instant::now();
                                let same_node_cross_shard_rename = foreign_shard.is_none()
                                    && shards.len() > 1
                                    && matches!(
                                        &command.operation,
                                        DfsNamespaceOperation::Rename { .. }
                                    );
                                let previous_operation_context =
                                    if foreign_shard.is_none() && !same_node_cross_shard_rename {
                                        self.replace_namespace_operation_context(
                                            command.file_system_id.clone(),
                                            shard_snapshot.clone(),
                                        )
                                    } else {
                                        // Cross-shard coordinators explicitly
                                        // refresh authority and may pump nested
                                        // requests while settling. They must never
                                        // inherit an outer local planning snapshot.
                                        self.namespace_execution.replace_context(None)
                                    };
                                self.namespace_execution.inline_write.restrict_to_fresh(
                                    &command,
                                    continuation.is_none()
                                        && !recovering
                                        && shards.len() == 1
                                        && matches!(
                                            durable_execute.as_ref(),
                                            Some(DurableNamespaceRequestAdmission::Execute {
                                                persisted: false,
                                                replaying_pending: false,
                                                ..
                                            })
                                        ),
                                );
                                let resumed_write = if foreign_shard.is_none() {
                                    continuation.map(|digest| {
                                        self.resume_browser_write_at_owner(
                                            &requester_node_id,
                                            &command,
                                            digest,
                                        )
                                    })
                                } else {
                                    None
                                };
                                let outcome = match (&foreign_shard, &mut command.operation) {
                                    (
                                        None,
                                        DfsNamespaceOperation::PollNamespaceChanges { request },
                                    ) => match (shards.first(), self.metadata_backend.as_ref()) {
                                        (Some(shard), Some(backend)) => {
                                            crate::poll_dfs_namespace_changes(
                                                backend.as_ref(),
                                                &request.cursor,
                                                shard,
                                                &request.root_path,
                                            )
                                            .map(|batch| {
                                                Some(DfsPosixCoordinationResult::NamespaceChanges(
                                                    DfsNamespaceChangePollResponse { batch },
                                                ))
                                            })
                                            .map_err(posix_model::DfsPosixError::from)
                                        }
                                        (None, _) => Err(posix_model::DfsPosixError::Dfs(
                                            DfsError::Distributed {
                                                message: format!(
                                                    "namespace change poll for shard {} has no current authority configuration",
                                                    request.cursor.shard_id.0
                                                ),
                                            },
                                        )),
                                        (_, None) => Err(posix_model::DfsPosixError::Dfs(
                                            DfsError::Metadata {
                                                message: format!(
                                                    "metadata primary {} has no resident backend for namespace change shard {}",
                                                    self.node_id, request.cursor.shard_id.0
                                                ),
                                            },
                                        )),
                                    },
                                    (
                                        None,
                                        DfsNamespaceOperation::CommitLocalEventualBatch {
                                            transaction,
                                            writes,
                                        },
                                    ) => {
                                        if self.control_plane.is_some() && shards.len() != 1 {
                                            let shard_ids = shards
                                                .iter()
                                                .map(|shard| shard.shard_id.as_str())
                                                .collect::<Vec<_>>()
                                                .join(", ");
                                            Err(posix_model::DfsPosixError::Dfs(
                                                DfsError::Distributed {
                                                    message: format!(
                                                        "clustered local-eventual batch {} must resolve to exactly one metadata shard, found [{}]",
                                                        transaction.transaction_id, shard_ids
                                                    ),
                                                },
                                            ))
                                        } else {
                                            let placeholder = DfsNamespaceTransaction {
                                                content_reference_identity: None,
                                                extension_expectations: Vec::new(),
                                                contribution_digest: None,
                                                file_version_pins: None,
                                                transaction_id: transaction.transaction_id.clone(),
                                                file_system_id: transaction.file_system_id.clone(),
                                                objects: Vec::new(),
                                                versions: Vec::new(),
                                                advisory_lock_states: Vec::new(),
                                                created_at: transaction.created_at,
                                            };
                                            let transaction =
                                                std::mem::replace(transaction, placeholder);
                                            let writes = std::mem::take(writes);
                                            self.apply_local_eventual_batch_commit(
                                                &requester_node_id,
                                                transaction,
                                                writes,
                                                shards.first().cloned(),
                                            )
                                            .map(
                                                |mutated| {
                                                    durable_replay = !mutated;
                                                    None
                                                },
                                            )
                                        }
                                    }
                                    (
                                        None,
                                        operation @ DfsNamespaceOperation::AbortPendingWrite {
                                            ..
                                        },
                                    ) => self
                                        .abort_routed_pending_write(
                                            &requester_node_id,
                                            &command.file_system_id,
                                            operation,
                                        )
                                        .map(|intent| {
                                            Some(DfsPosixCoordinationResult::AbortedWriteIntent(
                                                Box::new(intent),
                                            ))
                                        })
                                        .map_err(posix_model::DfsPosixError::from),
                                    (foreign, DfsNamespaceOperation::Rename { from, to })
                                        if foreign.is_some() || same_node_cross_shard_rename =>
                                    {
                                        // Sharing a Main node does not merge the
                                        // physical shard writers or journal cuts.
                                        self.namespace_coordinator_dispatch_rename_with_pending_replay(
                                            &command.file_system_id,
                                            from,
                                            to,
                                            replaying_pending_request.as_ref(),
                                        )
                                        .map(|()| None)
                                    }
                                    (
                                        None,
                                        DfsNamespaceOperation::WriteFile {
                                            path,
                                            bytes,
                                            expected,
                                        },
                                    ) => resumed_write
                                        .unwrap_or_else(|| {
                                            self.write_browser_file_at_owner(
                                                &requester_node_id,
                                                &request_id,
                                                path,
                                                bytes,
                                                write_blob.take(),
                                                expected.as_ref(),
                                            )
                                        })
                                        .map(Some),
                                    (None, DfsNamespaceOperation::MetadataQuery { query }) => self
                                        .serve_metadata_query_for_requester(
                                            query,
                                            &requester_node_id,
                                        )
                                        .map(DfsPosixCoordinationResult::MetadataQuery)
                                        .map(Some)
                                        .map_err(posix_model::DfsPosixError::from),
                                    (
                                        None,
                                        operation @ DfsNamespaceOperation::ReconcilePlacement {
                                            ..
                                        },
                                    ) if placement.is_some() => self
                                        .ensure_namespace_operation_not_reserved_by_directory_move(
                                            operation,
                                        )
                                        .and_then(|()| {
                                            self.execute_namespace_operation_local_with_placement(
                                                operation, placement,
                                            )
                                        })
                                        .map(|()| None),
                                    (None, operation) => {
                                        self.execute_posix_coordination_operation_local(operation)
                                    }
                                    (
                                        Some(_),
                                        DfsNamespaceOperation::Hardlink {
                                            existing_path,
                                            link_path,
                                        },
                                    ) => self
                                        .namespace_coordinator_dispatch_hardlink(
                                            &command.file_system_id,
                                            existing_path,
                                            link_path,
                                        )
                                        .map(|()| None),
                                    (Some(shard), _) => {
                                        authority_redirect = Some(shard.primary_node_id.clone());
                                        Err(posix_model::DfsPosixError::Dfs(
                                            DfsError::Distributed {
                                                message: format!(
                                                    "node {} is not the metadata primary for shard {} (primary {}, epoch {})",
                                                    self.node_id,
                                                    shard.shard_id,
                                                    shard.primary_node_id,
                                                    shard.epoch
                                                ),
                                            },
                                        ))
                                    }
                                };
                                self.restore_namespace_operation_context(
                                    previous_operation_context,
                                );
                                let durability = self.namespace_execution.finish_request();
                                let durable_prepare_recorded = durability.prepare_recorded;
                                let durable_job_recorded = durability.job_recorded;
                                if self.namespace_execution.inline_write.is_yielded() {
                                    // The host still owns the original request. Leave
                                    // both the Pending row and terminal result untouched.
                                    debug_assert!(
                                        !durable_prepare_recorded && !durable_job_recorded
                                    );
                                    return Err(DfsError::Distributed {
                                        message: "owner write awaiting local content".into(),
                                    });
                                }
                                // An interrupted handoff can leave only the immutable
                                // binding. A changed body must not write a Pending row
                                // or completion over the rightful caller's ID.
                                if matches!(
                                    self.namespace_execution.inline_write,
                                    crate::inline_preparation::InlineWrite::BindingConflict
                                ) {
                                    self.namespace_execution.inline_write = Default::default();
                                    if !durable_prepare_recorded
                                        && !durable_job_recorded
                                        && matches!(
                                            durable_execute.as_ref(),
                                            Some(DurableNamespaceRequestAdmission::Execute {
                                                persisted: false,
                                                replaying_pending: false,
                                                ..
                                            })
                                        )
                                    {
                                        durable_execute = None;
                                    }
                                }
                                trace_execute_ms = execute_started.elapsed().as_millis();
                                // A fresh Busy before any effect is a rejected
                                // operation, not permission to execute it later.
                                // Older pending requests and actual prepare/job
                                // owners retain their existing recovery contract.
                                let fresh_busy_rejection = !durable_prepare_recorded
                                    && !durable_job_recorded
                                    && matches!(
                                        &durable_execute,
                                        Some(DurableNamespaceRequestAdmission::Execute {
                                            replaying_pending: false,
                                            ..
                                        })
                                    )
                                    && matches!(
                                        &outcome,
                                        Err(posix_model::DfsPosixError::Dfs(DfsError::Busy { .. }))
                                    );
                                // A run that yielded a read and recorded no
                                // prepare or job took no effect: the host runs
                                // the request again with the read's answer, so
                                // this run records neither a pending request nor
                                // an outcome.
                                let read_yield_without_effects = !durable_prepare_recorded
                                    && !durable_job_recorded
                                    && matches!(
                                        self.remote_namespace_phase.as_deref(),
                                        Some(crate::source_adoption::RemoteNamespacePhase::ReadAtPrimary(_))
                                    );
                                if let Some(DurableNamespaceRequestAdmission::Execute {
                                    record,
                                    replaying_pending,
                                    ..
                                }) = durable_execute.as_ref()
                                {
                                    let key = (
                                        record.requester_node_id.clone(),
                                        record.request_id.clone(),
                                    );
                                    if read_yield_without_effects && !*replaying_pending {
                                        self.read_yield_fresh_requests.insert(key);
                                    } else {
                                        self.read_yield_fresh_requests.remove(&key);
                                    }
                                }
                                // A request that waits for another driver's
                                // step of its job, or for another request's
                                // job at its paths to end, stays pending.
                                let awaits_job = matches!(
                                    self.remote_namespace_phase.as_deref(),
                                    Some(
                                        crate::source_adoption::RemoteNamespacePhase::AwaitJobStepClaim(_)
                                            | crate::source_adoption::RemoteNamespacePhase::AwaitJobEnd(_)
                                    )
                                );
                                let retryable_error = read_yield_without_effects
                                    || awaits_job
                                    || (!fresh_busy_rejection
                                        && outcome.as_ref().err().is_some_and(|error| {
                                            namespace_execution_must_remain_pending(
                                                error,
                                                durable_prepare_recorded,
                                                durable_job_recorded,
                                            )
                                        }));
                                // Native write openings already retain the exact bytes, owner,
                                // and original condition. Writing another Pending row here can
                                // overlap that prepare and obscure its typed unknown outcome.
                                let has_write_opening = match (&command.operation, &outcome) {
                                    (
                                        DfsNamespaceOperation::WriteFile { .. },
                                        Err(posix_model::DfsPosixError::Dfs(
                                            DfsError::MetadataCommitOutcomeUnknown {
                                                operation_id,
                                                ..
                                            },
                                        )),
                                    ) => self
                                        .browser_write_prepare(
                                            &requester_node_id,
                                            &command,
                                            operation_id.as_str(),
                                        )?
                                        .is_some(),
                                    _ => false,
                                };
                                if retryable_error
                                    && !read_yield_without_effects
                                    && !has_write_opening
                                    && !durable_prepare_recorded
                                    && let Some(DurableNamespaceRequestAdmission::Execute {
                                        shard_id,
                                        record,
                                        persisted: false,
                                        ..
                                    }) = durable_execute.as_ref()
                                {
                                    if record.authority_shard_id != *shard_id {
                                        return Err(DfsError::Metadata {
                                            message: "deferred admission changed its actual shard"
                                                .into(),
                                        });
                                    }
                                    self.publish_namespace_request_record(record)?;
                                }
                                let mut operation_result = match outcome {
                                    Ok(coordination_result) => {
                                        posix_coordination_result = coordination_result;
                                        DfsNamespaceResult::Applied
                                    }
                                    Err(error) => DfsNamespaceResult::Rejected {
                                        current_primary_node_id: authority_redirect.or_else(|| {
                                            namespace_rejection_current_primary(&error)
                                        }),
                                        posix_error: posix_model::namespace_posix_error_for(&error),
                                        reason: error.to_string(),
                                    },
                                };
                                if let Some(DurableNamespaceRequestAdmission::Execute {
                                    shard_id,
                                    record,
                                    ..
                                }) = durable_execute
                                    && !retryable_error
                                    && !matches!(posix_coordination_result, Some(DfsPosixCoordinationResult::FileWriteNeedsPathResolution))
                                {
                                    let completion_started = Instant::now();
                                    // A successful request-owned prepare
                                    // commits its terminal record or compact
                                    // receipt atomically with the namespace
                                    // transaction. Reopening every retained
                                    // shard to rediscover that same evidence
                                    // is redundant and can scan large journal
                                    // tails. Errors after a durable prepare
                                    // remain retryable above and never enter
                                    // this fast path.
                                    let completion_was_fused =
                                        namespace_result_was_fused_into_committed_prepare(
                                            durable_prepare_recorded,
                                            &operation_result,
                                        );
                                    if !completion_was_fused {
                                        let (canonical_result, canonical_coordination_result) =
                                            self.complete_durable_namespace_request(
                                                &shard_id,
                                                record,
                                                operation_result.clone(),
                                                posix_coordination_result.clone(),
                                            )?;
                                        operation_result = canonical_result;
                                        posix_coordination_result = canonical_coordination_result;
                                    }
                                    trace_completion_ms = completion_started.elapsed().as_millis();
                                }
                                operation_result
                            }
                        }
                    }
                }
            }
        };
        let refusing_guards = refusal_scope.finish();
        if !recovering
            && !refusing_guards.is_empty()
            && matches!(
                &result,
                DfsNamespaceResult::Rejected {
                    posix_error: Some(crate::DfsNamespacePosixError::Busy { .. }),
                    ..
                }
            )
            && crate::maintenance::guard_waits::refusal_is_awaited(&command.operation)
        {
            self.record_busy_refusal(&requester_node_id, &command, refusing_guards);
        }
        // A crash may follow durable pin publication but precede the local
        // repair queue handoff. Replaying its receipt re-emits only work whose
        // current root and authority remain valid; it never recreates a pin.
        if durable_replay
            && matches!(result, DfsNamespaceResult::Applied)
            && let DfsNamespaceOperation::ContentReference { request } = &command.operation
        {
            // A reconciled owner changes the repair index, which wakes the
            // primary's executor.
            self.reconcile_file_history_repair_root(
                &request.identity.object_id,
                &request.identity.version,
            )?;
        }
        if let (DfsNamespaceOperation::WriteFile {path,..}, DfsNamespaceResult::Applied, Some(DfsPosixCoordinationResult::FileWritten(receipt))) =
            (&command.operation,&result,&posix_coordination_result) {
            self.finish_owner_write_content(&command.file_system_id,path,receipt)?;
        }
        let mutates_metadata = !durable_replay
            && !matches!(
                &command.operation,
                DfsNamespaceOperation::WriteFile { .. } |
                // Managed placement records each actual metadata write via
                // committed work; polling its progress is not an authored edge.
                DfsNamespaceOperation::ReconcilePlacement { .. }
                    | DfsNamespaceOperation::MetadataQuery { .. }
                    | DfsNamespaceOperation::PollNamespaceChanges { .. }
                    | DfsNamespaceOperation::LookupPath { .. }
                    | DfsNamespaceOperation::LookupPaths { .. }
                    | DfsNamespaceOperation::AdvisoryLock { .. }
                    | DfsNamespaceOperation::FileSync { .. }
                    | DfsNamespaceOperation::DirectorySync { .. }
            );
        if mutates_metadata && matches!(result, DfsNamespaceResult::Applied) {
            self.record_message_committed_work(DfsMessageCommittedWork {
                publish_metadata: true,
                repair_maintenance: false,
                namespace_maintenance: false,
                metadata_replica_progress: false,
                metadata_materialization: false,
                semantic_changes: false,
            });
        }
        let journal_started = Instant::now();
        let mut metadata_journal_has_more = false;
        let metadata_journal_batches = if command.include_metadata_journal_batches
            && matches!(result, DfsNamespaceResult::Applied)
            && namespace_operation_should_replay_journal_batches(&command.operation)
        {
            let mut batches = Vec::new();
            for shard_id in affected_shard_ids
                .iter()
                .filter(|shard_id| journal_recipient_shard_ids.contains(shard_id))
            {
                let after_sequence = command
                    .metadata_journal_after_sequences
                    .iter()
                    .find(|cursor| &cursor.shard_id == shard_id)
                    .map(|cursor| cursor.after_sequence)
                    .unwrap_or(0);
                let mut shard_batches = self.metadata_journal_batches_for_shard_since_limited(
                    shard_id,
                    &command.requesting_node_id,
                    crate::service_trace::dfs_namespace_operation_trace_label(&command.operation),
                    after_sequence,
                    DFS_ROUTED_NAMESPACE_RESPONSE_JOURNAL_BATCH_LIMIT.saturating_add(1),
                    DFS_ROUTED_NAMESPACE_RESPONSE_JOURNAL_ENTRY_LIMIT,
                    DFS_ROUTED_NAMESPACE_RESPONSE_JOURNAL_BYTE_LIMIT,
                )?;
                if shard_batches.len() > DFS_ROUTED_NAMESPACE_RESPONSE_JOURNAL_BATCH_LIMIT {
                    metadata_journal_has_more = true;
                    shard_batches.truncate(DFS_ROUTED_NAMESPACE_RESPONSE_JOURNAL_BATCH_LIMIT);
                }
                batches.extend(shard_batches);
            }
            batches
        } else {
            Vec::new()
        };
        let trace_journal_ms = journal_started.elapsed().as_millis();
        let trace_journal_batches = metadata_journal_batches.len();
        let sync_started = Instant::now();
        let synced_path_objects = if matches!(result, DfsNamespaceResult::Applied)
            && namespace_request_returns_synced_response_objects(
                command.include_metadata_journal_batches,
                &command.operation,
            ) {
            self.synced_namespace_objects_for_operation(
                &command.file_system_id,
                &command.operation,
            )?
        } else {
            Vec::new()
        };
        let synced_path_object = match &command.operation {
            DfsNamespaceOperation::LookupPath { .. } => synced_path_objects.first().cloned(),
            _ => None,
        };
        if posix_coordination_result.is_none()
            && let DfsNamespaceOperation::LookupPath {
                inline_range: Some(range),
                ..
            } = &command.operation
            && range.max_bytes <= DFS_NAMESPACE_INLINE_CONTENT_MAX_BYTES
            && let Some(object) = synced_path_object.as_ref()
            && let NetworkedDfsRangeReadOutcome::Found {
                data,
                freshness: NetworkedDfsReadFreshness::Current,
            } = self.read_object_metadata_local_range_with_state(
                object,
                range.offset,
                range.max_bytes,
                false,
            )?
            && object.content_size_bytes == Some(data.total_size_bytes)
        {
            posix_coordination_result = Some(DfsPosixCoordinationResult::LookupPathRange(data));
        }
        let trace_sync_ms = sync_started.elapsed().as_millis();
        let trace_synced_path_objects = synced_path_objects.len();
        let answer_entries = if matches!(result, DfsNamespaceResult::Applied) {
            self.namespace_answer_entries(&command.operation)
        } else {
            Vec::new()
        };
        let send_started = Instant::now();
        let response = DfsNamespaceResponse {
            request_id: request_id.clone(),
            committed_work: self.message_committed_work,
            result: result.clone(),
            synced_path_object,
            synced_path_objects,
            metadata_journal_batches,
            metadata_journal_has_more,
            posix_coordination_result,
            answer_entries,
        };
        let local_result = if !recovering && send_response {
            self.send_dfs_message_if_routable(
                &requester_node_id,
                DfsNetworkMessage::NamespaceResponse(response),
            )?;
            None
        } else {
            response.posix_coordination_result
        };
        let trace_send_ms = send_started.elapsed().as_millis();
        dfs_perf_trace(format_args!(
            "namespace-request node={} requester={} request={} operation={} involved_paths={} affected_shards={} result={} affected_ms={} admission_ms={} execute_ms={} completion_ms={} journal_batches={} journal_ms={} synced_path_objects={} sync_ms={} response_send_ms={} total_ms={}",
            self.node_id,
            requester_node_id,
            request_id,
            trace_operation,
            trace_involved_paths,
            trace_affected_shards,
            match &result {
                DfsNamespaceResult::Applied => "applied",
                DfsNamespaceResult::Rejected { .. } => "rejected",
            },
            trace_affected_ms,
            trace_admission_ms,
            trace_execute_ms,
            trace_completion_ms,
            trace_journal_batches,
            trace_journal_ms,
            trace_synced_path_objects,
            trace_sync_ms,
            trace_send_ms,
            trace_started.elapsed().as_millis()
        ));
        Ok((
            NetworkedDfsServiceEvent::RemoteNamespaceServed {
                request_id,
                requester_node_id,
                result,
                mutates_metadata,
            },
            local_result,
        ))
    }

    /// Execute a local-primary mutation through the same durable request
    /// admission table as a remotely routed request, without emitting a
    /// synthetic response to this node's own transport.
    pub(crate) fn execute_local_primary_namespace_operation_with_request_id(
        &mut self,
        operation_id: String,
        operation: DfsNamespaceOperation,
    ) -> posix_model::Result<()> {
        self.execute_local_primary_namespace_operation_for_file_system(
            sifs_file_system_id(),
            operation_id,
            operation,
        )
    }

    pub fn execute_local_primary_namespace_operation_for_file_system(
        &mut self,
        file_system_id: DfsFileSystemId,
        operation_id: String,
        operation: DfsNamespaceOperation,
    ) -> posix_model::Result<()> {
        match self.execute_local_primary_namespace_result_for_file_system(
            file_system_id,
            operation_id,
            operation,
        )? {
            DfsNamespaceResult::Applied => Ok(()),
            DfsNamespaceResult::Rejected {
                reason,
                posix_error,
                ..
            } => Err(posix_model::posix_error_for_namespace_rejection(
                reason,
                posix_error,
            )),
        }
    }

    pub(crate) fn execute_local_primary_namespace_result_for_file_system(
        &mut self,
        file_system_id: DfsFileSystemId,
        operation_id: String,
        operation: DfsNamespaceOperation,
    ) -> posix_model::Result<DfsNamespaceResult> {
        self.execute_local_primary_namespace_reply(file_system_id, operation_id, operation)
            .map(|(result, _)| result)
    }

    pub(crate) fn execute_local_primary_namespace_reply(
        &mut self,
        file_system_id: DfsFileSystemId,
        operation_id: String,
        operation: DfsNamespaceOperation,
    ) -> posix_model::Result<(DfsNamespaceResult, Option<DfsPosixCoordinationResult>)> {
        validate_namespace_operation_id(&operation_id).map_err(DfsPosixError::from)?;
        if self.control_plane.is_none() {
            return Err(DfsPosixError::Dfs(DfsError::Distributed {
                message: "durable local-primary namespace admission requires a committed control-plane shard view"
                    .to_string(),
            }));
        }
        if self.transport.delegates_local_namespace_authority() {
            // A caller delegating to its Main sends the request under its id
            // and follows the shard's record like any other mutation.
            let local = self.node_id.clone();
            return match self
                .route_namespace_following_record(
                    &operation_id,
                    &file_system_id,
                    local,
                    &operation,
                    DFS_NO_CALLER_BUDGET,
                    false,
                    false,
                )
                .map_err(DfsPosixError::from)?
            {
                DfsFollowedNamespaceRoute::Settled(result) => {
                    Ok((result.result, result.posix_coordination_result))
                }
                // A delegating caller never executes for its node itself.
                DfsFollowedNamespaceRoute::LocalAuthority => {
                    Err(DfsPosixError::Dfs(DfsError::Distributed {
                        message: "a caller delegating to its Main was routed to itself".into(),
                    }))
                }
            };
        }
        let authority_shards =
            self.namespace_operation_effect_authority_shards(&file_system_id, &operation)?;
        let requester = self.node_id.clone();
        let (event, coordination) = self.handle_namespace_request_internal(
            requester.clone(),
            DfsNamespaceCommand {
                storage_revision: None,
                coordinator_shard: None,
                request_id: operation_id,
                file_system_id,
                requesting_node_id: requester.clone(),
                include_metadata_journal_batches: false,
                metadata_journal_after_sequences: Vec::new(),
                authority_shards,
                operation,
            },
            false,
            false,
            None,
            None,
        )?;
        match event {
            NetworkedDfsServiceEvent::RemoteNamespaceServed { result, .. } => {
                Ok((result, coordination))
            }
            other => Err(DfsPosixError::Dfs(DfsError::Distributed {
                message: format!(
                    "local-primary durable namespace execution returned unexpected event {other:?}"
                ),
            })),
        }
    }

    pub(crate) fn handle_namespace_response(
        &mut self,
        primary_node_id: NodeId,
        response: DfsNamespaceResponse,
    ) -> Result<NetworkedDfsServiceEvent, DfsError> {
        // Late, duplicate, or mismatched responses are discarded; a stray
        // frame must never fail the whole event loop.
        let (
            replay_journal_batches,
            apply_synced_path_object,
            dispatch_authority_shard,
            authority_shards,
        ) = {
            let Some(pending) = self.pending_routed_namespace_ops.get(&response.request_id) else {
                return Ok(NetworkedDfsServiceEvent::RemoteResponseDiscarded {
                    request_id: response.request_id,
                    source_node_id: primary_node_id,
                    reason: "namespace response for an untracked request".to_string(),
                });
            };
            if pending.primary_node_id != primary_node_id {
                let reason = format!(
                    "namespace response did not come from primary {}",
                    pending.primary_node_id
                );
                return Ok(NetworkedDfsServiceEvent::RemoteResponseDiscarded {
                    request_id: response.request_id,
                    source_node_id: primary_node_id,
                    reason,
                });
            }
            (
                pending.replay_journal_batches,
                pending.apply_synced_path_object,
                pending.dispatch_authority_shard.clone(),
                pending.authority_shards.clone(),
            )
        };
        let response_applied = matches!(response.result, DfsNamespaceResult::Applied);
        let retain_local_main_work = primary_node_id == self.node_id
            && self.transport.delegates_local_namespace_authority()
            && response.committed_work != DfsMessageCommittedWork::default();
        if let DfsNamespaceResult::Rejected {
            current_primary_node_id: Some(redirected_primary),
            reason: rejection_reason,
            ..
        } = &response.result
            && let Err(error) = self.validate_routed_namespace_authority_redirect(
                &primary_node_id,
                dispatch_authority_shard.as_ref(),
                &authority_shards,
                redirected_primary,
            )
        {
            let reason = format!(
                "routed namespace authority redirect is uncorroborated: {error}; receiver rejection: {rejection_reason}"
            );
            if let Some(pending) = self
                .pending_routed_namespace_ops
                .get_mut(&response.request_id)
            {
                pending.result = Some(PendingRoutedNamespaceResult {
                    answer_entries: Vec::new(),
                    result: DfsNamespaceResult::Rejected {
                        reason: reason.clone(),
                        posix_error: None,
                        current_primary_node_id: None,
                    },
                    posix_coordination_result: None,
                    synced_path_object: None,
                    synced_path_objects: Vec::new(),
                    metadata_journal_has_more: false,
                });
            }
            return Ok(NetworkedDfsServiceEvent::RemoteResponseDiscarded {
                request_id: response.request_id,
                source_node_id: primary_node_id,
                reason,
            });
        }
        if (response_applied || retain_local_main_work)
            && let Err(error) = self.validate_routed_namespace_response_authority(
                &primary_node_id,
                dispatch_authority_shard.as_ref(),
                &authority_shards,
                replay_journal_batches || apply_synced_path_object,
            )
        {
            let reason = format!("routed namespace response authority is stale: {error}");
            if let Some(pending) = self
                .pending_routed_namespace_ops
                .get_mut(&response.request_id)
            {
                pending.result = Some(PendingRoutedNamespaceResult {
                    answer_entries: Vec::new(),
                    result: DfsNamespaceResult::Rejected {
                        reason: reason.clone(),
                        posix_error: None,
                        current_primary_node_id: None,
                    },
                    posix_coordination_result: None,
                    synced_path_object: None,
                    synced_path_objects: Vec::new(),
                    metadata_journal_has_more: false,
                });
            }
            return Ok(NetworkedDfsServiceEvent::RemoteResponseDiscarded {
                request_id: response.request_id,
                source_node_id: primary_node_id,
                reason,
            });
        }
        if retain_local_main_work {
            // This is the same registered Main owner, not a foreign author's
            // maintenance receipt. Preserve its actual work before catch-up or
            // later response handling can fail; the Main retains its own edge
            // even when no response reaches this caller.
            self.record_message_committed_work(response.committed_work);
        }
        // A rejection carries no authoritative metadata. Ignore any attached
        // journal or path payload before the caller evaluates a corroborated
        // authority redirect.
        if response_applied && replay_journal_batches {
            for batch in &response.metadata_journal_batches {
                let batch_file_system_id = metadata_journal_batch_file_system_id(&batch.decoded()?);
                let expected_authority = authority_shards.iter().find(|shard| {
                    batch_file_system_id.as_ref() == Some(&shard.file_system_id)
                        && batch.shard_id.0 == shard.shard_id
                });
                let apply_result = match expected_authority {
                    Some(expected_authority) => self.apply_routed_write_metadata_journal_batch(
                        &primary_node_id,
                        expected_authority,
                        batch,
                    ),
                    None => Err(DfsError::Distributed {
                        message: format!(
                            "routed namespace response journal for shard {} does not match any dispatch authority assignment",
                            batch.shard_id.0
                        ),
                    }),
                };
                if let Err(error) = apply_result {
                    tracing::warn!(
                        node_id = %self.node_id,
                        request_id = %response.request_id,
                        primary_node_id = %primary_node_id,
                        backend_owner = match self.metadata_backend.as_ref() {
                            Some(crate::service_state::DfsMetadataBackendOwner::Owned(_)) => "owned",
                            Some(crate::service_state::DfsMetadataBackendOwner::ResidentShard(_)) => "resident-shard",
                            Some(crate::service_state::DfsMetadataBackendOwner::ResidentSharded(_)) => "resident-sharded",
                            None => "absent",
                        },
                        resident_exact_shard_id = ?self.metadata_backend.as_ref()
                            .and_then(|backend| backend.resident_exact_shard_id()),
                        delegates_local_namespace_authority = self.transport.delegates_local_namespace_authority(),
                        batch_file_system_id = ?batch_file_system_id,
                        batch_shard_id = %batch.shard_id.0,
                        dispatch_authority_shard = ?dispatch_authority_shard,
                        matched_authority_shard = ?expected_authority,
                        error = %error,
                        "routed namespace response journal replay rejected"
                    );
                    let reason = format!("routed namespace journal replay failed: {error}");
                    if let Some(pending) = self
                        .pending_routed_namespace_ops
                        .get_mut(&response.request_id)
                    {
                        pending.result = Some(PendingRoutedNamespaceResult {
                            answer_entries: Vec::new(),
                            result: DfsNamespaceResult::Rejected {
                                reason: reason.clone(),
                                posix_error: None,
                                current_primary_node_id: None,
                            },
                            posix_coordination_result: None,
                            synced_path_object: None,
                            synced_path_objects: Vec::new(),
                            metadata_journal_has_more: false,
                        });
                    }
                    return Ok(NetworkedDfsServiceEvent::RemoteResponseDiscarded {
                        request_id: response.request_id,
                        source_node_id: primary_node_id,
                        reason,
                    });
                }
            }
        }
        if response_applied
            && apply_synced_path_object
            && let Some(object) = response.synced_path_object.as_ref()
            && self.routed_response_object_is_locally_read(object)?
            && let Err(error) = self.apply_metadata_object_to_service_state(object.clone())
        {
            let reason = format!("routed namespace path sync failed: {error}");
            if let Some(pending) = self
                .pending_routed_namespace_ops
                .get_mut(&response.request_id)
            {
                pending.result = Some(PendingRoutedNamespaceResult {
                    answer_entries: Vec::new(),
                    result: DfsNamespaceResult::Rejected {
                        reason: reason.clone(),
                        posix_error: None,
                        current_primary_node_id: None,
                    },
                    posix_coordination_result: None,
                    synced_path_object: None,
                    synced_path_objects: Vec::new(),
                    metadata_journal_has_more: false,
                });
            }
            return Ok(NetworkedDfsServiceEvent::RemoteResponseDiscarded {
                request_id: response.request_id,
                source_node_id: primary_node_id,
                reason,
            });
        }
        if response_applied && apply_synced_path_object {
            for object in &response.synced_path_objects {
                if !self.routed_response_object_is_locally_read(object)? {
                    continue;
                }
                if let Err(error) = self.apply_metadata_object_to_service_state(object.clone()) {
                    let reason = format!("routed namespace path sync failed: {error}");
                    if let Some(pending) = self
                        .pending_routed_namespace_ops
                        .get_mut(&response.request_id)
                    {
                        pending.result = Some(PendingRoutedNamespaceResult {
                            answer_entries: Vec::new(),
                            result: DfsNamespaceResult::Rejected {
                                reason: reason.clone(),
                                posix_error: None,
                                current_primary_node_id: None,
                            },
                            posix_coordination_result: None,
                            synced_path_object: None,
                            synced_path_objects: Vec::new(),
                            metadata_journal_has_more: false,
                        });
                    }
                    return Ok(NetworkedDfsServiceEvent::RemoteResponseDiscarded {
                        request_id: response.request_id,
                        source_node_id: primary_node_id,
                        reason,
                    });
                }
            }
        }
        let pending = self
            .pending_routed_namespace_ops
            .get_mut(&response.request_id)
            .expect("pending routed namespace op was validated before metadata replay");
        let (
            posix_coordination_result,
            synced_path_object,
            synced_path_objects,
            metadata_journal_has_more,
            answer_entries,
        ) = if response_applied {
            (
                response.posix_coordination_result.clone(),
                response.synced_path_object.clone(),
                response.synced_path_objects.clone(),
                response.metadata_journal_has_more,
                response.answer_entries.clone(),
            )
        } else {
            (None, None, Vec::new(), false, Vec::new())
        };
        pending.result = Some(PendingRoutedNamespaceResult {
            result: response.result.clone(),
            posix_coordination_result,
            synced_path_object,
            synced_path_objects,
            metadata_journal_has_more,
            answer_entries,
        });
        Ok(NetworkedDfsServiceEvent::RemoteNamespaceCompleted {
            request_id: response.request_id,
            primary_node_id,
            result: response.result,
        })
    }

    /// Bind the answer to its dispatch primary and every affected shard.
    /// A replica-only change leaves the primary's answer valid. Installing
    /// response data locally additionally requires the exact replica assignment.
    pub(crate) fn validate_routed_namespace_response_authority(
        &mut self,
        primary_node_id: &NodeId,
        dispatch_authority_shard: Option<&DfsMetadataShardConfig>,
        expected_authority_shards: &[DfsMetadataShardConfig],
        installs_response_data: bool,
    ) -> Result<(), DfsError> {
        // Standalone/local services have no cluster authority view. A
        // clustered dispatch without an affected assignment cannot prove who
        // may complete the request and therefore fails closed.
        if expected_authority_shards.is_empty() {
            return if self.control_plane.is_none() {
                Ok(())
            } else {
                Err(DfsError::Distributed {
                    message: "clustered namespace response has no dispatch shard assignment"
                        .to_string(),
                })
            };
        }
        let Some(dispatch_authority_shard) = dispatch_authority_shard else {
            return Err(DfsError::Distributed {
                message: "clustered namespace response has no exact dispatch authority shard"
                    .to_string(),
            });
        };
        if &dispatch_authority_shard.primary_node_id != primary_node_id {
            return Err(DfsError::Distributed {
                message: format!(
                    "response source {primary_node_id} was not dispatch authority {} for routing shard {}",
                    dispatch_authority_shard.primary_node_id, dispatch_authority_shard.shard_id
                ),
            });
        }
        let Some(control_plane) = self.control_plane.as_mut() else {
            return Err(DfsError::Distributed {
                message: "routed namespace response requires a committed control-plane shard view"
                    .to_string(),
            });
        };
        for expected in expected_authority_shards {
            let Some(current) = DfsControlPlaneStore::new(control_plane.as_mut())
                .get_metadata_shard(&expected.file_system_id, &expected.shard_id)?
            else {
                return Err(DfsError::Distributed {
                    message: format!(
                        "affected namespace shard {} has no current committed assignment",
                        expected.shard_id
                    ),
                });
            };
            if current != *expected
                && (installs_response_data || !current.same_namespace_authority(expected))
            {
                return Err(DfsError::Distributed {
                    message: format!(
                        "dispatch authority for namespace shard {} epoch {} is no longer current (current primary {}, epoch {})",
                        expected.shard_id, expected.epoch, current.primary_node_id, current.epoch
                    ),
                });
            }
        }
        Ok(())
    }

    /// Bind a rejected response's redirect claim to the exact shard authority
    /// that selected the dispatch target. Other shards may be involved in a
    /// coordinated operation and legitimately have different primaries; they
    /// must not be mistaken for successors of the dispatch authority. A bound
    /// claim is evidence only: the requester follows its own projection of
    /// that shard's record, never the node the claim names.
    pub(crate) fn validate_routed_namespace_authority_redirect(
        &self,
        attempted_primary: &NodeId,
        dispatch_authority_shard: Option<&DfsMetadataShardConfig>,
        expected_authority_shards: &[DfsMetadataShardConfig],
        redirected_primary: &NodeId,
    ) -> Result<(), DfsError> {
        let Some(dispatch_authority_shard) = dispatch_authority_shard else {
            return Err(DfsError::Distributed {
                message: format!(
                    "redirect from {attempted_primary} to {redirected_primary} has no exact dispatch shard assignment to refresh"
                ),
            });
        };
        if &dispatch_authority_shard.primary_node_id != attempted_primary {
            return Err(DfsError::Distributed {
                message: format!(
                    "redirect source {attempted_primary} was not dispatch authority {} for routing shard {}",
                    dispatch_authority_shard.primary_node_id, dispatch_authority_shard.shard_id
                ),
            });
        }
        if !expected_authority_shards.contains(dispatch_authority_shard) {
            return Err(DfsError::Distributed {
                message: format!(
                    "routing shard {} is missing from the immutable affected-shard authority snapshot",
                    dispatch_authority_shard.shard_id
                ),
            });
        }
        Ok(())
    }

    /// The requester's last applied journal sequence per locally known shard,
    /// reported with routed namespace operations so the primary's response
    /// batches replay exactly the missing entries.
    #[cfg(test)]
    pub(crate) fn local_metadata_shard_cursors(
        &mut self,
    ) -> Result<Vec<DfsNamespaceShardCursor>, DfsError> {
        self.local_metadata_shard_cursors_for(None)
    }

    /// Whether this service keeps `object`'s shard in its own metadata, so a
    /// routed response may refresh its view of the object. Any other shard is
    /// read through its primary.
    fn routed_response_object_is_locally_read(
        &mut self,
        object: &DfsObjectMetadata,
    ) -> Result<bool, DfsError> {
        let Some(shards) = self.metadata_shard_config_snapshot(&object.file_system_id)? else {
            return Ok(true);
        };
        Ok(crate::control_plane::select_metadata_shard_config_for_path(
            &object.file_system_id,
            &shards,
            &object.path,
        )?
        .is_none_or(|shard| self.reads_shard_from_local_metadata(&shard)))
    }

    pub(crate) fn local_metadata_shard_cursors_for(
        &mut self,
        requested_shards: Option<&[DfsMetadataShardConfig]>,
    ) -> Result<Vec<DfsNamespaceShardCursor>, DfsError> {
        // Only shards this node replicates are fed by response batches. A
        // service on a several-shard lease replicates only the shards it holds.
        let shards = match requested_shards {
            Some(requested) => requested
                .iter()
                .filter(|shard| {
                    crate::service_routed_journal::shard_lists_node(shard, &self.node_id)
                })
                .map(|shard| DfsMetadataShardId::new(shard.shard_id.clone()))
                .collect::<BTreeSet<_>>(),
            None => self
                .replication
                .local_metadata_journal_cursors
                .keys()
                .chain(self.replication.routed_replica_projections.keys())
                .cloned()
                .collect(),
        }
        .into_iter()
        .filter(|shard_id| !self.metadata_lease_omits_shard(&shard_id.0))
        .collect::<BTreeSet<_>>();
        for shard_id in &shards {
            self.refresh_routed_replica_projection(shard_id)?;
        }
        Ok(self
            .replication
            .local_metadata_journal_cursors
            .iter()
            .filter(|(shard_id, _)| shards.contains(shard_id))
            .map(|(shard_id, after_sequence)| DfsNamespaceShardCursor {
                shard_id: shard_id.clone(),
                after_sequence: *after_sequence,
            })
            .collect())
    }

    /// Poll every current metadata shard which can contain an object under
    /// `root_path`.
    ///
    /// Each returned batch retains its own shard-local cursor and order. The
    /// vector is sorted by shard id solely for deterministic transport/API
    /// behavior; it does not establish an order between events on different
    /// shards. Missing, retired, or epoch-stale cursors return an isolated
    /// `RescanRequired` batch and are never silently advanced.
    pub fn poll_namespace_changes_for_subtree(
        &mut self,
        file_system_id: DfsFileSystemId,
        root_path: &str,
        cursors: &[DfsNamespaceChangeCursor],
    ) -> Result<Vec<DfsNamespaceChangeBatch>, DfsError> {
        self.poll_namespace_changes_for_subtree_with_timeout(
            file_system_id,
            root_path,
            cursors,
            DFS_NO_CALLER_BUDGET,
        )
    }

    pub fn poll_namespace_changes_for_subtree_with_timeout(
        &mut self,
        file_system_id: DfsFileSystemId,
        root_path: &str,
        cursors: &[DfsNamespaceChangeCursor],
        timeout: impl Into<Option<Duration>>,
    ) -> Result<Vec<DfsNamespaceChangeBatch>, DfsError> {
        let timeout: Option<Duration> = timeout.into();
        let root_path = posix_path::normalize_posix_path(root_path)
            .map_err(dfs_error_from_posix_namespace_sync)?;
        if self.control_plane.is_none() {
            return Err(DfsError::Distributed {
                message:
                    "routed namespace change polling requires a committed control-plane shard view"
                        .to_string(),
            });
        }
        self.refresh_control_plane_latest()?;
        let snapshot = self
            .metadata_shard_config_snapshot(&file_system_id)?
            .unwrap_or_default();
        let current_shards =
            crate::dfs_namespace_change_shards_for_subtree(&file_system_id, &root_path, &snapshot)?;

        let mut cursors_by_shard = BTreeMap::new();
        for cursor in cursors {
            if cursor.file_system_id != file_system_id {
                return Err(DfsError::Distributed {
                    message: format!(
                        "namespace change cursor filesystem {} does not match requested filesystem {file_system_id}",
                        cursor.file_system_id
                    ),
                });
            }
            if cursors_by_shard
                .insert(cursor.shard_id.clone(), cursor.clone())
                .is_some()
            {
                return Err(DfsError::Distributed {
                    message: format!(
                        "namespace change subtree poll contains duplicate cursor for shard {}",
                        cursor.shard_id.0
                    ),
                });
            }
        }

        let current_by_shard = current_shards
            .into_iter()
            .map(|shard| (DfsMetadataShardId::new(shard.shard_id.clone()), shard))
            .collect::<BTreeMap<_, _>>();
        let mut batches = BTreeMap::new();

        for (shard_id, cursor) in &cursors_by_shard {
            if !current_by_shard.contains_key(shard_id) {
                batches.insert(
                    shard_id.clone(),
                    DfsNamespaceChangeBatch::require_rescan(
                        cursor,
                        cursor.after_sequence,
                        DfsNamespaceRescanReason::ShardChanged,
                        format!(
                            "cursor shard {} no longer intersects namespace subtree {root_path}",
                            shard_id.0
                        ),
                    ),
                );
            }
        }

        for (shard_id, shard) in current_by_shard {
            let Some(cursor) = cursors_by_shard.get(&shard_id) else {
                let cursor = DfsNamespaceChangeCursor::from_shard_config(&shard, 0);
                batches.insert(
                    shard_id,
                    DfsNamespaceChangeBatch::require_rescan(
                        &cursor,
                        0,
                        DfsNamespaceRescanReason::ShardChanged,
                        format!(
                            "current namespace shard {} has no persisted cursor; snapshot subtree {root_path} before polling",
                            shard.shard_id
                        ),
                    ),
                );
                continue;
            };
            if cursor.authority_epoch != shard.epoch {
                // A full-scan consumer must be able to install the current
                // authority epoch as its new replay boundary. Returning the
                // stale input cursor here would complete the scan and then
                // immediately request the same epoch-change scan forever.
                let current_cursor =
                    DfsNamespaceChangeCursor::from_shard_config(&shard, cursor.after_sequence);
                batches.insert(
                    shard_id,
                    DfsNamespaceChangeBatch::require_rescan(
                        &current_cursor,
                        cursor.after_sequence,
                        DfsNamespaceRescanReason::AuthorityEpochChanged,
                        format!(
                            "cursor authority epoch {} does not match current shard {} epoch {}",
                            cursor.authority_epoch, shard.shard_id, shard.epoch
                        ),
                    ),
                );
                continue;
            }

            let operation = DfsNamespaceOperation::PollNamespaceChanges {
                request: DfsNamespaceChangePollRequest {
                    root_path: root_path.clone(),
                    cursor: cursor.clone(),
                },
            };
            let settled = self
                .route_namespace_operation_to_metadata_primary_with_timeout_and_options(
                    file_system_id.clone(),
                    shard.primary_node_id.clone(),
                    operation,
                    timeout,
                    false,
                    false,
                )?;
            let batch = match (settled.result, settled.posix_coordination_result) {
                (
                    DfsNamespaceResult::Applied,
                    Some(DfsPosixCoordinationResult::NamespaceChanges(response)),
                ) => {
                    let returned = &response.batch.next_cursor;
                    if returned.file_system_id != file_system_id
                        || returned.shard_id != cursor.shard_id
                        || returned.authority_epoch != shard.epoch
                    {
                        return Err(DfsError::Distributed {
                            message: format!(
                                "namespace change primary {} returned a batch for cursor {}/{}/epoch {}, expected {}/{}/epoch {}",
                                shard.primary_node_id,
                                returned.file_system_id,
                                returned.shard_id.0,
                                returned.authority_epoch,
                                file_system_id,
                                cursor.shard_id.0,
                                shard.epoch
                            ),
                        });
                    }
                    response.batch
                }
                (DfsNamespaceResult::Applied, other) => {
                    return Err(DfsError::Distributed {
                        message: format!(
                            "namespace change primary {} applied shard {} poll without the typed namespace-change response: {other:?}",
                            shard.primary_node_id, shard.shard_id
                        ),
                    });
                }
                (DfsNamespaceResult::Rejected { reason, .. }, _) => {
                    DfsNamespaceChangeBatch::require_rescan(
                        cursor,
                        cursor.after_sequence,
                        DfsNamespaceRescanReason::AuthorityEpochChanged,
                        format!(
                            "namespace change authority rejected shard {} poll: {reason}",
                            shard.shard_id
                        ),
                    )
                }
            };
            batches.insert(shard_id, batch);
        }

        Ok(batches.into_values().collect())
    }

    pub(crate) fn route_namespace_operation_to_metadata_primary_with_timeout(
        &mut self,
        file_system_id: DfsFileSystemId,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
        timeout: impl Into<Option<Duration>>,
    ) -> Result<DfsNamespaceResult, DfsError> {
        let timeout: Option<Duration> = timeout.into();
        Ok(self
            .route_namespace_operation_to_metadata_primary_with_timeout_and_options(
                file_system_id,
                primary_node_id,
                operation,
                timeout,
                true,
                true,
            )?
            .result)
    }

    pub(crate) fn route_namespace_lookup_path_to_metadata_primary(
        &mut self,
        file_system_id: DfsFileSystemId,
        primary_node_id: NodeId,
        path: String,
        timeout: impl Into<Option<Duration>>,
    ) -> Result<Option<DfsObjectMetadata>, DfsError> {
        let timeout: Option<Duration> = timeout.into();
        self.route_namespace_lookup_path_to_metadata_primary_with_inline_range(
            file_system_id,
            primary_node_id,
            path,
            None,
            timeout,
        )
        .map(|(object, _)| object)
    }

    pub(crate) fn route_namespace_lookup_path_range_to_metadata_primary(
        &mut self,
        file_system_id: DfsFileSystemId,
        primary_node_id: NodeId,
        path: String,
        offset: u64,
        max_bytes: usize,
        timeout: impl Into<Option<Duration>>,
    ) -> Result<(Option<DfsObjectMetadata>, Option<DfsReadRangeData>), DfsError> {
        let timeout: Option<Duration> = timeout.into();
        self.route_namespace_lookup_path_to_metadata_primary_with_inline_range(
            file_system_id,
            primary_node_id,
            path,
            (max_bytes <= DFS_NAMESPACE_INLINE_CONTENT_MAX_BYTES)
                .then_some(DfsNamespaceLookupRangeRequest { offset, max_bytes }),
            timeout,
        )
    }

    fn route_namespace_lookup_path_to_metadata_primary_with_inline_range(
        &mut self,
        file_system_id: DfsFileSystemId,
        primary_node_id: NodeId,
        path: String,
        inline_range: Option<DfsNamespaceLookupRangeRequest>,
        timeout: impl Into<Option<Duration>>,
    ) -> Result<(Option<DfsObjectMetadata>, Option<DfsReadRangeData>), DfsError> {
        let timeout: Option<Duration> = timeout.into();
        let operation = DfsNamespaceOperation::LookupPath { path, inline_range };
        match self.route_namespace_read_following_record(
            &file_system_id,
            primary_node_id,
            &operation,
            timeout,
        )? {
            DfsFollowedNamespaceRoute::LocalAuthority => self
                .synced_namespace_object_for_operation(&file_system_id, &operation)
                .map(|object| (object, None)),
            DfsFollowedNamespaceRoute::Settled(settled) => match settled.result {
                DfsNamespaceResult::Applied => {
                    let inline_range = match settled.posix_coordination_result {
                        Some(DfsPosixCoordinationResult::LookupPathRange(data)) => Some(data),
                        None => None,
                        Some(result) => {
                            return Err(DfsError::Distributed {
                                message: format!(
                                    "routed namespace lookup returned unexpected coordination result {result:?}"
                                ),
                            });
                        }
                    };
                    Ok((settled.synced_path_object, inline_range))
                }
                DfsNamespaceResult::Rejected {
                    current_primary_node_id: Some(_),
                    ..
                } => Err(namespace_lookup_redirect_without_newer_record()),
                DfsNamespaceResult::Rejected {
                    reason,
                    posix_error,
                    ..
                } => Err(dfs_error_from_posix_namespace_sync(
                    posix_model::posix_error_for_namespace_rejection(reason, posix_error),
                )),
            },
        }
    }

    pub(crate) fn route_namespace_lookup_paths_to_metadata_primary(
        &mut self,
        file_system_id: DfsFileSystemId,
        primary_node_id: NodeId,
        paths: Vec<String>,
        timeout: impl Into<Option<Duration>>,
    ) -> Result<Vec<DfsObjectMetadata>, DfsError> {
        let timeout: Option<Duration> = timeout.into();
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        let operation = DfsNamespaceOperation::LookupPaths { paths };
        match self.route_namespace_read_following_record(
            &file_system_id,
            primary_node_id,
            &operation,
            timeout,
        )? {
            DfsFollowedNamespaceRoute::LocalAuthority => {
                self.synced_namespace_objects_for_operation(&file_system_id, &operation)
            }
            DfsFollowedNamespaceRoute::Settled(settled) => match settled.result {
                DfsNamespaceResult::Applied => Ok(settled.synced_path_objects),
                DfsNamespaceResult::Rejected {
                    current_primary_node_id: Some(_),
                    ..
                } => Err(namespace_lookup_redirect_without_newer_record()),
                DfsNamespaceResult::Rejected {
                    reason,
                    posix_error,
                    ..
                } => Err(dfs_error_from_posix_namespace_sync(
                    posix_model::posix_error_for_namespace_rejection(reason, posix_error),
                )),
            },
        }
    }

    pub fn route_namespace_operation_to_metadata_primary_with_timeout_and_options(
        &mut self,
        file_system_id: DfsFileSystemId,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
        timeout: impl Into<Option<Duration>>,
        replay_journal_batches: bool,
        apply_synced_path_object: bool,
    ) -> Result<PendingRoutedNamespaceResult, DfsError> {
        let timeout: Option<Duration> = timeout.into();
        let request_id = self.next_request_id();
        self.route_namespace_operation_to_metadata_primary_with_request_id_and_options(
            request_id,
            file_system_id,
            primary_node_id,
            operation,
            timeout,
            replay_journal_batches,
            apply_synced_path_object,
        )
    }

    /// Route one namespace operation using a caller-owned durable identity.
    /// Redirects and response-loss retries must reuse this exact id; the
    /// metadata primary binds it to the command digest and persists the
    /// terminal result before replying.
    pub fn route_namespace_operation_to_metadata_primary_with_request_id_and_options(
        &mut self,
        request_id: String,
        file_system_id: DfsFileSystemId,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
        timeout: impl Into<Option<Duration>>,
        replay_journal_batches: bool,
        apply_synced_path_object: bool,
    ) -> Result<PendingRoutedNamespaceResult, DfsError> {
        validate_namespace_operation_id(&request_id)?;
        // `timeout` is a budget the caller owns for this request. Together
        // with the operation deadline already installed, it is the only bound
        // in time: without either, the request ends on its answer, a network
        // verdict or cancellation.
        let previous_deadline = self.transport.operation_deadline();
        let effective_deadline = match (
            timeout
                .into()
                .and_then(|timeout| Instant::now().checked_add(timeout)),
            previous_deadline,
        ) {
            (Some(own), Some(existing)) => Some(own.min(existing)),
            (deadline, None) | (None, deadline) => deadline,
        };
        self.transport.set_operation_deadline(effective_deadline);
        let result = self.route_namespace_operation_to_metadata_primary_with_deadline(
            request_id,
            file_system_id,
            primary_node_id,
            operation,
            effective_deadline,
            replay_journal_batches,
            apply_synced_path_object,
        );
        self.transport.set_operation_deadline(previous_deadline);
        result
    }

    fn route_namespace_operation_to_metadata_primary_with_deadline(
        &mut self,
        request_id: String,
        file_system_id: DfsFileSystemId,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
        deadline: Option<Instant>,
        replay_journal_batches: bool,
        apply_synced_path_object: bool,
    ) -> Result<PendingRoutedNamespaceResult, DfsError> {
        let (command, pending) = self.prepare_routed_namespace_request(
            &request_id,
            file_system_id,
            &primary_node_id,
            operation,
            replay_journal_batches,
            apply_synced_path_object,
        )?;
        self.dispatch_prepared_namespace_request(command, pending, deadline)
    }

    pub(crate) fn dispatch_prepared_namespace_request(
        &mut self,
        command: DfsNamespaceCommand,
        pending: PendingRoutedNamespaceOp,
        deadline: Option<Instant>,
    ) -> Result<PendingRoutedNamespaceResult, DfsError> {
        let primary_node_id = pending.primary_node_id.clone();
        let request_id = command.request_id.clone();
        if matches!(
            command.operation,
            DfsNamespaceOperation::LookupPath { .. } | DfsNamespaceOperation::LookupPaths { .. }
        ) && self.routed_read_waits_with_lanes_released(&primary_node_id)
        {
            let key = self.routed_read_key(
                &primary_node_id,
                &command.file_system_id,
                &command.operation,
            )?;
            if let Some(result) = self.take_answered_remote_read(&key, &primary_node_id)? {
                return Ok(result);
            }
            return Err(self.yield_routed_read(key, command, pending, deadline));
        }
        let sent = self.send_dfs_message_if_routable(
            &primary_node_id,
            DfsNetworkMessage::NamespaceRequest(command),
        )?;
        if !sent {
            return Err(DfsError::NetworkDelivery {
                delivery_state: sinomo_core::network::NetworkDeliveryState::DefinitelyNotSent,
                message: format!(
                    "metadata primary {primary_node_id} is not routable for namespace operation"
                ),
            });
        }
        let remaining = deadline.map(|deadline| {
            deadline
                .checked_duration_since(Instant::now())
                .filter(|duration| !duration.is_zero())
        });
        let Some(remaining) = remaining.map_or(Some(None), |remaining| remaining.map(Some)) else {
            // The request was dispatched; it may have applied.
            return Err(DfsError::NetworkDelivery {
                message: format!(
                    "routed namespace operation {request_id} timed out before response settle"
                ),
                delivery_state: sinomo_core::network::NetworkDeliveryState::PossiblyApplied,
            });
        };
        self.pending_routed_namespace_ops
            .insert(request_id.clone(), pending);
        self.settle_routed_namespace_op(&request_id, remaining)
    }

    /// Whether a read this service routes to `primary` waits with its lanes
    /// released. Work that holds admission, on one shard lane, on several or
    /// on the global lane, holds what a request on `primary` may be waiting
    /// for while that request waits on this node, and a slow primary would
    /// hold it for as long as it takes to answer. The read therefore yields
    /// to the host, which sends it once this work's lanes and admission have
    /// ended and runs the work again with the answer: a served request under
    /// its own request id, a job step by its job.
    pub(crate) fn routed_read_waits_with_lanes_released(&self, primary: &NodeId) -> bool {
        primary != &self.node_id
            && self.transport.serves_routed_request()
            && self.publication_execution.current().is_some()
            && (self.read_handoff.host_reruns || self.read_handoff.job.is_some())
    }

    /// Forget the answers a request's yielded reads brought back once a run
    /// of that request ends without yielding again.
    pub(crate) fn forget_answered_remote_reads(&mut self, request_id: &str) {
        let marker = format!("/{request_id}|");
        self.answered_remote_reads
            .retain(|key, _| !key.starts_with('|') && !key.contains(&marker));
        self.answered_source_adoption_calls
            .retain(|key, _| !key.starts_with('|') && !key.contains(&marker));
    }

    /// One routed read's identity within the work it serves: the same read
    /// on the work's re-run has the same key. A job step's read belongs to
    /// its job; a request's to its durable request, or to the served command
    /// its host runs again.
    pub(crate) fn routed_read_key(
        &self,
        primary: &NodeId,
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
    ) -> Result<String, DfsError> {
        let request = match (
            self.read_handoff.job.as_deref(),
            self.namespace_execution.request(),
        ) {
            (Some(job), _) => crate::read_handoff::DfsReadOwner::Job(job.to_owned()).key_owner(),
            (None, Some(request)) => {
                format!("{}/{}", request.requester_node_id, request.request_id)
            }
            (None, None) => String::new(),
        };
        let operation = serde_json::to_string(operation).map_err(|error| DfsError::Metadata {
            message: format!("routed read has no stable identity: {error}"),
        })?;
        Ok(format!("{request}|{primary}|{file_system_id}|{operation}"))
    }

    /// Settle the answer a yielded read brought back as its response would
    /// have settled; `None` while that read has no answer.
    fn take_answered_remote_read(
        &mut self,
        key: &str,
        primary: &NodeId,
    ) -> Result<Option<PendingRoutedNamespaceResult>, DfsError> {
        // The answer stays for the request's later re-runs, which repeat
        // this read before reaching a read that has yet to be answered.
        let Some(answer) = self.answered_remote_reads.get(key).cloned() else {
            return Ok(None);
        };
        let answer = answer?;
        if &answer.target != primary {
            return Err(DfsError::Distributed {
                message: "routed read answer came from another primary".into(),
            });
        }
        let request = answer.command.request_id.clone();
        self.note_remote_job_answer(
            &request,
            crate::maintenance::phase_resends::answer_is_busy(&answer.response.result),
        );
        self.pending_routed_namespace_ops
            .insert(request.clone(), answer.pending);
        let handled = self.handle_namespace_response(answer.target, answer.response);
        let pending = self.pending_routed_namespace_ops.remove(&request);
        handled?;
        pending
            .and_then(|pending| pending.result)
            .map(Some)
            .ok_or_else(|| DfsError::Distributed {
                message: "routed read answer did not settle its request".into(),
            })
    }

    /// Yield one routed read to the host: it is sent to its primary once this
    /// work's lanes and admission have ended. The returned error ends this
    /// run; the host discards its outcome and runs the work again with the
    /// answer.
    pub(crate) fn yield_routed_read(
        &mut self,
        key: String,
        command: DfsNamespaceCommand,
        pending: PendingRoutedNamespaceOp,
        deadline: Option<Instant>,
    ) -> DfsError {
        let waits = || DfsError::Network {
            message: "routed read waits for its primary with the request's lanes released".into(),
        };
        // One yield per run: a second read waits for the re-run.
        if self.remote_namespace_phase.is_some() {
            return waits();
        }
        let Some(owners) = self.publication_execution.current() else {
            return DfsError::Metadata {
                message: "routed read has no runtime custody to yield to".into(),
            };
        };
        let actor = match crate::source_adoption::actor_for_root(owners.data_root()) {
            Ok(actor) => actor,
            Err(error) => return DfsError::from(error),
        };
        self.remote_namespace_phase = Some(Box::new(
            crate::source_adoption::RemoteNamespacePhase::ReadAtPrimary(
                crate::source_adoption::RemoteReadNamespacePhase {
                    key,
                    read: crate::source_adoption::RemoteTargetNamespacePhase {
                        actor,
                        command,
                        pending,
                        deadline,
                        job_claim: None,
                    },
                },
            ),
        ));
        waits()
    }

    /// Build the request and its response fence from the same authority cut.
    /// Sync and async transports share this preparation; each retains ownership
    /// of dispatch deadlines and pending-slot cleanup in its own execution lane.
    pub(crate) fn prepare_routed_namespace_request(
        &mut self,
        request_id: &str,
        file_system_id: DfsFileSystemId,
        primary_node_id: &NodeId,
        operation: DfsNamespaceOperation,
        replay_journal_batches: bool,
        apply_synced_path_object: bool,
    ) -> Result<(DfsNamespaceCommand, PendingRoutedNamespaceOp), DfsError> {
        let (command, pending) = self.prepare_projected_namespace_request(
            request_id,
            file_system_id,
            primary_node_id,
            operation,
            replay_journal_batches,
            apply_synced_path_object,
            None,
        )?;
        if let Some(dispatch) = &pending.dispatch_authority_shard
            && &dispatch.primary_node_id != primary_node_id
        {
            return Err(DfsError::Distributed {
                message: format!(
                    "routed namespace target {primary_node_id} is not current dispatch authority {} for routing shard {} epoch {}",
                    dispatch.primary_node_id, dispatch.shard_id, dispatch.epoch
                ),
            });
        }
        Ok((command, pending))
    }

    /// Bind the target, command and reply fence to one configuration observation.
    pub(crate) fn prepare_projected_namespace_request(
        &mut self,
        request_id: &str,
        file_system_id: DfsFileSystemId,
        fallback_primary: &NodeId,
        operation: DfsNamespaceOperation,
        replay_journal_batches: bool,
        apply_synced_path_object: bool,
        initial_shards: Option<&[DfsMetadataShardConfig]>,
    ) -> Result<(DfsNamespaceCommand, PendingRoutedNamespaceOp), DfsError> {
        // A routed request other than a read can change what its authority
        // answers, on a request shell that cannot reach this caller's
        // lookup-cache scope. Drop earlier observations before dispatch.
        if !matches!(
            operation,
            DfsNamespaceOperation::LookupPath { .. }
                | DfsNamespaceOperation::LookupPaths { .. }
                | DfsNamespaceOperation::MetadataQuery { .. }
                | DfsNamespaceOperation::PollNamespaceChanges { .. }
        ) {
            self.clear_metadata_lookup_cache();
        }
        // A caller sharing Main's store cannot ingest a mutation reply, even
        // when another node owns this shard. Main owns all physical persistence;
        // returned objects and typed results still travel on the original call.
        let replay_journal_batches =
            replay_journal_batches && !self.transport.delegates_local_namespace_authority();
        let apply_synced_path_object =
            apply_synced_path_object && !self.transport.delegates_local_namespace_authority();
        let authority_shards = if let Some(shards) = initial_shards {
            self.namespace_operation_effect_authority_shards_from_snapshot(
                &file_system_id,
                &operation,
                shards,
            )?
        } else if self.control_plane.is_some() {
            self.namespace_operation_effect_authority_shards(&file_system_id, &operation)?
        } else {
            if replay_journal_batches {
                return Err(DfsError::Distributed {
                    message: "routed namespace journal replay requires a committed control-plane shard view"
                        .to_string(),
                });
            }
            Vec::new()
        };
        // Refresh only this operation's authority shards. Unrelated replicas
        // must not be materialized just to construct a routed request.
        let metadata_journal_after_sequences = if replay_journal_batches {
            self.local_metadata_shard_cursors_for(Some(&authority_shards))?
        } else {
            Vec::new()
        };
        let dispatch_authority_shard = if self.control_plane.is_some() {
            let dispatch = Self::namespace_operation_dispatch_shard(
                &file_system_id,
                &operation,
                &authority_shards,
            )?
            .ok_or_else(|| DfsError::Distributed {
                message: "clustered routed namespace operation has no dispatch shard assignment"
                    .to_string(),
            })?;
            Some(dispatch)
        } else {
            None
        };
        let storage_revision = self.storage_record_revision(&authority_shards);
        // A job phase carries the record of its job's coordinator shard, by
        // which its receiver authorizes this node as that job's coordinator.
        let coordinator_shard = namespace_operation_is_job_phase(&operation)
            .then(|| self.job_phase_coordinator_shard.clone())
            .flatten();
        Ok((
            DfsNamespaceCommand {
                request_id: request_id.to_string(),
                file_system_id,
                requesting_node_id: self.node_id.clone(),
                include_metadata_journal_batches: replay_journal_batches,
                metadata_journal_after_sequences,
                authority_shards: authority_shards.clone(),
                storage_revision,
                coordinator_shard,
                operation,
            },
            PendingRoutedNamespaceOp {
                primary_node_id: dispatch_authority_shard
                    .as_ref()
                    .map_or(fallback_primary, |shard| &shard.primary_node_id)
                    .clone(),
                dispatch_authority_shard,
                authority_shards,
                replay_journal_batches,
                apply_synced_path_object,
                result: None,
            },
        ))
    }

    fn settle_routed_namespace_op(
        &mut self,
        request_id: &str,
        timeout: Option<Duration>,
    ) -> Result<PendingRoutedNamespaceResult, DfsError> {
        self.routed_namespace_settle_depth = self.routed_namespace_settle_depth.saturating_add(1);
        let result = self.settle_routed_namespace_op_inner(request_id, timeout);
        self.routed_namespace_settle_depth = self.routed_namespace_settle_depth.saturating_sub(1);
        self.pending_routed_namespace_ops.remove(request_id);
        result.map_err(|error| namespace_reply_collection_error(request_id, error))
    }

    fn settle_routed_namespace_op_inner(
        &mut self,
        request_id: &str,
        timeout: Option<Duration>,
    ) -> Result<PendingRoutedNamespaceResult, DfsError> {
        let started_at = Instant::now();
        // Cancellation wakes the wait below at once.
        let incoming_waker = self.transport.incoming_wait_waker();
        let cancellation_waker: crate::service_state::DfsCancellationWaker =
            std::sync::Arc::new(move || {
                if let Some(waker) = &incoming_waker {
                    waker();
                }
            });
        let _cancellation_wake = self.register_cancellation_waker(&cancellation_waker);
        loop {
            self.check_cancelled("routed namespace settle")?;
            let events = self.process_incoming();
            if let Some(result) = self
                .pending_routed_namespace_ops
                .get_mut(request_id)
                .and_then(|pending| pending.result.take())
            {
                return Ok(result);
            }
            let events = events?;
            let elapsed = started_at.elapsed();
            if timeout.is_some_and(|timeout| elapsed >= timeout) {
                // The request was dispatched; it may have applied, so a
                // retry must reuse the same request id.
                return Err(DfsError::NetworkDelivery {
                    message: format!(
                        "routed namespace operation {request_id} timed out waiting for the metadata primary"
                    ),
                    delivery_state: sinomo_core::network::NetworkDeliveryState::PossiblyApplied,
                });
            }
            if events.is_empty() {
                // The answer's arrival or cancellation wakes this wait; its
                // length is the caller's remaining budget, or the network's
                // liveness interval when the caller set none.
                let wait = timeout
                    .map_or(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT, |timeout| {
                        timeout.saturating_sub(elapsed)
                    });
                self.transport
                    .wait_for_incoming(wait)
                    .map_err(DfsError::from_network)?;
            }
        }
    }
}

// Delivery of the original request succeeded. An auxiliary send while
// collecting its reply cannot establish that the original was never sent.
fn namespace_reply_collection_error(request_id: &str, error: DfsError) -> DfsError {
    match error {
        DfsError::NetworkDelivery {
            message,
            delivery_state: sinomo_core::network::NetworkDeliveryState::DefinitelyNotSent,
        } => DfsError::NetworkDelivery {
            message: format!(
                "routed namespace operation {request_id} was dispatched; collecting its reply failed: {message}"
            ),
            delivery_state: sinomo_core::network::NetworkDeliveryState::PossiblyApplied,
        },
        other => other,
    }
}

/// The placement-only async path owns exactly one local response slot and the
/// temporary transport/settle state. Dropping its future abandons local waiting;
/// it never undoes a remote operation or asserts that dispatch was unapplied.
struct AsyncPlacementNamespaceSession<'a, T: DfsMessageTransport> {
    service: &'a mut NetworkedDfsService<T>,
    request_id: String,
    deadline: Option<Instant>,
    previous_deadline: Option<Instant>,
    previous_settle_depth: usize,
    pending_owned: bool,
    dispatch_started: bool,
}

impl<T: DfsMessageTransport> Drop for AsyncPlacementNamespaceSession<'_, T> {
    fn drop(&mut self) {
        if self.pending_owned {
            self.service
                .pending_routed_namespace_ops
                .remove(&self.request_id);
        }
        self.service.routed_namespace_settle_depth = self.previous_settle_depth;
        self.service
            .transport
            .set_operation_deadline(self.previous_deadline);
    }
}

/// Drive `work` until it finishes or the caller's deadline, if it set one.
async fn within_caller_deadline<F: std::future::Future>(
    deadline: Option<Instant>,
    work: F,
) -> Result<F::Output, ()> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), work)
            .await
            .map_err(drop),
        None => Ok(work.await),
    }
}

impl<T: DfsMessageTransport> AsyncPlacementNamespaceSession<'_, T> {
    fn deadline_passed(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    fn timeout_error(&self, phase: &str) -> DfsError {
        DfsError::NetworkDelivery {
            delivery_state: if self.dispatch_started {
                sinomo_core::network::NetworkDeliveryState::PossiblyApplied
            } else {
                sinomo_core::network::NetworkDeliveryState::DefinitelyNotSent
            },
            message: format!(
                "placement namespace operation {} timed out during {phase}",
                self.request_id
            ),
        }
    }
}

impl<T> NetworkedDfsService<T>
where
    T: DfsMessageTransport + AsyncDfsMessageTransport,
{
    /// Async transport/settle seam for managed placement and its read-only
    /// no-op verification. The caller owns
    /// the durable request identity and decides whether an uncertain outcome
    /// can be reconciled/retried; this method never invents a replacement id.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn route_placement_namespace_operation_to_metadata_primary_with_request_id_and_options(
        &mut self,
        request_id: String,
        file_system_id: DfsFileSystemId,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
        timeout: impl Into<Option<Duration>>,
        replay_journal_batches: bool,
        apply_synced_path_object: bool,
    ) -> Result<PendingRoutedNamespaceResult, DfsError> {
        let readonly_placement_read = !replay_journal_batches
            && !apply_synced_path_object
            && match &operation {
                DfsNamespaceOperation::LookupPaths { .. } => true,
                DfsNamespaceOperation::MetadataQuery { query } => matches!(
                    query.selection,
                    crate::DfsMetadataSelection::SubtreeObjectPageV1 { .. }
                ),
                _ => false,
            };
        if !matches!(&operation, DfsNamespaceOperation::ReconcilePlacement { .. })
            && !readonly_placement_read
        {
            return Err(DfsError::Distributed {
                message: "async placement routing accepts only ReconcilePlacement, read-only LookupPaths or subtree object pages".to_string(),
            });
        }
        validate_namespace_operation_id(&request_id)?;
        if self.pending_routed_namespace_ops.contains_key(&request_id) {
            return Err(DfsError::Distributed {
                message: format!("placement namespace request {request_id} is already pending"),
            });
        }
        let previous_settle_depth = self.routed_namespace_settle_depth;
        let previous_deadline = self.transport.operation_deadline();
        // Only the caller's budget and the operation deadline already
        // installed bound this request in time.
        let deadline = match (
            timeout
                .into()
                .and_then(|timeout| Instant::now().checked_add(timeout)),
            previous_deadline,
        ) {
            (Some(own), Some(existing)) => Some(own.min(existing)),
            (deadline, None) | (None, deadline) => deadline,
        };
        self.transport.set_operation_deadline(deadline);
        let mut session = AsyncPlacementNamespaceSession {
            service: self,
            request_id,
            deadline,
            previous_deadline,
            previous_settle_depth,
            pending_owned: false,
            dispatch_started: false,
        };
        let (command, pending) = session.service.prepare_routed_namespace_request(
            &session.request_id,
            file_system_id,
            &primary_node_id,
            operation,
            replay_journal_batches,
            apply_synced_path_object,
        )?;
        if session.deadline_passed() {
            return Err(session.timeout_error("before dispatch"));
        }
        session.dispatch_started = true;
        let sent = within_caller_deadline(
            session.deadline,
            session.service.send_dfs_message_if_routable_async(
                &primary_node_id,
                DfsNetworkMessage::NamespaceRequest(command),
            ),
        )
        .await;
        let sent = match sent {
            Ok(result) => result?,
            Err(_) => return Err(session.timeout_error("dispatch")),
        };
        if !sent {
            return Err(DfsError::NetworkDelivery {
                delivery_state: sinomo_core::network::NetworkDeliveryState::DefinitelyNotSent,
                message: format!(
                    "metadata primary {primary_node_id} is not routable for namespace operation"
                ),
            });
        }
        if session.deadline_passed() {
            return Err(session.timeout_error("before response settle"));
        }
        session
            .service
            .pending_routed_namespace_ops
            .insert(session.request_id.clone(), pending);
        session.pending_owned = true;
        session.service.routed_namespace_settle_depth = previous_settle_depth.saturating_add(1);
        loop {
            session.service.check_cancelled("routed namespace settle")?;
            let events =
                within_caller_deadline(session.deadline, session.service.process_incoming_async())
                    .await;
            if let Some(result) = session
                .service
                .pending_routed_namespace_ops
                .get_mut(&session.request_id)
                .and_then(|pending| pending.result.take())
            {
                return Ok(result);
            }
            let events = match events {
                Ok(result) => result.map_err(|error| {
                    namespace_reply_collection_error(&session.request_id, error)
                })?,
                Err(_) => return Err(session.timeout_error("response processing")),
            };
            if session.deadline_passed() {
                return Err(session.timeout_error("metadata primary response"));
            }
            if events.is_empty() {
                // The answer's arrival wakes this wait; its length is the
                // caller's remaining budget, or the network's liveness
                // interval when the caller set none.
                let wait = session
                    .deadline
                    .map_or(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT, |deadline| {
                        deadline.saturating_duration_since(Instant::now())
                    });
                let waiting = within_caller_deadline(
                    session.deadline,
                    session.service.transport.wait_for_incoming_async(wait),
                )
                .await;
                match waiting {
                    Ok(result) => {
                        result.map_err(|error| {
                            namespace_reply_collection_error(
                                &session.request_id,
                                DfsError::from_network(error),
                            )
                        })?;
                    }
                    Err(_) => return Err(session.timeout_error("incoming wait")),
                }
            } else {
                // Ready async transports must still allow foreground preemption
                // between complete incoming batches, never inside a sync handler.
                tokio::task::yield_now().await;
            }
        }
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    use crate::protocol::DfsNamespaceObjectPrecondition;

    #[test]
    fn an_unknown_commit_outcome_keeps_the_request_pending() {
        let unknown = posix_model::DfsPosixError::Dfs(DfsError::MetadataCommitOutcomeUnknown {
            file_system_id: sifs_file_system_id(),
            shard_id: "root".into(),
            epoch: 1,
            operation_id: "namespace-request:op".into(),
            cause: crate::DfsCommitOutcomeUnknownCause::Cancelled,
            current_primary_node_id: None,
        });
        assert!(namespace_execution_error_is_retriable(&unknown));
        assert!(namespace_execution_must_remain_pending(
            &unknown, false, false
        ));
    }

    #[test]
    fn caller_operation_ids_are_bounded_and_reconciliation_is_structured() {
        assert!(validate_namespace_operation_id("stable-operation-42").is_ok());
        assert!(validate_namespace_operation_id("").is_err());
        assert!(validate_namespace_operation_id(&"x".repeat(257)).is_err());
        assert!(validate_namespace_operation_id("line\nbreak").is_err());

        let path = "/services/reconcile-me";
        let command = DfsNamespaceCommand {
            storage_revision: None,
            coordinator_shard: None,
            request_id: "stable-operation-42".to_string(),
            file_system_id: sifs_file_system_id(),
            requesting_node_id: NodeId::from_legacy_named("node_reconcile").expect("node"),
            include_metadata_journal_batches: false,
            metadata_journal_after_sequences: Vec::new(),
            authority_shards: Vec::new(),
            operation: DfsNamespaceOperation::ConditionalUnlink {
                path: path.to_string(),
                expected: DfsNamespaceObjectPrecondition {
                    object_id: DfsObjectId::from_legacy_named("object_reconcile").expect("object"),
                    version: DfsVersion::from_legacy_named("version_reconcile").expect("version"),
                },
            },
        };
        assert_eq!(
            namespace_reconciliation_conflict(&command, "history expired"),
            Some(DfsNamespacePosixError::Conflict {
                path: path.to_string(),
                reason: "history expired".to_string(),
            })
        );
    }

    fn stable_mkdir_command(
        requester: &NodeId,
        operation_id: &str,
        mode: u32,
    ) -> DfsNamespaceCommand {
        DfsNamespaceCommand {
            storage_revision: None,
            coordinator_shard: None,
            request_id: operation_id.to_string(),
            file_system_id: sifs_file_system_id(),
            requesting_node_id: requester.clone(),
            include_metadata_journal_batches: false,
            metadata_journal_after_sequences: Vec::new(),
            authority_shards: Vec::new(),
            operation: DfsNamespaceOperation::MkdirWithAttrs {
                path: "/services/cloud-directory".to_string(),
                attrs: DfsPosixCreateAttrs::new(mode, 1000, 1000),
            },
        }
    }

    #[test]
    fn stable_mkdir_receipt_reconciliation_binds_attrs_and_fails_closed_after_expiry() {
        let requester = NodeId::from_legacy_named("stable-mkdir-node").expect("node");
        let operation_id = "stable-mkdir-9";
        let command = stable_mkdir_command(&requester, operation_id, 0o755);
        let digest = namespace_command_digest(&command).expect("command digest");
        assert_ne!(
            digest,
            namespace_command_digest(&stable_mkdir_command(&requester, operation_id, 0o700,))
                .expect("different attrs digest"),
            "directory create attributes are part of the durable request digest"
        );

        let receipt = DfsNamespaceRequestReceipt {
            file_system_id: command.file_system_id.clone(),
            requester_node_id: requester.clone(),
            request_id: operation_id.to_string(),
            operation_id: namespace_request_operation_id(&requester, operation_id),
            authority_shard_id: DfsMetadataShardId::new("services"),
            command_digest: digest.clone(),
            result: DfsNamespaceResult::Applied,
            posix_coordination_result: None,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
            retained_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        let snapshot = DfsNamespaceRequestAdmissionSnapshot {
            receipt: Some(receipt),
            ..DfsNamespaceRequestAdmissionSnapshot::default()
        };
        let reconciled = classify_stable_namespace_operation(
            operation_id,
            &command.file_system_id,
            &requester,
            &digest,
            &command,
            Some(&snapshot),
            false,
        );
        let DfsStableNamespaceOperationReconciliation::Applied { receipt } = reconciled else {
            panic!("exact stable mkdir receipt must reconcile as applied");
        };
        assert_eq!(receipt.operation_id, operation_id);
        assert_eq!(receipt.command_digest, digest);

        let different = stable_mkdir_command(&requester, operation_id, 0o700);
        let different_digest = namespace_command_digest(&different).expect("different digest");
        assert!(matches!(
            classify_stable_namespace_operation(
                operation_id,
                &different.file_system_id,
                &requester,
                &different_digest,
                &different,
                Some(&snapshot),
                true,
            ),
            DfsStableNamespaceOperationReconciliation::Conflict { .. }
        ));

        assert_eq!(
            classify_stable_namespace_operation(
                operation_id,
                &command.file_system_id,
                &requester,
                &digest,
                &command,
                Some(&DfsNamespaceRequestAdmissionSnapshot::default()),
                true,
            ),
            DfsStableNamespaceOperationReconciliation::NotApplied
        );
        assert!(matches!(
            classify_stable_namespace_operation(
                operation_id,
                &command.file_system_id,
                &requester,
                &digest,
                &command,
                Some(&DfsNamespaceRequestAdmissionSnapshot {
                    history_expired: true,
                    ..DfsNamespaceRequestAdmissionSnapshot::default()
                }),
                true,
            ),
            DfsStableNamespaceOperationReconciliation::AmbiguousOrExpired { .. }
        ));
    }

    #[test]
    fn pin_transfer_finalization_stamps_only_the_destination_authority() {
        let operation = DfsNamespaceOperation::FinalizeObjectFamilyAdoption {
            path: "/services/pinned.txt".to_string(),
            source_path: "/users/pinned.txt".to_string(),
            object_id: DfsObjectId::from_legacy_named("object_pin_finalize").expect("object"),
            target_version: DfsVersion::from_legacy_named("version_pin_finalize").expect("version"),
            pin_transfer_id: "pin-transfer".to_string(),
        };

        assert_eq!(operation.routing_path(), Some("/services/pinned.txt"));
        assert_eq!(operation.involved_paths(), vec!["/services/pinned.txt"]);
        assert!(!namespace_operation_requires_fresh_authority(&operation));
        // A job phase is answered from its job's state, not a request row.
        assert!(namespace_operation_is_job_phase(&operation));
        assert!(!namespace_operation_uses_durable_request_admission(
            &operation
        ));
        assert!(namespace_operation_response_retry_safe(&operation));
    }
}

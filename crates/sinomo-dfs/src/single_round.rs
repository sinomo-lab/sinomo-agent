//! Holder rules of the single-round replicated write commit.
//!
//! A prepared content write names its holders before they have answered, so
//! the receipts sealed in a prepared body are a plan until the commit point.
//! This module reads that plan out of a body and states the two facts every
//! participant decides locally: which content a body names a node a holder
//! of, and whether a content store durably holds it. The exchange itself
//! lives with the metadata authority round; see
//! `docs/plans/dfs-single-round-write-commit.md`.

use sinomo_core::node::NodeId;

use crate::content_store::LocalContentStore;
use crate::{
    DfsFileSystemId, DfsMetadataAuthorityOperation, DfsMetadataBackend, DfsMetadataMutation,
    DfsObjectId, DfsPreparedOperationPayload, DfsVersion, MetadataBackendError,
};

/// The content write one prepared change publishes and the holders it names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DfsPreparedWriteHolders {
    pub(crate) file_system_id: DfsFileSystemId,
    pub(crate) intent_id: String,
    pub(crate) object_id: DfsObjectId,
    pub(crate) version: DfsVersion,
    pub(crate) content_hash: String,
    /// Every node whose receipt the change seals as required.
    pub(crate) holders: Vec<NodeId>,
    /// Content W of the write.
    pub(crate) min_commit_replicas: usize,
    /// The version the write replaces, as its prepared intent records it.
    pub(crate) base_version: Option<DfsVersion>,
    /// The named holders that had not confirmed when the change was
    /// prepared. Every other named holder held the content before the change
    /// named it, the preparing primary included, so the change is the
    /// evidence of its holding, as a recorded receipt is, and no later
    /// primary asks it.
    pub(crate) planned: std::collections::BTreeSet<NodeId>,
}

/// The identity of the receipt a prepared change seals for a holder that has
/// not yet confirmed: an event id derived from the receipt's own slot. A
/// receipt sealed after its holder answered carries a generated event id, so
/// whoever later commits the change can tell a plan from a recorded fact
/// without any state beside the change.
pub(crate) fn planned_receipt_event_id(
    object_id: &DfsObjectId,
    version: &DfsVersion,
    replica_node_id: &NodeId,
    generation: u64,
) -> sinomo_core::events::EventId {
    sinomo_core::events::EventId::derived(
        "sinomo.dfs.receipt.planned",
        format!("{object_id}\0{version}\0{replica_node_id}\0{generation}"),
    )
}

/// Whether `receipt` was sealed for a holder that had not yet confirmed.
pub(crate) fn receipt_is_planned(receipt: &crate::DfsReplicaReceiptRecord) -> bool {
    receipt.receipt.event_id
        == planned_receipt_event_id(
            &receipt.receipt.object_id,
            &receipt.receipt.committed_version,
            &receipt.replica_node_id,
            receipt.generation,
        )
}

/// The holders `payload` names, when it publishes a current content write.
///
/// Retained-content and repair publications seal receipts their holders
/// confirmed before the body was built and are not part of this exchange.
pub(crate) fn prepared_write_holders(
    payload: &DfsPreparedOperationPayload,
) -> Option<DfsPreparedWriteHolders> {
    let terminal = payload.terminal_intent.as_ref()?;
    if !terminal.publication.is_current() || payload.required_replica_node_ids.is_empty() {
        return None;
    }
    let content_hash = terminal.content_hash.clone()?;
    let planned = payload
        .content_receipts
        .iter()
        .filter(|receipt| {
            receipt.receipt.object_id == terminal.object_id
                && receipt.receipt.committed_version == terminal.target_version
                && payload
                    .required_replica_node_ids
                    .contains(&receipt.replica_node_id)
                && receipt_is_planned(receipt)
        })
        .map(|receipt| receipt.replica_node_id.clone())
        .collect();
    Some(DfsPreparedWriteHolders {
        file_system_id: terminal.file_system_id.clone(),
        intent_id: terminal.intent_id.clone(),
        object_id: terminal.object_id.clone(),
        version: terminal.target_version.clone(),
        content_hash,
        holders: payload.required_replica_node_ids.clone(),
        min_commit_replicas: terminal.policy.min_commit_replicas,
        base_version: payload
            .prepared_intent
            .as_ref()
            .and_then(|intent| intent.base_version.clone()),
        planned,
    })
}

/// The manifest under which `content` holds this object version's bytes for
/// a holder that answers for itself, binding it when the store holds the
/// bytes only as a blob: a holder a commit records serves that version by
/// its manifest. A manifest that names other content is never replaced.
pub(crate) fn bind_held_content(
    content: &LocalContentStore,
    object_id: &DfsObjectId,
    version: &DfsVersion,
    content_hash: &str,
) -> Option<crate::ContentManifest> {
    match content.read_manifest(object_id.as_str(), version.as_str()) {
        Ok(manifest) => (manifest.content_hash == content_hash
            && content.manifest_content_available(&manifest).unwrap_or(false))
        .then_some(manifest),
        Err(crate::content_store::ContentStoreError::Io { source, .. })
            if source.kind() == std::io::ErrorKind::NotFound =>
        {
            let size_bytes = content.open_blob_stream(content_hash).ok()?.size_bytes();
            content
                .put_blob_only_manifest(object_id.as_str(), version.as_str(), content_hash, size_bytes)
                .ok()
        }
        Err(_) => None,
    }
}

/// Why this member does not store content a prepared change would have it
/// hold: the fences a staged transfer of the same content passes before it
/// is stored. The batch that carries the content is already authenticated as
/// its shard primary's at the current epoch, which is the authority check;
/// what remains is that the content is still wanted here and collides with
/// nothing this member holds for the same version.
fn holder_content_fence<B: DfsMetadataBackend + ?Sized>(
    backend: &B,
    content: &LocalContentStore,
    local_node_id: &NodeId,
    write: &DfsPreparedWriteHolders,
) -> Result<Option<String>, MetadataBackendError> {
    // Stale base: the object moved past the version this write replaces and
    // no longer references these bytes.
    if let Some(current) = backend.get_object(&write.object_id)?
        && let Some(refusal) = crate::service_replica_transfer::command_base_refusal(
            "holder content",
            &current,
            write.base_version.as_ref(),
            &write.version,
            &write.content_hash,
        )
    {
        return Ok(Some(refusal.to_string()));
    }
    // Conflicting write: the same version already names other bytes, in the
    // shard tables or in this member's content store.
    if backend
        .get_version(&write.object_id, &write.version)?
        .is_some_and(|version| version.content_hash.as_deref() != Some(&write.content_hash))
        || crate::metadata_receipt::receipt_for_replica_from_backend(
            backend,
            &write.object_id,
            &write.version,
            local_node_id,
            crate::DFS_METADATA_OBJECT_RECEIPT_PAGE_SIZE,
        )?
        .is_some_and(|receipt| receipt.content_hash.as_deref() != Some(&write.content_hash))
        || content
            .read_manifest(write.object_id.as_str(), write.version.as_str())
            .is_ok_and(|manifest| manifest.content_hash != write.content_hash)
    {
        return Ok(Some(format!(
            "{} {} already names other content on {local_node_id}",
            write.object_id, write.version
        )));
    }
    Ok(None)
}

/// Content bound to the exact holder tuple in an admitted prepare. Persistence
/// checks the current base, receipts and manifest. Only this module constructs it.
pub struct DfsCarriedHolderWrite<'a> {
    content: &'a LocalContentStore,
    carried: &'a crate::DfsPreparedHolderContent,
    member: &'a NodeId,
    write: DfsPreparedWriteHolders,
}

impl DfsCarriedHolderWrite<'_> {
    pub(crate) fn object_id(&self) -> &DfsObjectId {
        &self.write.object_id
    }

    pub(crate) fn storage_allowed<B: DfsMetadataBackend + ?Sized>(&self, backend: &B) -> bool {
        match holder_content_fence(backend, self.content, self.member, &self.write) {
            Ok(None) => return true,
            Ok(Some(reason)) => {
                tracing::warn!(target: "sinomo.dfs.metadata", object_id = %self.carried.object_id, version = %self.carried.version, %reason, "refused carried holder content")
            }
            Err(error) => {
                tracing::warn!(target: "sinomo.dfs.metadata", object_id = %self.carried.object_id, version = %self.carried.version, %error, "could not verify carried holder content")
            }
        }
        false
    }

    pub fn store_if_admitted<B: DfsMetadataBackend + ?Sized>(&self, backend: &B) {
        if self.storage_allowed(backend) {
            self.store();
        }
    }

    pub(crate) fn store(&self) {
        self.store_traced(
            crate::service_trace::current_dfs_traceparent().as_deref(),
            false,
        );
    }

    fn store_traced(&self, traceparent: Option<&str>, parallel: bool) {
        let _span = tracing::trace_span!(target: "sinomo.perf",
            "dfs.metadata.holder_content", stage = "dfs.metadata.holder_content",
            traceparent = traceparent.unwrap_or_default(), parallel = parallel)
        .entered();
        let carried = self.carried;
        if let Err(error) = self.content.put_object_version_with_expected_hash(
            carried.object_id.as_str(),
            carried.version.as_str(),
            &carried.content_hash,
            &carried.bytes,
        ) {
            tracing::warn!(target: "sinomo.dfs.metadata", object_id = %carried.object_id,
                version = %carried.version, %error, "content carried with a prepared change was not stored");
        }
    }

    /// One helper per admitted shard writer, joined before the writer can
    /// return or release its admission. Only content-store I/O crosses threads.
    pub(crate) fn store_with_journal<R>(&self, journal: impl FnOnce() -> R) -> R {
        let parent = tracing::Span::current();
        let traceparent = crate::service_trace::current_dfs_traceparent();
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        #[cfg(test)]
        let hook = HOLDER_SYNC_HOOK.get();
        let write_content = |parallel| {
            #[cfg(test)]
            if let Some(hook) = hook {
                hook(HolderSyncPoint::BeforeContent);
            }
            parent.in_scope(|| self.store_traced(traceparent.as_deref(), parallel));
            #[cfg(test)]
            if let Some(hook) = hook {
                hook(HolderSyncPoint::AfterContent);
            }
        };
        std::thread::scope(|scope| {
            if std::thread::Builder::new()
                .name("dfs-holder-io".into())
                .spawn_scoped(scope, || {
                    tracing::dispatcher::with_default(&dispatch, || write_content(true))
                })
                .is_err()
            {
                write_content(false);
            }
            #[cfg(test)]
            if let Some(hook) = hook {
                hook(HolderSyncPoint::BeforeJournal);
            }
            let result = journal();
            #[cfg(test)]
            if let Some(hook) = hook {
                hook(HolderSyncPoint::AfterJournal);
            }
            // scope joins on ordinary returns, errors and unwinding.
            result
        })
    }
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum HolderSyncPoint {
    BeforeContent,
    AfterContent,
    BeforeJournal,
    AfterJournal,
}

#[cfg(test)]
thread_local! {
    pub(crate) static HOLDER_SYNC_HOOK: std::cell::Cell<Option<fn(HolderSyncPoint)>> =
        const { std::cell::Cell::new(None) };
}

pub(crate) fn checked_carried_holder_write<'a>(
    backend: &mut dyn DfsMetadataBackend,
    entries: &[crate::DfsMetadataJournalEntry],
    probe: &'a crate::DfsMetadataAuthorityProbe,
    local_node_id: &'a NodeId,
    content: Option<&'a LocalContentStore>,
) -> Option<DfsCarriedHolderWrite<'a>> {
    let carried = probe.holder_content.as_ref()?;
    let checked = (|| -> Result<_, String> {
        let content = content.ok_or("this member has no content store")?;
        let write = probed_write_holders(backend, entries, &probe.operation)
            .map_err(|error| error.to_string())?
            .ok_or("the probed operation prepares no content write")?;
        if carried.object_id != write.object_id
            || carried.version != write.version
            || carried.content_hash != write.content_hash
            || !write.holders.contains(local_node_id)
        {
            return Err("the content is not what the prepared change names this member for".into());
        }
        if carried.bytes.len() as u64 > crate::protocol::DFS_SINGLE_ROUND_CONTENT_MAX_BYTES {
            return Err("more content than one message admits".into());
        }
        Ok(DfsCarriedHolderWrite {
            content,
            carried,
            member: local_node_id,
            write,
        })
    })();
    match checked {
        Ok(work) => Some(work),
        Err(error) => {
            tracing::warn!(target: "sinomo.dfs.metadata", object_id = %carried.object_id,
                version = %carried.version, %error, "content carried with a prepared change was not stored");
            None
        }
    }
}

pub(crate) fn persist_holder_batch(
    backend: &mut dyn DfsMetadataBackend,
    permit: &crate::DfsMetadataReplicaIngestPermit,
    decoded: &crate::DfsDecodedJournalFrames<'_>,
    probe: Option<&crate::DfsMetadataAuthorityProbe>,
    work: Option<DfsCarriedHolderWrite<'_>>,
) -> crate::metadata_error::Result<crate::DfsMetadataReplicaApplyReport> {
    if let Some(work) = work {
        // A replica one commit behind receives that commit and the next
        // prepare together. Only the ingest writer can establish whether
        // the two fresh frames leave the holder's storage fences independent.
        let prepare = match decoded.batch().entries.as_slice() {
            [entry] => Some(entry),
            [prior, entry]
                if matches!(
                    prior.mutation,
                    DfsMetadataMutation::CommitPreparedOperationV7 { .. }
                ) =>
            {
                Some(entry)
            }
            _ => None,
        };
        if let (Some(probe), Some(entry)) = (probe, prepare)
            && let DfsMetadataMutation::PrepareOperationV7 { record, .. } = &entry.mutation
            && record.status == crate::DfsPreparedOperationStatus::Prepared
            && record.digest.prepare_sequence == entry.sequence
            && matches!(&probe.operation, DfsMetadataAuthorityOperation::PreparedOperation { prepare_sequence, .. } if *prepare_sequence == entry.sequence)
        {
            return backend.persist_prepared_holder_frames(permit, decoded, probe, &work);
        }
        work.store_if_admitted(backend);
    }
    let authority = probe.map(|probe| (&probe.prepared_prefix, &probe.operation));
    backend.persist_decoded_journal_frames(permit, decoded, authority)
}

/// The intent of the content write whose prepared change `operation_id`
/// names: `write:` followed by the intent, or that change republished by
/// recovery at later epochs. `None` for every other prepared change, which
/// names no holder, so a member answers for it without reading its body.
pub(crate) fn content_write_intent_id(operation_id: &str) -> Option<&str> {
    let mut original = operation_id;
    while let Some(recovered) = original.strip_prefix("recover:") {
        original = recovered.rsplit_once(':')?.0;
    }
    original.strip_prefix("write:")
}

/// The write holders of the operation an authority probe names, read from the
/// prepare frame the batch carries or else from this member's durable record.
/// `None` when the operation is not a current content write.
pub(crate) fn probed_write_holders(
    backend: &mut dyn DfsMetadataBackend,
    entries: &[crate::DfsMetadataJournalEntry],
    operation: &DfsMetadataAuthorityOperation,
) -> Result<Option<DfsPreparedWriteHolders>, MetadataBackendError> {
    let DfsMetadataAuthorityOperation::PreparedOperation {
        operation_id,
        prepare_sequence,
        payload_digest,
        ..
    } = operation;
    if content_write_intent_id(operation_id).is_none() {
        return Ok(None);
    }
    if let Some(entry) = entries
        .iter()
        .find(|entry| entry.sequence == *prepare_sequence)
    {
        if let DfsMetadataMutation::PrepareOperationV7 { record, .. } = &entry.mutation
            && record.digest.operation_id == *operation_id
            && record.digest.payload_digest == *payload_digest
        {
            return Ok(prepared_write_holders(&record.payload));
        }
    }
    let record = match backend.prepared_operation_record(operation_id)? {
        Some(record) => record,
        None => {
            // The frames are durable before their table view is rebuilt.
            backend.materialize_pending_replica_journal()?;
            backend
                .prepared_operation_record(operation_id)?
                .ok_or_else(|| {
                    MetadataBackendError::Serde(
                        "acknowledged operation has no durable complete preparation".into(),
                    )
                })?
        }
    };
    if record.digest.payload_digest != *payload_digest {
        return Err(MetadataBackendError::Serde(
            "acknowledged operation differs from its durable preparation".into(),
        ));
    }
    Ok(prepared_write_holders(&record.payload))
}

/// How a member answers an authority probe for the content the probed
/// operation names it a holder of.
#[derive(Debug)]
pub(crate) enum DfsHolderAnswer {
    /// The member acknowledges. `content_missing` states that the change
    /// names it a holder of content it does not durably hold, which only a
    /// probe that asks for the holder statement is told.
    Acknowledge { content_missing: bool },
    /// The probe does not take the statement, so its sender would read an
    /// acknowledgement as a content confirmation: the member withholds it.
    Refuse(crate::DfsMetadataRejection),
}

/// A member's answer for the content of the operation `probe` names. It
/// answers for itself on every acknowledgement, the first and each repeated
/// one, and always acknowledges the prepared change it durably holds when the
/// probe takes its statement.
pub(crate) fn holder_answer(
    backend: &mut dyn DfsMetadataBackend,
    entries: &[crate::DfsMetadataJournalEntry],
    probe: &crate::DfsMetadataAuthorityProbe,
    local_node_id: &NodeId,
    content: Option<&LocalContentStore>,
) -> Result<DfsHolderAnswer, MetadataBackendError> {
    Ok(
        match holder_acknowledgement_refusal(
            backend,
            entries,
            &probe.operation,
            local_node_id,
            content,
        )? {
            None => DfsHolderAnswer::Acknowledge {
                content_missing: false,
            },
            Some(_) if probe.holder_statement => DfsHolderAnswer::Acknowledge {
                content_missing: true,
            },
            Some(refusal) => DfsHolderAnswer::Refuse(refusal),
        },
    )
}

/// Why this member cannot confirm the content of the probed operation, if
/// that operation names holders before they answered and names this member a
/// holder of content it does not durably hold.
///
/// That holds for a holder the change named after it confirmed as well, so
/// content it lost since is found before the change commits.
fn holder_acknowledgement_refusal(
    backend: &mut dyn DfsMetadataBackend,
    entries: &[crate::DfsMetadataJournalEntry],
    operation: &DfsMetadataAuthorityOperation,
    local_node_id: &NodeId,
    content: Option<&LocalContentStore>,
) -> Result<Option<crate::DfsMetadataRejection>, MetadataBackendError> {
    let Some(write) = probed_write_holders(backend, entries, operation)? else {
        return Ok(None);
    };
    // A change that names every holder after it confirmed comes from the
    // staged transfer, whose primary expects an acknowledgement from the
    // frames alone and sends no content with them.
    if write.planned.is_empty() || !write.holders.contains(local_node_id) {
        return Ok(None);
    }
    if content.is_some_and(|content| {
        bind_held_content(
            content,
            &write.object_id,
            &write.version,
            &write.content_hash,
        )
        .is_some()
    }) {
        return Ok(None);
    }
    Ok(Some(crate::DfsMetadataRejection::new(
        crate::DfsMetadataRejectionCode::HolderContentMissing,
        format!(
            "member {local_node_id} is named a holder of {} {} but does not hold its content",
            write.object_id, write.version
        ),
    )))
}

fn member_advertises(record: &sinomo_core::ClusterMemberRecord, capability: &str) -> bool {
    record.state.is_authorized()
        && record
            .capabilities
            .iter()
            .any(|advertised| advertised.as_str() == capability)
}

/// The capability a member record advertises the exchange with.
pub(crate) fn member_supports_single_round(record: &sinomo_core::ClusterMemberRecord) -> bool {
    member_advertises(
        record,
        sinomo_core::node::DFS_WRITE_SINGLE_ROUND_COMMIT_V1_CAPABILITY,
    )
}

/// The capability a member record advertises the holder statement with: a
/// primary asks only such a member to acknowledge a prepared change whose
/// content it lacks.
pub(crate) fn member_states_holding(record: &sinomo_core::ClusterMemberRecord) -> bool {
    member_advertises(
        record,
        sinomo_core::node::DFS_WRITE_SINGLE_ROUND_COMMIT_V2_CAPABILITY,
    )
}

/// Whether every DFS metadata member the configuration names passes
/// `advertises`. A metadata member outside one write can still be recruited
/// and take over, so it gates a rule of the exchange too.
fn every_metadata_member<'a>(
    members: impl IntoIterator<Item = &'a sinomo_core::ClusterMemberRecord>,
    advertises: impl Fn(&sinomo_core::ClusterMemberRecord) -> bool,
) -> bool {
    members.into_iter().all(|record| {
        !record.state.is_authorized()
            || !record.capabilities.iter().any(|capability| {
                capability.as_str()
                    == sinomo_core::node::DFS_METADATA_PREPARED_OPERATION_V7_CAPABILITY
            })
            || advertises(record)
    })
}

/// Whether every DFS metadata member the configuration names advertises the
/// single-round write commit. A primary names unconfirmed holders only then:
/// a member without it acknowledges from the frames alone and, as a successor,
/// commits without confirming holders.
pub(crate) fn members_support_single_round<'a>(
    members: impl IntoIterator<Item = &'a sinomo_core::ClusterMemberRecord>,
) -> bool {
    every_metadata_member(members, member_supports_single_round)
}

/// Whether every DFS metadata member the configuration names advertises the
/// holder statement. Only then does a write whose commit needs no second
/// holder name one: a member without it withholds its acknowledgement while
/// it lacks the content, and that write would wait for a copy its W does not
/// ask for.
pub(crate) fn members_state_holding<'a>(
    members: impl IntoIterator<Item = &'a sinomo_core::ClusterMemberRecord>,
) -> bool {
    every_metadata_member(members, member_states_holding)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(name: &str, capabilities: &[&str]) -> sinomo_core::ClusterMemberRecord {
        let node_id = NodeId::from_legacy_named(name).unwrap();
        let mut record = sinomo_core::ClusterMemberRecord::local_voter(
            sinomo_core::Id::from_legacy_named("single-round-cluster").unwrap(),
            node_id.clone(),
            node_id.to_string(),
            format!("pk-{node_id}"),
            time::OffsetDateTime::UNIX_EPOCH,
        );
        record.capabilities = capabilities
            .iter()
            .map(|capability| sinomo_core::CapabilityName::new(*capability).unwrap())
            .collect();
        record
    }

    #[test]
    fn content_write_changes_are_recognized_through_recovery_republication() {
        let write = "write:dfs_write_op_0123";
        assert_eq!(content_write_intent_id(write), Some("dfs_write_op_0123"));
        let recovered = crate::metadata_records::recovery_operation_id(write, 4);
        assert_eq!(
            content_write_intent_id(&recovered),
            Some("dfs_write_op_0123")
        );
        assert_eq!(
            content_write_intent_id(&crate::metadata_records::recovery_operation_id(
                &recovered, 5
            )),
            Some("dfs_write_op_0123")
        );
        for other in ["metadata:write:1", "recover:metadata:1:4", "genesis:fs:root:1"] {
            assert_eq!(content_write_intent_id(other), None, "{other}");
        }
    }

    #[test]
    fn every_metadata_member_must_advertise_the_exchange() {
        let v7 = sinomo_core::node::DFS_METADATA_PREPARED_OPERATION_V7_CAPABILITY;
        let single = sinomo_core::node::DFS_WRITE_SINGLE_ROUND_COMMIT_V1_CAPABILITY;
        let a = member("single-round-a", &[v7, single]);
        let b = member("single-round-b", &[v7, single]);
        let old = member("single-round-old", &[v7]);
        let bystander = member("single-round-bystander", &[]);
        assert!(members_support_single_round([&a, &b, &bystander]));
        // A metadata member outside one write can still be recruited and
        // take over, so it gates the exchange too.
        assert!(!members_support_single_round([&a, &b, &old]));
        assert!(member_supports_single_round(&a));
        assert!(!member_supports_single_round(&old));
        assert!(!member_supports_single_round(&bystander));
    }

    #[test]
    fn every_metadata_member_must_advertise_the_holder_statement() {
        let v7 = sinomo_core::node::DFS_METADATA_PREPARED_OPERATION_V7_CAPABILITY;
        let single = sinomo_core::node::DFS_WRITE_SINGLE_ROUND_COMMIT_V1_CAPABILITY;
        let statement = sinomo_core::node::DFS_WRITE_SINGLE_ROUND_COMMIT_V2_CAPABILITY;
        let a = member("holder-statement-a", &[v7, single, statement]);
        let b = member("holder-statement-b", &[v7, single, statement]);
        let first = member("holder-statement-first", &[v7, single]);
        let bystander = member("holder-statement-bystander", &[]);
        assert!(members_state_holding([&a, &b, &bystander]));
        assert!(!members_state_holding([&a, &b, &first]));
        assert!(members_support_single_round([&a, &b, &first]));
        assert!(member_states_holding(&a));
        assert!(!member_states_holding(&first));
        assert!(!member_states_holding(&bystander));
    }
}

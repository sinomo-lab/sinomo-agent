//! Prepared bodies that recovery refused, held back from later passes.
//!
//! A recovery pass over a shard's prepared bodies that meets a body recovery
//! refuses outright reports it and goes on with the rest. The refusal is a
//! decision about that body under the shard's current record, so passes skip
//! it while that record stands, instead of refusing it again on every pass.
//! It is tried again on an event that can change the decision:
//!
//! - a pass under another shard record, after a takeover, a handoff or a
//!   write-set change;
//! - a restart, since these records live in memory;
//! - an owner that recovers the body for its own work, such as a request's
//!   admission, a job's step or a publication finishing the earlier bodies
//!   over its rows. Such an owner never skips a held body, and its success
//!   ends the hold.

use std::collections::BTreeMap;
use std::sync::Mutex;

use sinomo_core::node::NodeId;

use crate::{DfsMetadataShardConfig, DfsPreparedOperationDigest};

/// One held body: the record recovery refused it under, and how many passes
/// tried it.
#[derive(Clone, Debug)]
struct HeldPrepare {
    digest: DfsPreparedOperationDigest,
    record: Option<DfsMetadataShardConfig>,
    attempts: u64,
}

/// The held bodies of each node, by shard and operation id.
type NodeHolds = BTreeMap<(String, String, String), HeldPrepare>;

static HELD: Mutex<BTreeMap<NodeId, NodeHolds>> = Mutex::new(BTreeMap::new());

fn key(digest: &DfsPreparedOperationDigest) -> (String, String, String) {
    (
        digest.file_system_id.to_string(),
        digest.shard_id.0.clone(),
        digest.operation_id.clone(),
    )
}

/// Whether `node` holds the body `digest` back under `record`: recovery
/// refused it under the same shard record, and no event since ended the hold.
pub(crate) fn held_under(
    node: &NodeId,
    digest: &DfsPreparedOperationDigest,
    record: Option<&DfsMetadataShardConfig>,
) -> bool {
    HELD.lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(node)
        .and_then(|holds| holds.get(&key(digest)))
        .is_some_and(|held| held.digest == *digest && held.record.as_ref() == record)
}

/// Whether `node` holds the body `digest` back under any record.
pub(crate) fn is_held(node: &NodeId, digest: &DfsPreparedOperationDigest) -> bool {
    HELD.lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(node)
        .and_then(|holds| holds.get(&key(digest)))
        .is_some_and(|held| held.digest == *digest)
}

/// Hold `digest` back on `node`: a pass's recovery refused it under
/// `record`. Returns how many passes have now tried it.
pub(crate) fn hold(
    node: &NodeId,
    digest: &DfsPreparedOperationDigest,
    record: Option<DfsMetadataShardConfig>,
) -> u64 {
    let mut held = HELD.lock().unwrap_or_else(|error| error.into_inner());
    let entry = held
        .entry(node.clone())
        .or_default()
        .entry(key(digest))
        .or_insert_with(|| HeldPrepare {
            digest: digest.clone(),
            record: None,
            attempts: 0,
        });
    if entry.digest != *digest {
        // Another body under the same id: the old hold says nothing of it.
        entry.digest = digest.clone();
        entry.attempts = 0;
    }
    entry.record = record;
    entry.attempts += 1;
    entry.attempts
}

/// End the hold of `digest` on `node`: it was recovered.
pub(crate) fn release(node: &NodeId, digest: &DfsPreparedOperationDigest) {
    let mut held = HELD.lock().unwrap_or_else(|error| error.into_inner());
    let Some(holds) = held.get_mut(node) else {
        return;
    };
    if holds
        .get(&key(digest))
        .is_some_and(|entry| entry.digest == *digest)
    {
        holds.remove(&key(digest));
    }
    if holds.is_empty() {
        held.remove(node);
    }
}

/// The bodies `node` holds back, as (operation id, passes that tried it).
#[cfg(test)]
pub(crate) fn held_for_test(node: &NodeId) -> Vec<(String, u64)> {
    HELD.lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(node)
        .map(|holds| {
            holds
                .values()
                .map(|held| (held.digest.operation_id.clone(), held.attempts))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(file_system_id: &crate::DfsFileSystemId, mode: u32) -> DfsPreparedOperationDigest {
        let mut payload = crate::DfsPreparedOperationPayload::for_metadata_effects(
            crate::DfsPreparedOperationScope {
                file_system_id: file_system_id.clone(),
                shard_id: crate::DfsMetadataShardId::new("services"),
                owner_epoch: 3,
                operation_id: "x".into(),
            },
            Vec::new(),
            Vec::new(),
            Vec::new(),
            time::OffsetDateTime::UNIX_EPOCH,
        )
        .unwrap();
        // Two bodies under one id differ in what they carry.
        payload.expected_journal_sequence = Some(u64::from(mode));
        DfsPreparedOperationDigest::at_sequence(&payload, 7).unwrap()
    }

    fn record(
        file_system_id: &crate::DfsFileSystemId,
        nodes: &(NodeId, NodeId),
        epoch: u64,
    ) -> DfsMetadataShardConfig {
        DfsMetadataShardConfig {
            file_system_id: file_system_id.clone(),
            shard_id: "services".into(),
            primary_node_id: nodes.0.clone(),
            replica_node_ids: vec![nodes.1.clone()],
            epoch,
            assignment: crate::DfsMetadataShardAssignment::PathPrefix {
                prefix: "/services".into(),
            },
            default_policy: sinomo_core::DfsObjectPolicy::ReplicatedEventual,
        }
    }

    #[test]
    fn a_held_body_is_skipped_under_its_record_and_tried_again_under_another() {
        let node = sinomo_core::Id::generate();
        let members = (sinomo_core::Id::generate(), sinomo_core::Id::generate());
        let file_system_id = sinomo_core::Id::generate();
        let x = digest(&file_system_id, 1);
        let first = record(&file_system_id, &members, 3);
        assert!(!held_under(&node, &x, Some(&first)));
        assert_eq!(hold(&node, &x, Some(first.clone())), 1);
        assert!(held_under(&node, &x, Some(&first)));
        assert!(is_held(&node, &x));
        // A takeover moved the record: the hold no longer applies.
        let second = record(&file_system_id, &members, 4);
        assert!(!held_under(&node, &x, Some(&second)));
        assert_eq!(hold(&node, &x, Some(second.clone())), 2);
        assert!(held_under(&node, &x, Some(&second)));
        // Another body under the same id is not held.
        let other = digest(&file_system_id, 2);
        assert!(!held_under(&node, &other, Some(&second)));
        // Recovering it ends the hold.
        release(&node, &x);
        assert!(!is_held(&node, &x));
        assert_eq!(held_for_test(&node), Vec::new());
    }
}

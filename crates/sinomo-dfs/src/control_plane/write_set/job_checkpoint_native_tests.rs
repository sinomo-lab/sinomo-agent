//! A cross-shard namespace job's checkpoints on a write-set shard, on the
//! native test runtime: the users shard is on the write-set protocol with A
//! its primary and C and X its other configured members; the root and
//! services shards are B's alone. A configured member that left the write
//! set is not waited for: a job's checkpoint is certified as a commit is,
//! by the write set at the current generation.

use super::commit_native_tests::{cut, members, submit};
use super::participant_takeover_native_tests::snapshot;
use super::*;
use crate::test_runtime::Partition;
use crate::test_support::DfsTestRuntime;
use crate::{DfsObjectKind, DfsObjectMetadata};
use sinomo_core::network::PeerPathVerdict;
use std::time::Duration;

pub(super) struct Cluster {
    pub(super) runtime: DfsTestRuntime,
    pub(super) users: DfsMetadataShardConfig,
    /// The users shard's primary, the jobs' coordinator.
    pub(super) a: NodeId,
    /// A configured users member.
    pub(super) c: NodeId,
    /// The users shard's third configured member.
    pub(super) x: NodeId,
    /// The root and services shards' primary, which the phases reach.
    pub(super) b: NodeId,
}

/// Replicate `path`'s primary's whole journal of `config` to `member`
/// through the ordinary durability barrier.
pub(super) fn catch_up(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    path: &str,
    member: &NodeId,
) {
    let mut service = runtime.metadata_primary_service(path).unwrap();
    let shard_id = crate::DfsMetadataShardId::new(config.shard_id.clone());
    let head = service
        .metadata_backend()
        .unwrap()
        .metadata_prefix_proof(&shard_id)
        .unwrap()
        .expect("the primary has a prefix");
    let current = cut(runtime, config).shard;
    let mut replica_node_ids = current.replica_node_ids.clone();
    replica_node_ids.sort();
    let target = crate::DfsMetadataQuorumSyncTarget {
        file_system_id: current.file_system_id.clone(),
        shard_id,
        primary_node_id: current.primary_node_id.clone(),
        authority_epoch: Some(current.epoch),
        replica_node_ids,
        expected_shard: Some(current.clone()),
        journal_sequence: head.journal_sequence,
        barrier_id: sinomo_core::Id::generate().to_string(),
        state_fingerprint: head.digest.clone(),
        checkpoint_snapshot: None,
    };
    service
        .sync_metadata_shard_to_quorum_intersecting(
            &target,
            std::slice::from_ref(member),
            Duration::from_secs(30),
        )
        .expect("the member catches up");
}

/// Four nodes, every one with a path to every other: the users shard
/// switched to the write set {A, C, X}, A its primary; root and services on
/// B alone, which holds no copy of the users shard. No keeper runs.
pub(super) fn coordinator_on_a_switched_users_shard(name: &str) -> Cluster {
    let (runtime, service, users) =
        crate::test_support::current_native_metadata_service_with_kv_voters(name, 4, "/users")
            .unwrap();
    drop(service);
    let a = users.primary_node_id.clone();
    let others = DfsTestRuntime::ordered_node_ids(name, 4)
        .into_iter()
        .filter(|node| *node != a)
        .collect::<Vec<_>>();
    let (c, x, b) = (others[0].clone(), others[1].clone(), others[2].clone());
    for shard in runtime.metadata_shards().unwrap() {
        if shard.shard_id != users.shard_id {
            runtime
                .reassign_metadata_shard(&shard.file_system_id, &shard.shard_id, b.clone(), Vec::new())
                .unwrap();
        }
    }
    let users = runtime
        .reassign_metadata_shard(
            &users.file_system_id,
            &users.shard_id,
            a.clone(),
            vec![c.clone(), x.clone()],
        )
        .unwrap();
    for node in members(&users) {
        runtime.advertise_metadata_write_set_capability(&node).unwrap();
    }
    for member in [&c, &x] {
        catch_up(&runtime, &users, "/users", member);
    }
    let all = members(&users).into_iter().collect();
    let switch = build_metadata_write_set_switch(&cut(&runtime, &users), &all).unwrap();
    submit(&runtime, &users, &switch);
    for observer in [&a, &b, &c, &x] {
        for peer in [&a, &b, &c, &x].into_iter().filter(|peer| *peer != observer) {
            runtime.set_peer_verdict(observer, peer, PeerPathVerdict::Path, false);
        }
    }
    let users = cut(&runtime, &users).shard;
    Cluster {
        runtime,
        users,
        a,
        c,
        x,
        b,
    }
}

/// Write `path` through the client of its shard's primary, A for the users
/// shard and B otherwise.
pub(super) fn write(cluster: &Cluster, path: &str, bytes: &[u8]) {
    let writer = if path.starts_with("/users") {
        &cluster.a
    } else {
        &cluster.b
    };
    cluster
        .runtime
        .client(writer)
        .unwrap()
        .posix_write_file(
            path,
            bytes,
            crate::DfsWriteOptions::replicated_eventual(vec![writer.clone()]),
        )
        .unwrap();
}

/// The live, non-tombstone objects at `path` in `node`'s copy of `shard`.
pub(super) fn live_at(
    cluster: &Cluster,
    node: &NodeId,
    shard: &str,
    path: &str,
) -> Vec<DfsObjectMetadata> {
    snapshot(&cluster.runtime, node, shard)
        .tables
        .objects
        .into_iter()
        .filter(|object| object.path == path && object.kind != DfsObjectKind::Tombstone)
        .collect()
}

/// X is offline and has left the users write set, which is {A, C} at its
/// next generation; X stays a configured member of the shard. A
/// cross-shard rename A coordinates checkpoints its job without X, and
/// completes.
#[test]
fn native_cross_shard_job_checkpoint_certifies_without_a_member_outside_the_write_set() {
    let cluster = coordinator_on_a_switched_users_shard("native-job-checkpoint-write-set");
    write(&cluster, "/users/moved", b"moved bytes");
    let Cluster {
        runtime, users, a, c, x, b,
    } = &cluster;
    let shrink = build_metadata_write_set_shrink(
        &cut(runtime, users),
        x,
        &DfsMetadataShardBounds { w_floor: 1, n: 3 },
    )
    .unwrap();
    submit(runtime, users, &shrink);
    runtime.partition_node(
        x,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    for observer in [a, b, c] {
        runtime.set_peer_verdict(observer, x, PeerPathVerdict::NoPath, false);
    }
    let record = cut(runtime, users);
    assert!(
        record.shard.replica_node_ids.contains(x),
        "X stays a configured member"
    );
    runtime
        .client(a)
        .unwrap()
        .posix_rename("/users/moved", "/services/moved")
        .expect("the move's checkpoints are certified by the write set {A, C}");
    assert_eq!(live_at(&cluster, b, "services", "/services/moved").len(), 1);
    assert!(live_at(&cluster, a, "users", "/users/moved").is_empty());
    let jobs = snapshot(runtime, a, "users").tables.namespace_jobs;
    assert!(
        jobs.iter()
            .all(|job| job.status != crate::DfsNamespaceJobStatus::Running),
        "the move's job is finished: {jobs:?}"
    );
}

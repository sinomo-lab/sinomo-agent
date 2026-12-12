//! An advisory-lock transition on a write-set shard, on the native test
//! runtime: the users shard is on the write-set protocol with A its primary
//! and C and X its other configured members. The transition's barrier is
//! certified as a commit on the shard is, by the write set at the current
//! generation; a configured member outside it is not waited for.

use super::commit_native_tests::{cut, submit};
use super::job_checkpoint_native_tests::{Cluster, coordinator_on_a_switched_users_shard, write};
use super::*;
use crate::test_runtime::Partition;
use crate::{
    DfsAdvisoryLockCommand, DfsAdvisoryLockMode, DfsAdvisoryLockOutcome, DfsAdvisoryLockRequestId,
    DfsAdvisoryLockSessionId,
};
use sinomo_core::network::PeerPathVerdict;

/// X is offline and has left the users write set, which is {A, C} at its
/// next generation; X stays a configured member of the shard. An exclusive
/// lock on a users file, served by A, is certified by the write set {A, C}
/// and granted.
#[test]
fn native_advisory_lock_transition_certifies_without_a_member_outside_the_write_set() {
    let cluster = coordinator_on_a_switched_users_shard("native-lock-barrier-write-set");
    write(&cluster, "/users/locked", b"locked bytes");
    let Cluster {
        runtime,
        users,
        a,
        c,
        x,
        b,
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
    let locked = runtime
        .client(a)
        .unwrap()
        .posix_advisory_lock(
            "/users/locked",
            DfsAdvisoryLockCommand::Acquire {
                request_id: DfsAdvisoryLockRequestId::new("write-set-acquire"),
                session_id: DfsAdvisoryLockSessionId::new("write-set-session"),
                mode: DfsAdvisoryLockMode::Exclusive,
                blocking: false,
                process_id: None,
            },
        )
        .expect("the lock transition is certified by the write set {A, C}");
    assert!(
        matches!(locked, DfsAdvisoryLockOutcome::Acquired { .. }),
        "the lock is granted: {locked:?}"
    );
}

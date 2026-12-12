//! A request that waits behind another request's running job when the job's
//! shard is taken over, on the native test runtime. The users shard is on the
//! write-set protocol with A its primary and C and X its other members, and
//! only C's keeper runs; the root and services shards are B's alone. A holds
//! the first request's move with its adoption out, and a second request waits
//! at A behind that move's job. C takes the users shard over while A stays
//! connected: A's projection shows C, so the waiting request ends at A as one
//! that met a lost primary does, its requester follows the shard's record,
//! and C answers it.

use super::job_checkpoint_native_tests::{Cluster, live_at, write};
use super::participant_takeover_native_tests::snapshot;
use super::takeover_driver_native_tests::{keep_with_paths, lose};
use super::takeover_loss_native_tests::{record_from, shard_events, wait_until};
use super::*;
use crate::posix_model::DfsPosixError;
use crate::{DfsNamespaceOperation, DfsNamespaceRequestStatus, DfsNetworkMessage};
use std::sync::mpsc;
use std::time::Duration;

/// The bound on every wait this test makes for an event.
const EVENT_BOUND: Duration = Duration::from_secs(90);

fn rename(from: &str, to: &str) -> DfsNamespaceOperation {
    DfsNamespaceOperation::Rename {
        from: from.into(),
        to: to.into(),
    }
}

/// Run `operation` under `id` through B's client on its own thread, sent
/// first to A. The call follows the users shard's record.
fn start(
    cluster: &Cluster,
    id: &str,
    operation: DfsNamespaceOperation,
) -> mpsc::Receiver<Result<(), DfsPosixError>> {
    let mut caller = cluster.runtime.client(&cluster.b).unwrap();
    let primary = cluster.a.clone();
    let id = id.to_owned();
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let done = caller
            .route_namespace_operation_with_request_id(id, primary, operation)
            .map(drop);
        let _ = sender.send(done);
    });
    receiver
}

/// Hold A's phases as A sends them, letting each go on until the adoption,
/// which stays held.
fn hold_adoption(cluster: &Cluster) -> crate::DfsSourcePhasePause {
    let mut pause = cluster
        .runtime
        .pause_remote_namespace_phase(&cluster.a)
        .unwrap();
    loop {
        let captured = pause.wait_captured(EVENT_BOUND).unwrap();
        if let DfsNetworkMessage::NamespaceRequest(command) = &captured.routed_message.message
            && matches!(
                command.operation,
                DfsNamespaceOperation::AdoptObjectAtPath { .. }
            )
        {
            return pause;
        }
        // The next phase's hold is in place before this one goes on.
        let next = cluster
            .runtime
            .pause_remote_namespace_phase(&cluster.a)
            .unwrap();
        drop(std::mem::replace(&mut pause, next));
    }
}

/// Whether `node`'s copy of the users shard holds the request `id` of B
/// pending.
fn pending_at(cluster: &Cluster, node: &NodeId, id: &str) -> bool {
    snapshot(&cluster.runtime, node, "users")
        .tables
        .namespace_requests
        .iter()
        .any(|row| {
            row.requester_node_id == cluster.b
                && row.request_id == id
                && row.status == DfsNamespaceRequestStatus::Pending
        })
}

/// Two requests from B rename the same file. The first one's adoption is
/// held at A, so its job runs there; the second waits at A behind that job.
/// C takes the users shard over with A still connected. The second request is
/// answered through C, which finishes the first one's move: the source is
/// gone. It does not wait at A until its caller leaves.
#[test]
fn native_request_waiting_behind_a_job_follows_the_job_shard_to_its_successor() {
    let cluster = super::job_checkpoint_native_tests::coordinator_on_a_switched_users_shard(
        "native-waiting-request-takeover",
    );
    keep_with_paths(&cluster.runtime, &cluster.users, &[&cluster.c]);
    write(&cluster, "/users/moved", b"moved bytes");
    let first = start(
        &cluster,
        &sinomo_core::Id::generate().to_string(),
        rename("/users/moved", "/services/moved"),
    );
    let pause = hold_adoption(&cluster);
    let second_id = sinomo_core::Id::generate().to_string();
    let second = start(
        &cluster,
        &second_id,
        rename("/users/moved", "/services/moved"),
    );
    let Cluster {
        runtime,
        users,
        a,
        c,
        x,
        b,
    } = &cluster;
    wait_until("the second request waits at A", runtime, &[a], || {
        pending_at(&cluster, a, &second_id)
    });
    assert!(
        matches!(second.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "the second request waits behind the first one's job"
    );

    // C's keeper acts on its own verdict at once and asks X, so X's and B's
    // verdicts are in place first; X then corroborates instead of vetoing.
    lose(runtime, &[x, b, c], a);
    wait_until(
        "C takes the users shard over and activates",
        runtime,
        &[c],
        || !shard_events(runtime, c, users, DfsMetadataTakeoverEvent::ACTIVATED).is_empty(),
    );
    assert_eq!(&record_from(runtime, users, c).shard.primary_node_id, c);
    let answered = second
        .recv_timeout(EVENT_BOUND)
        .expect("the waiting request is answered through C, not left until its caller leaves");
    assert!(
        matches!(&answered, Err(DfsPosixError::NotFound { .. })),
        "C answers the second request after the move: {answered:?}"
    );

    drop(pause);
    first
        .recv_timeout(EVENT_BOUND)
        .expect("the first request's call ends")
        .expect("C answers the first request's move");
    assert_eq!(live_at(&cluster, b, "services", "/services/moved").len(), 1);
    assert!(live_at(&cluster, c, "users", "/users/moved").is_empty());
}

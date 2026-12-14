//! A cross-shard directory move's custody across the loss of its
//! coordinator or of its destination, on the native test runtime.
//!
//! Every object the move moves is reserved on its source shard: the root by
//! the checkpoint of the move's start, each child by the checkpoint of the
//! scan page that schedules it. A coordinator or a destination that takes
//! over finishes each object's step from its reservation.

use super::adoption_takeover_native_tests::{prepared_operations, prepared_record};
use super::commit_native_tests::{catch_up, hold_replies, release, switch_services};
use super::job_checkpoint_native_tests::{Cluster, live_at, write};
use super::job_phase_takeover_native_tests::{
    EVENT_BOUND, c_takes_over, coordinator_on_a_switched_users_shard, hold_phase,
    phase_request_rows, read, reservations, retires_source, start, stop_before_body,
};
use super::participant_takeover_native_tests::snapshot;
use super::takeover_driver_native_tests::{keep_with_paths, lose};
use super::takeover_loss_native_tests::{record_from, wait_until};
use super::*;
use crate::DfsSourceFamilyReservationState as State;
use crate::test_runtime::Partition;
use crate::test_support::DfsTestRuntime;
use crate::{
    DfsNamespaceJobFrame, DfsNamespaceJobKind, DfsNamespaceJobStatus, DfsNamespaceOperation,
    DfsObjectKind, DfsObjectMetadata, DfsPreparedMetadataEffect, DfsPreparedOperationPayload,
    DfsPreparedOperationScope, DfsPreparedOperationStatus,
};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

/// The tree every test moves, under `root`: the root, a file, a child
/// directory and a file in it, in creation order.
fn tree(root: &str) -> [String; 4] {
    [
        root.to_owned(),
        format!("{root}/f"),
        format!("{root}/sub"),
        format!("{root}/sub/g"),
    ]
}

/// The path `path` moves to when `from` moves to `to`.
fn moved_path(path: &str, from: &str, to: &str) -> String {
    format!(
        "{to}{}",
        path.strip_prefix(from).expect("a path of the tree")
    )
}

/// Create the tree under `root` through `node`'s client.
fn create_tree(runtime: &DfsTestRuntime, node: &NodeId, root: &str) {
    let [root, f, sub, g] = tree(root);
    let mut client = runtime.client(node).unwrap();
    client.posix_mkdir(&root).unwrap();
    client
        .posix_write_file(
            &f,
            b"f bytes",
            crate::DfsWriteOptions::replicated_eventual(vec![node.clone()]),
        )
        .unwrap();
    client.posix_mkdir(&sub).unwrap();
    client
        .posix_write_file(
            &g,
            b"g bytes",
            crate::DfsWriteOptions::replicated_eventual(vec![node.clone()]),
        )
        .unwrap();
}

/// The live objects of the tree under `root` in `node`'s copy of `shard`,
/// in the tree's order.
fn tree_objects(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    shard: &str,
    root: &str,
) -> Vec<Vec<DfsObjectMetadata>> {
    let objects = snapshot(runtime, node, shard).tables.objects;
    tree(root)
        .iter()
        .map(|path| {
            objects
                .iter()
                .filter(|object| object.path == *path && object.kind != DfsObjectKind::Tombstone)
                .cloned()
                .collect()
        })
        .collect()
}

/// The statuses of the directory move jobs of `root` in `node`'s copy of
/// `shard`, receipts included.
fn directory_move_jobs(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    shard: &str,
    root: &str,
) -> Vec<DfsNamespaceJobStatus> {
    let copy = snapshot(runtime, node, shard);
    copy.tables
        .namespace_jobs
        .iter()
        .filter(|row| {
            row.root_path == root
                && row.kind == DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries
        })
        .map(|row| row.status.clone())
        .chain(
            copy.tables
                .namespace_job_receipts
                .iter()
                .filter(|receipt| {
                    receipt.kind == DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries
                })
                .map(|receipt| receipt.status.clone()),
        )
        .collect()
}

/// The Running destination reservations in `node`'s copy of `shard`.
fn running_destination_reservations(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    shard: &str,
) -> Vec<String> {
    snapshot(runtime, node, shard)
        .tables
        .namespace_jobs
        .iter()
        .filter(|row| {
            row.kind == DfsNamespaceJobKind::DirectoryMoveDestinationReservation
                && row.status == DfsNamespaceJobStatus::Running
        })
        .map(|row| row.job_id.clone())
        .collect()
}

/// Record, in order, the steps `node` publishes of the reservation of the
/// object at `path`, as its attempt and state (a body is seen before its
/// prepare; one prepared again, or no step from the last, records nothing).
/// With `hold_claim`, the first claim's body waits until the returned
/// sender lets it go on, and the receiver reports the claimed scope. The
/// guard ends the hook.
#[allow(clippy::type_complexity)]
fn record_steps_of(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    path: &str,
    hold_claim: bool,
) -> (
    Arc<Mutex<Vec<(u32, State)>>>,
    mpsc::Receiver<DfsPreparedOperationScope>,
    mpsc::SyncSender<()>,
    Box<dyn std::any::Any + Send>,
) {
    let steps = Arc::new(Mutex::new(Vec::<(u32, State)>::new()));
    let recorded = Arc::clone(&steps);
    let last = Mutex::new(None::<crate::DfsSourceFamilyReservation>);
    let (claimed, claim_seen) = mpsc::sync_channel(1);
    let (proceed, proceed_seen) = mpsc::sync_channel::<()>(1);
    let stop = Mutex::new(hold_claim.then_some((claimed, proceed_seen)));
    let path = path.to_owned();
    let hook = crate::runtime_host::install_daemon_dfs_pre_dispatch_test_hook(
        runtime.data_dir(node),
        Arc::new(move |point, _, _| {
            let crate::runtime_host::DaemonDfsPreDispatchTestPoint::BeforeMetadataEffectPrepare {
                payload,
            } = point
            else {
                return Ok(());
            };
            let Some(next) = payload
                .metadata_effects
                .iter()
                .find_map(|effect| match effect {
                    DfsPreparedMetadataEffect::PutNamespaceJob { job } => job
                        .source_family_reservation()
                        .filter(|reservation| reservation.source_path == path)
                        .cloned(),
                    _ => None,
                })
            else {
                return Ok(());
            };
            let step = (next.attempt, next.state.clone());
            {
                let mut last = last.lock().unwrap();
                if last
                    .as_ref()
                    .is_none_or(|last| *last != next && last.may_become(&next))
                {
                    recorded.lock().unwrap().push(step.clone());
                    *last = Some(next);
                }
            }
            if let (_, State::Claimed { target }) = step
                && let Some((claimed, proceed)) = stop.lock().unwrap().take()
            {
                claimed.send(target).unwrap();
                // Ends on the go-ahead, or when the test drops it.
                let _ = proceed.recv();
            }
            Ok(())
        }),
    );
    (steps, claim_seen, proceed, Box::new(hook))
}

/// Whether `payload` records the step after the adoption of the object at
/// `path` in the directory move of `root`: its job keeps the object's
/// completion and no longer holds its adoption.
fn records_adoption_step(payload: &DfsPreparedOperationPayload, root: &str, path: &str) -> bool {
    payload.metadata_effects.iter().any(|effect| {
        matches!(effect,
            DfsPreparedMetadataEffect::PutNamespaceJob { job }
                if job.root_path == root
                    && job.kind == DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries
                    && job.pending_frames.iter().any(|frame| matches!(frame,
                        DfsNamespaceJobFrame::CrossShardComplete { old_path, .. } if old_path == path))
                    && !job.pending_frames.iter().any(|frame| matches!(frame,
                        DfsNamespaceJobFrame::CrossShardAdopt { old_path, .. } if old_path == path)))
    })
}

/// Where the coordinator of a directory move is lost.
#[derive(Clone, Copy, Debug)]
enum CoordinatorStop {
    /// Before it retires the object's source, the destination having
    /// committed the object's adoption: the reservation is claimed.
    Adopted,
    /// Before it records the object's adopt step, having retired the source
    /// in the body that released the reservation.
    Retired,
}

/// A directory move from `/users/dir` to `/services/dir` that A
/// coordinates and is lost at `stop` in the step of the object at `object`:
/// C, taking the users shard over, finishes that step from the object's
/// reservation and the rest of the move after it. Every object moves once,
/// keeping its identity, every reservation is settled and the move
/// finishes once.
fn directory_move_coordinator_lost(name: &str, object: &str, stop: CoordinatorStop) {
    let (from, to) = ("/users/dir", "/services/dir");
    let cluster = coordinator_on_a_switched_users_shard(name);
    create_tree(&cluster.runtime, &cluster.a, from);
    let original = tree_objects(&cluster.runtime, &cluster.a, "users", from);
    assert!(
        original.iter().all(|objects| objects.len() == 1),
        "{original:?}"
    );
    let watched = object.to_owned();
    let (stopped, go_on, stop_hook) = match stop {
        CoordinatorStop::Adopted => stop_before_body(&cluster, &cluster.a, move |payload| {
            retires_source(payload, &watched)
        }),
        CoordinatorStop::Retired => stop_before_body(&cluster, &cluster.a, move |payload| {
            records_adoption_step(payload, from, &watched)
        }),
    };
    let call = start(
        &cluster,
        DfsNamespaceOperation::Rename {
            from: from.into(),
            to: to.into(),
        },
    );
    stopped
        .recv_timeout(EVENT_BOUND)
        .expect("A reaches the step it stops before");
    let destination = moved_path(object, from, to);
    let adopted = live_at(&cluster, &cluster.b, "services", &destination);
    assert_eq!(adopted.len(), 1, "B adopted the object: {adopted:?}");
    let (held, _) = reservations(&cluster, &cluster.a, "users");
    let reservation = held
        .iter()
        .find(|reservation| reservation.source_path == object)
        .unwrap_or_else(|| panic!("the object is reserved: {held:?}"));
    match stop {
        CoordinatorStop::Adopted => {
            assert!(
                matches!(reservation.state, State::Claimed { .. }),
                "B claimed the object's reservation: {reservation:?}"
            );
            assert_eq!(live_at(&cluster, &cluster.a, "users", object).len(), 1);
        }
        CoordinatorStop::Retired => {
            assert!(
                matches!(
                    reservation.state,
                    State::Released {
                        outcome: crate::DfsSourceFamilyReservationOutcome::Committed { .. },
                    }
                ),
                "the retirement released the reservation as committed: {reservation:?}"
            );
            assert!(live_at(&cluster, &cluster.a, "users", object).is_empty());
        }
    }
    let held_step = (reservation.attempt, reservation.state.clone());
    let (steps, _, _, recording) = record_steps_of(&cluster.runtime, &cluster.c, object, false);
    c_takes_over(
        &cluster,
        Partition {
            kv: true,
            dfs: true,
        },
        None,
    );
    go_on.send(()).unwrap();
    drop(stop_hook);
    call.recv_timeout(EVENT_BOUND)
        .expect("the call ends once C answers it")
        .unwrap();
    drop(recording);
    let steps = steps.lock().unwrap().clone();
    match stop {
        // A claim whose adoption committed is never given back: C's one step
        // of it releases the claimed attempt as committed.
        CoordinatorStop::Adopted => assert!(
            matches!(
                steps.as_slice(),
                [(
                    0,
                    State::Released {
                        outcome: crate::DfsSourceFamilyReservationOutcome::Committed { .. },
                    }
                )]
            ),
            "{steps:?}"
        ),
        // A released reservation takes no further step: C at most recovers
        // the body in which A released it, and settles it.
        CoordinatorStop::Retired => {
            assert!(steps.iter().all(|step| *step == held_step), "{steps:?}")
        }
    }
    // The bytes stay on A, which is lost; each moved entry names them.
    let moved = tree_objects(&cluster.runtime, &cluster.b, "services", to);
    for (before, after) in original.iter().zip(&moved) {
        assert_eq!(after.len(), 1, "every object moved once: {moved:?}");
        assert_eq!(after[0].object_id, before[0].object_id);
        assert_eq!(after[0].content_hash, before[0].content_hash);
    }
    assert!(
        tree_objects(&cluster.runtime, &cluster.c, "users", from)
            .iter()
            .all(Vec::is_empty),
        "every source is retired"
    );
    assert_eq!(reservations(&cluster, &cluster.c, "users"), (Vec::new(), 4));
    assert_eq!(
        directory_move_jobs(&cluster.runtime, &cluster.c, "users", from),
        [DfsNamespaceJobStatus::Completed],
        "the move finished once"
    );
    assert!(running_destination_reservations(&cluster.runtime, &cluster.b, "services").is_empty());
    assert_eq!(phase_request_rows(&cluster), Vec::<String>::new());
}

#[test]
fn native_directory_root_a_lost_coordinator_had_adopted_is_completed_from_its_claim() {
    directory_move_coordinator_lost(
        "native-dir-custody-root-adopted",
        "/users/dir",
        CoordinatorStop::Adopted,
    );
}

#[test]
fn native_directory_root_a_lost_coordinator_had_retired_finishes_from_its_reservation() {
    directory_move_coordinator_lost(
        "native-dir-custody-root-retired",
        "/users/dir",
        CoordinatorStop::Retired,
    );
}

#[test]
fn native_directory_child_a_lost_coordinator_had_adopted_is_completed_from_its_claim() {
    directory_move_coordinator_lost(
        "native-dir-custody-child-adopted",
        "/users/dir/f",
        CoordinatorStop::Adopted,
    );
}

#[test]
fn native_directory_child_a_lost_coordinator_had_retired_finishes_from_its_reservation() {
    directory_move_coordinator_lost(
        "native-dir-custody-child-retired",
        "/users/dir/f",
        CoordinatorStop::Retired,
    );
}

/// A child of a moving directory is reserved from the checkpoint of the
/// scan page that schedules it: while the move waits on the adoption of
/// another child of that page, a write to it is refused as busy, and the
/// move completes with the generation it captured.
#[test]
fn native_write_to_a_moving_directory_child_is_refused_busy_and_the_move_keeps_its_capture() {
    let (from, to) = ("/users/dir", "/services/dir");
    let cluster = coordinator_on_a_switched_users_shard("native-dir-custody-busy");
    create_tree(&cluster.runtime, &cluster.a, from);
    // The page schedules `f`, `f2` and `sub`; `f`, the last pushed, is
    // adopted first.
    let f2 = format!("{from}/f2");
    write(&cluster, &f2, b"f2 bytes");
    let original = live_at(&cluster, &cluster.a, "users", &f2).remove(0);
    let call = start(
        &cluster,
        DfsNamespaceOperation::Rename {
            from: from.into(),
            to: to.into(),
        },
    );
    let (pause, _) = hold_phase(&cluster, |operation| {
        matches!(operation, DfsNamespaceOperation::AdoptObjectAtPath { object, .. }
            if object.path == format!("{to}/f"))
    });
    let (held, _) = reservations(&cluster, &cluster.a, "users");
    assert!(
        held.iter().any(|reservation| reservation.source_path == f2
            && reservation.expected_source == original
            && reservation.state == State::Bound),
        "the scan page's checkpoint reserved the child: {held:?}"
    );
    let refused = cluster
        .runtime
        .client(&cluster.a)
        .unwrap()
        .posix_write_file(
            &f2,
            b"other bytes",
            crate::DfsWriteOptions::replicated_eventual(vec![cluster.a.clone()]),
        );
    assert!(
        matches!(
            refused,
            Err(crate::DfsPosixError::Dfs(crate::DfsError::Busy { .. }))
        ),
        "a write to a moving child is refused as busy: {refused:?}"
    );
    drop(pause);
    call.recv_timeout(EVENT_BOUND)
        .expect("the move completes")
        .unwrap();
    let live = live_at(&cluster, &cluster.b, "services", &format!("{to}/f2"));
    assert_eq!(live.len(), 1, "one file: {live:?}");
    assert_eq!(live[0].object_id, original.object_id);
    assert_eq!(live[0].content_hash, original.content_hash);
    assert_eq!(read(&cluster, &format!("{to}/f2")), b"f2 bytes");
    assert!(live_at(&cluster, &cluster.a, "users", &f2).is_empty());
    assert_eq!(reservations(&cluster, &cluster.a, "users"), (Vec::new(), 5));
}

/// The services shard switched to the write-set protocol with P its
/// primary and B and C its other members, the users and root shards moved
/// to B, and the tree created under `from` on B: a move of it into services
/// is coordinated by B, its source shard's primary, so the loss of P, the
/// target shard's primary, takes neither with it.
fn directory_move_coordinated_by_b(
    name: &str,
    from: &str,
) -> (
    DfsTestRuntime,
    DfsMetadataShardConfig,
    NodeId,
    NodeId,
    NodeId,
) {
    let (runtime, _service, config) =
        crate::test_support::current_native_metadata_service_with_kv_voters(name, 3, "/services")
            .unwrap();
    drop(_service);
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    for shard_id in ["root", "users"] {
        let shard = runtime
            .metadata_shards()
            .unwrap()
            .into_iter()
            .find(|shard| shard.shard_id == shard_id)
            .unwrap();
        let replicas = std::iter::once(shard.primary_node_id.clone())
            .chain(shard.replica_node_ids.iter().cloned())
            .filter(|node| *node != b)
            .collect();
        runtime
            .reassign_metadata_shard(&shard.file_system_id, shard_id, b.clone(), replicas)
            .unwrap();
    }
    let (runtime, config) = switch_services(runtime, config, None);
    assert_eq!(config.primary_node_id, p);
    create_tree(&runtime, &b, from);
    for member in [&b, &c] {
        catch_up(&runtime, &config, member);
    }
    (runtime, config, p, b, c)
}

/// Where the destination of a directory move is lost.
#[derive(Clone, Copy, Debug)]
enum TargetStop {
    /// After its claim of the object's reservation reached the source and
    /// before it prepared the object's adoption.
    Claimed,
    /// After its prepare of the object's adoption is durable on both other
    /// members and before it commits it.
    Prepared,
}

/// A directory move from `/users/dir` to `/services/dir` coordinated by B,
/// whose destination's primary P is lost at `stop` in the adoption of the
/// object at `object`: a member takes the services shard over, and the
/// coordinator finishes that object's step from its reservation: a claim
/// that prepared nothing is given back and claimed again at the
/// successor's epoch; a prepared adoption is recovered under its
/// `recover:` id when the move sends it again. Every object moves once and
/// the move finishes once.
fn directory_move_target_lost(name: &str, object: &str, stop: TargetStop) {
    let (from, to) = ("/users/dir", "/services/dir");
    let (mut runtime, config, p, b, c) = directory_move_coordinated_by_b(name, from);
    let original = tree_objects(&runtime, &b, "users", from);
    assert!(
        original.iter().all(|objects| objects.len() == 1),
        "{original:?}"
    );
    let (steps, claim_seen, proceed, hook) = record_steps_of(&runtime, &b, object, true);
    let mut requester = runtime.client(&b).unwrap();
    // A bound for the test only.
    requester.set_transport_operation_deadline(Some(Instant::now() + Duration::from_secs(90)));
    let claimed = std::thread::scope(|scope| {
        let rename = scope.spawn(move || requester.posix_rename(from, to));
        let claimed_scope = claim_seen
            .recv_timeout(Duration::from_secs(60))
            .expect("the target claims the object's reservation");
        assert_eq!(claimed_scope.owner_epoch, config.epoch);
        match stop {
            TargetStop::Claimed => {
                // P is cut off before its claim's answer reaches it: the
                // claim commits at the source, and P prepares nothing.
                keep_with_paths(&runtime, &config, &[&b, &c]);
                runtime.partition_node(
                    &p,
                    Partition {
                        kv: true,
                        dfs: true,
                    },
                );
                proceed.send(()).unwrap();
                drop(proceed);
            }
            TargetStop::Prepared => {
                // The adoption P prepares under the claim reaches B and C; P
                // hears neither acknowledgement, so it never commits.
                let gates = [&b, &c].map(|member| hold_replies(&runtime, &config, member));
                proceed.send(()).unwrap();
                drop(proceed);
                let deadline = Instant::now() + Duration::from_secs(60);
                while ![&b, &c].into_iter().all(|member| {
                    prepared_record(&runtime, member, &config, &claimed_scope.operation_id)
                        .is_some_and(|record| record.status == DfsPreparedOperationStatus::Prepared)
                }) {
                    assert!(
                        Instant::now() < deadline,
                        "both members never hold the target's adoption prepare: {:?}",
                        [&p, &b, &c].map(|node| prepared_operations(&runtime, node, &config)),
                    );
                    std::thread::sleep(Duration::from_millis(100));
                }
                keep_with_paths(&runtime, &config, &[&b, &c]);
                runtime.stop_node(&p).unwrap();
                for gate in &gates {
                    release(gate);
                }
            }
        }
        lose(&runtime, &[&b, &c], &p);
        wait_until("a member takes over", &runtime, &[&b, &c], || {
            record_from(&runtime, &config, &b).shard.primary_node_id != p
        });
        // The call may end either way: once the move finishes, or at its
        // bound. The move itself is the job's.
        let _ = rename.join().unwrap();
        claimed_scope
    });
    let successor = record_from(&runtime, &config, &b).shard;
    assert_eq!(successor.epoch, config.epoch + 1);
    wait_until("the move finishes", &runtime, &[&b, &c], || {
        directory_move_jobs(&runtime, &b, "users", from) == [DfsNamespaceJobStatus::Completed]
    });
    drop(hook);
    let steps = steps.lock().unwrap().clone();
    match stop {
        // Given back once, at the next attempt, and claimed again by the
        // successor at its epoch for the same adoption, which commits as the
        // successor's own prepare.
        TargetStop::Claimed => {
            let again = DfsPreparedOperationScope {
                owner_epoch: successor.epoch,
                ..claimed.clone()
            };
            assert!(
                matches!(steps.as_slice(), [
                    (0, State::Bound),
                    (0, State::Claimed { target: first }),
                    (1, State::Bound),
                    (1, State::Claimed { target: second }),
                    (1, State::Released { outcome: crate::DfsSourceFamilyReservationOutcome::Committed { digest, .. } }),
                ] if *first == claimed && *second == again
                    && digest.operation_id == claimed.operation_id
                    && digest.owner_epoch == successor.epoch),
                "{steps:?}"
            );
        }
        // A claim whose adoption is live is never given back: its one
        // attempt is released as committed by the successor's replacement.
        TargetStop::Prepared => assert!(
            matches!(steps.as_slice(), [
                (0, State::Bound),
                (0, State::Claimed { target }),
                (0, State::Released { outcome: crate::DfsSourceFamilyReservationOutcome::Committed { digest, .. } }),
            ] if *target == claimed && digest.operation_id.starts_with("recover:")
                && crate::metadata_records::commits_claimed_adoption(&claimed, digest)),
            "{steps:?}"
        ),
    }
    let s = successor.primary_node_id.clone();
    let moved = tree_objects(&runtime, &s, "services", to);
    for (before, after) in original.iter().zip(&moved) {
        assert_eq!(after.len(), 1, "every object moved once: {moved:?}");
        assert_eq!(after[0].object_id, before[0].object_id);
    }
    let mut reader = runtime.client(&b).unwrap();
    assert_eq!(
        reader
            .posix_read_file_distributed(&format!("{to}/f"))
            .unwrap(),
        b"f bytes"
    );
    assert!(matches!(
        reader.posix_stat_distributed(from),
        Err(crate::DfsPosixError::NotFound { .. })
    ));
    drop(reader);
    let tables = snapshot(&runtime, &b, "users").tables;
    assert!(
        tables
            .namespace_jobs
            .iter()
            .all(|job| job.source_family_reservation().is_none()),
        "every reservation is settled"
    );
    assert_eq!(
        tables
            .namespace_job_receipts
            .iter()
            .filter(|receipt| receipt.kind == DfsNamespaceJobKind::SourceFamilyReservation)
            .count(),
        4
    );
    assert!(running_destination_reservations(&runtime, &s, "services").is_empty());
    runtime.close().unwrap();
}

#[test]
fn native_directory_root_claim_of_a_lost_target_that_prepared_nothing_is_claimed_again() {
    directory_move_target_lost(
        "native-dir-claim-root-target-loss",
        "/users/dir",
        TargetStop::Claimed,
    );
}

#[test]
fn native_directory_child_claim_of_a_lost_target_that_prepared_nothing_is_claimed_again() {
    directory_move_target_lost(
        "native-dir-claim-child-target-loss",
        "/users/dir/f",
        TargetStop::Claimed,
    );
}

#[test]
fn native_directory_root_prepared_at_a_lost_target_is_recovered_when_its_move_sends_it_again() {
    directory_move_target_lost(
        "native-dir-adopt-root-target-loss",
        "/users/dir",
        TargetStop::Prepared,
    );
}

#[test]
fn native_directory_child_prepared_at_a_lost_target_is_recovered_when_its_move_sends_it_again() {
    directory_move_target_lost(
        "native-dir-adopt-child-target-loss",
        "/users/dir/f",
        TargetStop::Prepared,
    );
}

/// The bodies published on the users shard while a directory of `files`
/// files moves to services, A coordinating with no loss: returns the bodies
/// per moved object and the commits the shard's journal recorded per moved
/// object. Reported, not asserted against a bound.
fn source_shard_commits_per_moved_object(name: &str, files: usize) -> (f64, f64) {
    let (from, to) = ("/users/big", "/services/big");
    let cluster = coordinator_on_a_switched_users_shard(name);
    let mut client = cluster.runtime.client(&cluster.a).unwrap();
    client.posix_mkdir(from).unwrap();
    for index in 0..files {
        client
            .posix_write_file(
                &format!("{from}/file-{index:04}"),
                b"bytes",
                crate::DfsWriteOptions::replicated_eventual(vec![cluster.a.clone()]),
            )
            .unwrap();
    }
    drop(client);
    let bodies = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
    let counted = Arc::clone(&bodies);
    let users = cluster.users.shard_id.clone();
    let hook = crate::runtime_host::install_daemon_dfs_pre_dispatch_test_hook(
        cluster.runtime.data_dir(&cluster.a),
        Arc::new(move |point, _, _| {
            if let crate::runtime_host::DaemonDfsPreDispatchTestPoint::BeforeMetadataEffectPrepare {
                payload,
            } = point
                && payload.shard_id.0 == users
            {
                counted.lock().unwrap().insert(payload.operation_id.clone());
            }
            Ok(())
        }),
    );
    let head = |cluster: &Cluster| {
        snapshot(&cluster.runtime, &cluster.a, &cluster.users.shard_id)
            .prefix_proof
            .journal_sequence
    };
    let before = head(&cluster);
    cluster
        .runtime
        .client(&cluster.a)
        .unwrap()
        .posix_rename(from, to)
        .unwrap();
    let after = head(&cluster);
    drop(hook);
    let moved = (files + 1) as f64;
    let bodies = bodies.lock().unwrap().len() as f64 / moved;
    let journal = (after - before) as f64 / moved;
    assert_eq!(
        live_at(&cluster, &cluster.b, "services", &format!("{to}/file-0000")).len(),
        1
    );
    (bodies, journal)
}

/// Measures the source shard's commits per moved object for a directory of
/// 200 files (two scan pages). Run it by name: a move this large outgrows the
/// fixture's bounded RPC observation window, whose close then keeps the
/// fixture.
#[test]
#[ignore = "measurement; run by name"]
fn native_large_directory_move_source_shard_commits_per_moved_object() {
    let (bodies, journal) =
        source_shard_commits_per_moved_object("native-dir-custody-commit-count", 200);
    eprintln!(
        "source-shard bodies per moved object: {bodies:.3}; journal entries per moved object: {journal:.3}"
    );
}

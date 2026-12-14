//! A cross-shard adoption's outcome across a takeover of its target shard,
//! on the native test runtime: every node is a cluster-KV voter, so stopping
//! the target shard's primary leaves a voter quorum that elects and commits.
//!
//! A target that took over holds no witness of the source's claim, so its
//! answer comes from the shard's rows: the outcome of the adoption's whole
//! prepare chain, the original prepare and every `recover:` replacement.

use super::commit_native_tests::{
    catch_up, directory, hold_replies, primary, release, shard_root, switch_services,
};
use super::takeover_driver_native_tests::{keep_with_paths, lose};
use super::takeover_loss_native_tests::{record_from, wait_until};
use super::takeover_native_tests::{prepare_unknown, shard_id_of};
use super::*;
use crate::source_adoption::{DfsSourceAdoptionOutcome as Outcome, actor_for_root};
use crate::test_runtime::executor;
use crate::test_support::DfsTestRuntime;
use crate::{
    DfsPreparedMetadataEffect, DfsPreparedOperationDigest, DfsPreparedOperationPayload,
    DfsPreparedOperationRecord, DfsPreparedOperationScope, DfsPreparedOperationStatus,
};
use std::time::{Duration, Instant};

/// `operation`'s prepared record in `node`'s copy of the shard.
pub(super) fn prepared_record(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    config: &DfsMetadataShardConfig,
    operation: &str,
) -> Option<DfsPreparedOperationRecord> {
    use crate::DfsMetadataBackend as _;
    crate::LocalSobjMetadataBackend::open_for_inspection(
        shard_id_of(config),
        shard_root(runtime, node, config),
    )
    .ok()?
    .prepared_operation_record(operation)
    .ok()
    .flatten()
}

/// Every prepared operation's id and status in `node`'s copy of the shard.
pub(super) fn prepared_operations(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    config: &DfsMetadataShardConfig,
) -> Vec<(String, DfsPreparedOperationStatus)> {
    use crate::DfsMetadataBackend as _;
    crate::LocalSobjMetadataBackend::open_for_inspection(
        shard_id_of(config),
        shard_root(runtime, node, config),
    )
    .and_then(|backend| backend.list_prepared_operations())
    .map(|records| {
        records
            .into_iter()
            .map(|record| (record.digest.operation_id.clone(), record.status))
            .collect()
    })
    .unwrap_or_default()
}

/// The first outcome `read` gives once the answering node's inspection cut
/// is certified: a busy writer or a cut still being published reads as
/// unavailable, which settles nothing.
fn settled_outcome(
    what: &str,
    runtime: &DfsTestRuntime,
    nodes: &[&NodeId],
    mut read: impl FnMut() -> Result<Option<Outcome>, String>,
) -> Outcome {
    let mut settled = None;
    wait_until(what, runtime, nodes, || match read() {
        Ok(Some(Outcome::Unavailable)) | Ok(None) | Err(_) => false,
        Ok(Some(outcome)) => {
            settled = Some(outcome);
            true
        }
    });
    settled.expect("an outcome settled")
}

/// Abort the prepare `digest` on `shard` through `node`'s own service at the
/// record's current epoch, with one body retried while the write set cannot
/// acknowledge yet. The shard has no producer that aborts an adoption's
/// prepare; this is the guarded kernel's own abort of a prepared body.
fn abort_prepare(
    runtime: &DfsTestRuntime,
    shard: &DfsMetadataShardConfig,
    node: &NodeId,
    digest: &DfsPreparedOperationDigest,
    operation: &str,
) {
    let payload = DfsPreparedOperationPayload::for_metadata_effects(
        DfsPreparedOperationScope {
            file_system_id: shard.file_system_id.clone(),
            shard_id: shard_id_of(shard),
            owner_epoch: shard.epoch,
            operation_id: operation.into(),
        },
        Vec::new(),
        Vec::new(),
        vec![DfsPreparedMetadataEffect::ResolvePreparedOperation {
            digest: digest.clone(),
            status: DfsPreparedOperationStatus::Aborted,
        }],
        time::OffsetDateTime::now_utc(),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let attempt = (|| -> Result<(), String> {
            let mut service = crate::runtime_host::open_dfs_runtime_service_on_shard(
                runtime.data_dir(node),
                Some(executor().handle()),
                shard,
            )
            .map_err(|error| error.to_string())?;
            service
                .transport
                .set_operation_deadline(Some(Instant::now() + Duration::from_secs(5)));
            let published = service.publish_prepared_operation(payload.clone());
            service.transport.set_operation_deadline(None);
            published.map(drop).map_err(|error| format!("{error:?}"))
        })();
        match attempt {
            Ok(()) => return,
            Err(error) => assert!(
                Instant::now() < deadline,
                "{operation} never commits: {error}"
            ),
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A prepared change X to a services directory, durable on B and C while P
/// never hears their acknowledgements, and then P stopped and the surviving
/// members taking over. Returns the runtime, the shard as configured before
/// the takeover, X's digest and the shard record after it.
fn prepared_across_a_takeover(
    name: &str,
    operation: &str,
    before_stop: impl FnOnce(&DfsTestRuntime, &DfsMetadataShardConfig),
) -> (
    DfsTestRuntime,
    DfsMetadataShardConfig,
    DfsPreparedOperationDigest,
    DfsMetadataShardConfig,
) {
    let (mut runtime, config) = super::commit_native_tests::switched_with_kv_voters(name, None);
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    let current = {
        let mut service = primary(&runtime);
        directory(&mut service, &format!("/services/{operation}"))
    };
    for member in [&b, &c] {
        catch_up(&runtime, &config, member);
    }
    let gates = [&b, &c].map(|member| hold_replies(&runtime, &config, member));
    prepare_unknown(&runtime, &config, &current, operation);
    wait_until("both members hold X", &runtime, &[&b, &c], || {
        [&b, &c]
            .into_iter()
            .all(|member| prepared_record(&runtime, member, &config, operation).is_some())
    });
    let x = prepared_record(&runtime, &b, &config, operation)
        .unwrap()
        .digest;
    before_stop(&runtime, &config);
    keep_with_paths(&runtime, &config, &[&b, &c]);
    runtime.stop_node(&p).unwrap();
    for gate in &gates {
        release(gate);
    }
    lose(&runtime, &[&b, &c], &p);
    wait_until("a member takes over", &runtime, &[&b, &c], || {
        record_from(&runtime, &config, &b).shard.primary_node_id != p
    });
    let successor = record_from(&runtime, &config, &b).shard;
    assert_eq!(successor.epoch, config.epoch + 1);
    (runtime, config, x, successor)
}

/// X's outcome as the successor's rows give it, with no witness.
fn successor_outcome(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    successor: &NodeId,
    x: &DfsPreparedOperationDigest,
) -> Result<Option<Outcome>, String> {
    let scope = DfsPreparedOperationScope {
        file_system_id: x.file_system_id.clone(),
        shard_id: x.shard_id.clone(),
        owner_epoch: config.epoch,
        operation_id: x.operation_id.clone(),
    };
    actor_for_root(&runtime.data_dir(successor).root())
        .and_then(|actor| actor.inspect_adoption(&scope))
        .map(Some)
        .map_err(|error| error.to_string())
}

use crate::DfsSourceFamilyReservationState as State;

/// Record the steps of a source family reservation that `node` publishes, in
/// order, as its attempt and state, and hold the first claim's body until the
/// returned sender lets it go on: the receiver reports the claimed scope. A
/// body is seen before its prepare; one that is no step from the last one
/// recorded, a claim computed from a row that an earlier body then changed,
/// is refused by the kernel and not recorded.
#[allow(clippy::type_complexity)]
fn record_reservation_steps(
    runtime: &DfsTestRuntime,
    node: &NodeId,
) -> (
    std::sync::Arc<std::sync::Mutex<Vec<(u32, State)>>>,
    std::sync::mpsc::Receiver<DfsPreparedOperationScope>,
    std::sync::mpsc::SyncSender<()>,
    Box<dyn std::any::Any + Send>,
) {
    let steps = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(u32, State)>::new()));
    let recorded = std::sync::Arc::clone(&steps);
    let last = std::sync::Mutex::new(None::<crate::DfsSourceFamilyReservation>);
    let (claimed, claim_seen) = std::sync::mpsc::sync_channel(1);
    let (proceed, proceed_seen) = std::sync::mpsc::sync_channel::<()>(1);
    let stop = std::sync::Mutex::new(Some((claimed, proceed_seen)));
    let hook = crate::runtime_host::install_daemon_dfs_pre_dispatch_test_hook(
        runtime.data_dir(node),
        std::sync::Arc::new(move |point, _, _| {
            let crate::runtime_host::DaemonDfsPreDispatchTestPoint::BeforeMetadataEffectPrepare {
                payload,
            } = point
            else {
                return Ok(());
            };
            let next = payload.metadata_effects.iter().find_map(|effect| match effect {
                DfsPreparedMetadataEffect::PutNamespaceJob { job } => {
                    job.source_family_reservation().cloned()
                }
                _ => None,
            });
            let Some(next) = next else {
                return Ok(());
            };
            let step = (next.attempt, next.state.clone());
            {
                let mut last = last.lock().unwrap();
                // A body prepared again, or one no step from the last.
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

/// The services shard switched to the write-set protocol with P its
/// primary and B and C its other members, the users and root shards moved to
/// B, and a file written at `from` on B: a move from `from` into services is
/// coordinated by B, its source shard's primary, so the loss of P, the
/// target shard's primary, takes neither with it.
fn move_coordinated_by_b(
    name: &str,
    from: &str,
) -> (
    DfsTestRuntime,
    DfsMetadataShardConfig,
    NodeId,
    NodeId,
    NodeId,
    crate::DfsStat,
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
    let moved = runtime
        .client(&b)
        .unwrap()
        .posix_write_file(
            from,
            b"bytes a lost target claimed",
            crate::DfsWriteOptions::replicated_eventual(vec![b.clone()]),
        )
        .unwrap();
    for member in [&b, &c] {
        catch_up(&runtime, &config, member);
    }
    (runtime, config, p, b, c, moved)
}

/// The target shard's primary claims a move's reservation and is lost
/// before it prepares the adoption: its claim reaches the source, and no
/// member holds a prepare. The successor reports the claimed adoption
/// inactive; the coordinator gives the claim back at the next attempt and
/// sends the adoption again, which the successor claims at its own epoch
/// and adopts. The move finishes once, with no `recover:` replacement.
#[test]
fn native_claim_of_a_lost_target_that_prepared_nothing_is_given_back_and_claimed_again() {
    let from = "/users/claim-target-loss.txt";
    let to = "/services/claim-target-loss.txt";
    let (mut runtime, config, p, b, c, moved) =
        move_coordinated_by_b("native-claim-target-loss", from);
    let (steps, claim_seen, proceed, hook) = record_reservation_steps(&runtime, &b);
    let mut requester = runtime.client(&b).unwrap();
    // A bound for the test only.
    requester.set_transport_operation_deadline(Some(Instant::now() + Duration::from_secs(90)));
    let first = std::thread::scope(|scope| {
        let rename = scope.spawn(move || requester.posix_rename(from, to));
        let claimed_scope = claim_seen
            .recv_timeout(Duration::from_secs(60))
            .expect("the target claims the reservation");
        assert_eq!(claimed_scope.owner_epoch, config.epoch);
        // P is cut off before its claim's answer reaches it: the claim
        // commits at the source, and P prepares nothing.
        keep_with_paths(&runtime, &config, &[&b, &c]);
        runtime.partition_node(
            &p,
            crate::test_runtime::Partition {
                kv: true,
                dfs: true,
            },
        );
        proceed.send(()).unwrap();
        drop(proceed);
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
    let s = successor.primary_node_id.clone();
    assert_eq!(successor.epoch, config.epoch + 1);
    let users_copy = |node: &NodeId| {
        let shard = crate::DfsMetadataShardId::new("users");
        let root = crate::local_dfs_metadata_shard_path(runtime.data_dir(node), &shard);
        crate::LocalSobjMetadataBackend::open_for_inspection(shard, root)
            .unwrap()
            .export_table_snapshot()
            .unwrap()
            .tables
    };
    wait_until("the move finishes", &runtime, &[&b, &c], || {
        let tables = users_copy(&b);
        tables.namespace_jobs.iter().all(|job| {
            job.kind != crate::DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries
                || job.status == crate::DfsNamespaceJobStatus::Completed
        }) && tables
            .namespace_job_receipts
            .iter()
            .any(|receipt| receipt.kind == crate::DfsNamespaceJobKind::SourceFamilyReservation)
    });
    drop(hook);
    // Given back once, at the next attempt, and claimed again by the
    // successor at its epoch for the same adoption.
    let steps = steps.lock().unwrap().clone();
    let again = DfsPreparedOperationScope {
        owner_epoch: successor.epoch,
        ..first.clone()
    };
    assert!(
        matches!(steps.as_slice(), [
            (0, State::Bound),
            (0, State::Claimed { target: claimed }),
            (1, State::Bound),
            (1, State::Claimed { target: reclaimed }),
            (1, State::Released { outcome: crate::DfsSourceFamilyReservationOutcome::Committed { digest, .. } }),
        ] if *claimed == first && *reclaimed == again && digest.operation_id == first.operation_id
            && digest.owner_epoch == successor.epoch),
        "{steps:?}"
    );
    // The successor's own prepare committed; nothing of P's epoch did.
    let outcome = crate::LocalSobjMetadataBackend::open_for_inspection(
        shard_id_of(&successor),
        shard_root(&runtime, &s, &successor),
    )
    .unwrap()
    .source_adoption_outcome(&again, None, None)
    .unwrap();
    assert!(
        matches!(&outcome, Outcome::Committed { digest, .. }
            if digest.operation_id == again.operation_id && digest.owner_epoch == again.owner_epoch),
        "{outcome:?}"
    );
    let mut reader = runtime.client(&b).unwrap();
    assert_eq!(reader.posix_stat_distributed(to).unwrap().object_id, moved.object_id);
    assert!(matches!(
        reader.posix_stat_distributed(from),
        Err(crate::DfsPosixError::NotFound { .. })
    ));
    drop(reader);
    let tables = users_copy(&b);
    assert_eq!(
        tables
            .namespace_jobs
            .iter()
            .filter(|job| job.kind == crate::DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries)
            .map(|job| job.status.clone())
            .chain(
                tables
                    .namespace_job_receipts
                    .iter()
                    .filter(|receipt| {
                        receipt.kind == crate::DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries
                    })
                    .map(|receipt| receipt.status.clone()),
            )
            .collect::<Vec<_>>(),
        [crate::DfsNamespaceJobStatus::Completed],
        "the move finished once"
    );
    assert!(
        tables
            .namespace_jobs
            .iter()
            .all(|job| job.source_family_reservation().is_none()),
        "the reservation is settled"
    );
    runtime.close().unwrap();
}

/// The target shard's primary stops after it prepared a move's adoption
/// and before it commits it: the prepare is durable on both other members,
/// and a member takes over. Generic recovery leaves the adoption prepare to
/// its move: the coordinator finds the reservation claimed for it, the
/// successor reports the claimed adoption active, and the coordinator sends
/// the adoption again. The successor reads the claim from the source and
/// recovers the prepare under its `recover:` id; that replacement's commit
/// is the claimed adoption's, and the coordinator retires the source from
/// it. The move finishes once.
#[test]
fn native_adoption_prepared_at_a_lost_target_is_recovered_when_its_move_sends_it_again() {
    let name = "native-adopt-target-loss";
    let (runtime, _service, config) =
        crate::test_support::current_native_metadata_service_with_kv_voters(name, 3, "/services")
            .unwrap();
    drop(_service);
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    // The move's coordinator and its source shard live on B, the target
    // shard on P, so the target's loss takes neither with it.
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
    let (mut runtime, config) = switch_services(runtime, config, None);
    assert_eq!(config.primary_node_id, p);
    let from = "/users/adopt-target-loss.txt";
    let to = "/services/adopt-target-loss.txt";
    let moved = runtime
        .client(&b)
        .unwrap()
        .posix_write_file(
            from,
            b"bytes a lost target prepared",
            crate::DfsWriteOptions::replicated_eventual(vec![b.clone()]),
        )
        .unwrap();
    for member in [&b, &c] {
        catch_up(&runtime, &config, member);
    }
    // B holds the claim of the move's reservation until the test holds every
    // acknowledgement of the adoption P prepares under it.
    let (steps, claim_seen, proceed, hook) = record_reservation_steps(&runtime, &b);
    let mut requester = runtime.client(&b).unwrap();
    // A bound for the test only.
    requester.set_transport_operation_deadline(Some(Instant::now() + Duration::from_secs(90)));
    let scope = std::thread::scope(|scope| {
        let rename = scope.spawn(move || requester.posix_rename(from, to));
        let claimed_scope = claim_seen
            .recv_timeout(Duration::from_secs(60))
            .expect("the target claims the reservation");
        assert_eq!(claimed_scope.shard_id, shard_id_of(&config));
        assert_eq!(claimed_scope.owner_epoch, config.epoch);
        // The adoption P prepares under the claim reaches B and C; P hears
        // neither acknowledgement, so it never commits.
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
        lose(&runtime, &[&b, &c], &p);
        wait_until("a member takes over", &runtime, &[&b, &c], || {
            record_from(&runtime, &config, &b).shard.primary_node_id != p
        });
        // The call may end either way: once the move finishes, or at its
        // bound. The move itself is the job's.
        let _ = rename.join().unwrap();
        claimed_scope
    });
    drop(hook);
    let successor = record_from(&runtime, &config, &b).shard;
    let s = successor.primary_node_id.clone();
    assert_eq!(successor.epoch, config.epoch + 1);
    // B is the users shard's primary, the move's coordinator and source.
    let users_copy = |node: &NodeId| {
        let shard = crate::DfsMetadataShardId::new("users");
        let root = crate::local_dfs_metadata_shard_path(runtime.data_dir(node), &shard);
        crate::LocalSobjMetadataBackend::open_for_inspection(shard, root)
            .unwrap()
            .export_table_snapshot()
            .unwrap()
            .tables
    };
    wait_until("the move finishes", &runtime, &[&b, &c], || {
        let tables = users_copy(&b);
        tables.namespace_jobs.iter().all(|job| {
            job.kind != crate::DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries
                || job.status == crate::DfsNamespaceJobStatus::Completed
        }) && tables
            .namespace_job_receipts
            .iter()
            .any(|receipt| receipt.kind == crate::DfsNamespaceJobKind::SourceFamilyReservation)
    });
    // The claimed adoption committed through the successor's replacement.
    let outcome = crate::LocalSobjMetadataBackend::open_for_inspection(
        shard_id_of(&successor),
        shard_root(&runtime, &s, &successor),
    )
    .unwrap()
    .source_adoption_outcome(&scope, None, None)
    .unwrap();
    assert!(
        matches!(&outcome, Outcome::Committed { digest, .. }
            if digest.operation_id.starts_with("recover:")
                && crate::metadata_records::commits_claimed_adoption(&scope, digest)),
        "{outcome:?}"
    );
    let mut reader = runtime.client(&b).unwrap();
    assert_eq!(reader.posix_stat_distributed(to).unwrap().object_id, moved.object_id);
    assert!(matches!(
        reader.posix_stat_distributed(from),
        Err(crate::DfsPosixError::NotFound { .. })
    ));
    drop(reader);
    let tables = users_copy(&b);
    assert!(
        tables
            .namespace_jobs
            .iter()
            .all(|job| job.source_family_reservation().is_none()),
        "the reservation is settled"
    );
    // A claim whose adoption is live is never given back: its one attempt
    // is the one released as committed.
    let steps = steps.lock().unwrap().clone();
    assert!(
        matches!(steps.as_slice(), [
            (0, State::Bound),
            (0, State::Claimed { target }),
            (0, State::Released { outcome: crate::DfsSourceFamilyReservationOutcome::Committed { .. } }),
        ] if *target == scope),
        "{steps:?}"
    );
    runtime.close().unwrap();
}

/// After a takeover the successor recovers a prepared change under its
/// `recover:` id, and that replacement commits. The original's outcome is
/// the chain's: committed, with the replacement's own commit, which the
/// source accepts as the commit of the prepare it bound.
#[test]
fn native_recovery_replacement_commit_is_the_adoption_outcome() {
    let (runtime, config, x, successor) =
        prepared_across_a_takeover("native-adopt-chain-commit", "chain-commit-x", |_, _| {});
    let s = successor.primary_node_id.clone();
    let members = [&config.replica_node_ids[0], &config.replica_node_ids[1]];
    let recovery = crate::metadata_records::recovery_operation_id(&x.operation_id, successor.epoch);
    wait_until(
        "the successor commits the recovery",
        &runtime,
        &members,
        || {
            prepared_record(&runtime, &s, &config, &recovery).map(|record| record.status)
                == Some(DfsPreparedOperationStatus::Committed)
        },
    );
    assert_eq!(
        prepared_record(&runtime, &s, &config, &x.operation_id).map(|record| record.status),
        Some(DfsPreparedOperationStatus::Superseded)
    );
    let outcome = settled_outcome("the successor answers", &runtime, &members, || {
        successor_outcome(&runtime, &config, &s, &x)
    });
    let Outcome::Committed { digest, commit } = outcome else {
        panic!("a committed replacement commits the chain: {outcome:?}");
    };
    assert_eq!(digest.operation_id, recovery);
    commit.validate(&digest).unwrap();
    let claimed = DfsPreparedOperationScope {
        file_system_id: x.file_system_id.clone(),
        shard_id: x.shard_id.clone(),
        owner_epoch: x.owner_epoch,
        operation_id: x.operation_id.clone(),
    };
    assert!(crate::metadata_records::commits_claimed_adoption(
        &claimed, &digest
    ));
    runtime.close().unwrap();
}

/// The successor's replacement of a prepared change stays prepared: its
/// commit is held. The chain is active while either prepare is: after the
/// original alone aborts, its replacement keeps it active, and only once
/// that replacement aborts too is the outcome inactive.
#[test]
fn native_adoption_chain_is_inactive_only_once_every_prepare_aborted() {
    let operation = "chain-abort-x";
    let mut hold = None;
    let (runtime, config, x, successor) =
        prepared_across_a_takeover("native-adopt-chain-abort", operation, |runtime, config| {
            let roots = config
                .replica_node_ids
                .iter()
                .map(|member| shard_root(runtime, member, config))
                .collect::<Vec<_>>();
            hold = Some(
                crate::metadata_backend::prepared_operation::hold_prepared_commit(
                    &roots,
                    &crate::metadata_records::recovery_operation_id(operation, config.epoch + 1),
                ),
            );
        });
    let s = successor.primary_node_id.clone();
    let members = [&config.replica_node_ids[0], &config.replica_node_ids[1]];
    let recovery = crate::metadata_records::recovery_operation_id(&x.operation_id, successor.epoch);
    let mut replacement = None;
    wait_until(
        "the successor prepares the recovery",
        &runtime,
        &members,
        || {
            replacement = prepared_record(&runtime, &s, &config, &recovery);
            replacement.is_some()
        },
    );
    let replacement = replacement.unwrap();
    assert_eq!(replacement.status, DfsPreparedOperationStatus::Prepared);
    let active = |what: &str| {
        let outcome = settled_outcome(what, &runtime, &members, || {
            successor_outcome(&runtime, &config, &s, &x)
        });
        assert!(matches!(outcome, Outcome::Active), "{what}: {outcome:?}");
    };
    active("both prepares are prepared");

    abort_prepare(&runtime, &successor, &s, &x, "abort-chain-original");
    assert_eq!(
        prepared_record(&runtime, &s, &config, &x.operation_id).map(|record| record.status),
        Some(DfsPreparedOperationStatus::Aborted)
    );
    active("the replacement is still prepared");

    abort_prepare(
        &runtime,
        &successor,
        &s,
        &replacement.digest,
        "abort-chain-replacement",
    );
    let outcome = settled_outcome("every prepare aborted", &runtime, &members, || {
        successor_outcome(&runtime, &config, &s, &x)
    });
    assert!(
        matches!(&outcome, Outcome::Inactive { digest: Some(digest), status: Some(DfsPreparedOperationStatus::Aborted) } if *digest == x),
        "{outcome:?}"
    );
    drop(hold);
    runtime.close().unwrap();
}

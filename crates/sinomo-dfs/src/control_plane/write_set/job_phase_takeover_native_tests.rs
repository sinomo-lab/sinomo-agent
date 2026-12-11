//! The phases of a namespace job whose coordinator shard's primary is lost,
//! on the native test runtime. The users shard is on the write-set protocol
//! with A its primary and C and X its other members; the root and services
//! shards are B's alone, and B holds no copy of the users shard. A coordinates a
//! job whose phases go to B and is lost mid-phase; C takes the users shard
//! over and sends each phase again. B answers it from the job's own state,
//! once, and keeps no request row for it.

use super::job_checkpoint_native_tests::{Cluster, catch_up, live_at, write};
use super::participant_takeover_native_tests::snapshot;
use super::takeover_driver_native_tests::{keep_with_paths, lose};
use super::takeover_loss_native_tests::{record_from, shard_events, wait_until};
use super::*;
use crate::test_runtime::Partition;
use crate::{
    DfsMessageCommand, DfsNamespaceOperation, DfsNamespaceResult, DfsNetworkMessage, DfsObjectKind,
};
use std::sync::mpsc;
use std::time::Duration;

/// The bound on every wait a test makes for an event.
const EVENT_BOUND: Duration = Duration::from_secs(90);

/// The shared fixture, with only C's keeper running, so C is the member
/// that takes the users shard over.
fn coordinator_on_a_switched_users_shard(name: &str) -> Cluster {
    let cluster = super::job_checkpoint_native_tests::coordinator_on_a_switched_users_shard(name);
    keep_with_paths(&cluster.runtime, &cluster.users, &[&cluster.c]);
    cluster
}

/// A is cut off and lost, and C takes the users shard over and activates.
/// A's held phase goes on once A is cut off: its send meets the cut, and
/// the call A was serving ends, as a lost node's connections do.
fn c_takes_over(
    cluster: &Cluster,
    partition: Partition,
    pause: Option<crate::DfsSourcePhasePause>,
) {
    let Cluster {
        runtime,
        users,
        a,
        c,
        x,
        b,
    } = cluster;
    runtime.partition_node(a, partition);
    drop(pause);
    lose(runtime, &[c, x, b], a);
    wait_until(
        "C takes the users shard over and activates",
        runtime,
        &[c],
        || !shard_events(runtime, c, users, DfsMetadataTakeoverEvent::ACTIVATED).is_empty(),
    );
    assert_eq!(&record_from(runtime, users, c).shard.primary_node_id, c);
}

/// Run `operation` with one operation id, coordinated by A, through B's
/// client on its own thread: the call follows the users shard's record and
/// retries at the node that takes it over.
fn start(
    cluster: &Cluster,
    operation: DfsNamespaceOperation,
) -> mpsc::Receiver<Result<(), String>> {
    let id = sinomo_core::Id::generate().to_string();
    start_with_id(cluster, &cluster.b, &cluster.a, &id, operation)
}

/// Run `operation` under `id` through `caller`'s client, sent first to
/// `primary`.
fn start_with_id(
    cluster: &Cluster,
    caller: &NodeId,
    primary: &NodeId,
    id: &str,
    operation: DfsNamespaceOperation,
) -> mpsc::Receiver<Result<(), String>> {
    let mut caller = cluster.runtime.client(caller).unwrap();
    let primary = primary.clone();
    let id = id.to_owned();
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let done = caller
            .route_namespace_operation_with_request_id(id, primary, operation)
            .map(drop)
            .map_err(|error| error.to_string());
        let _ = sender.send(done);
    });
    receiver
}

fn phase_operation(captured: &DfsMessageCommand) -> &DfsNamespaceOperation {
    match &captured.routed_message.message {
        DfsNetworkMessage::NamespaceRequest(command) => &command.operation,
        other => panic!("captured a namespace phase, not {other:?}"),
    }
}

/// Hold A's phases as A sends them, letting each go on until one that
/// `wanted` matches, which stays held. Returns its hold and the command.
fn hold_phase(
    cluster: &Cluster,
    wanted: impl Fn(&DfsNamespaceOperation) -> bool,
) -> (crate::DfsSourcePhasePause, DfsMessageCommand) {
    let mut pause = cluster
        .runtime
        .pause_remote_namespace_phase(&cluster.a)
        .unwrap();
    loop {
        let captured = pause.wait_captured(EVENT_BOUND).unwrap();
        if wanted(phase_operation(&captured)) {
            return (pause, captured);
        }
        // The next phase's hold is in place before this one goes on.
        let next = cluster
            .runtime
            .pause_remote_namespace_phase(&cluster.a)
            .unwrap();
        drop(std::mem::replace(&mut pause, next));
    }
}

/// Deliver the held phase from A to B, as A's own send would have: B
/// applies it, and its answer never reaches A's job.
fn deliver(cluster: &Cluster, captured: &DfsMessageCommand) -> DfsNamespaceResult {
    let (_, call) = crate::dfs_routed_call_rpc_call(crate::DfsRoutedCall {
        message: captured.routed_message.clone(),
        attachment: None,
    })
    .unwrap();
    let response: crate::DfsMessageResponse = cluster
        .runtime
        .rpc_call(&cluster.a, &cluster.b, call, EVENT_BOUND)
        .unwrap()
        .decode_body()
        .unwrap();
    response
        .outbound_messages
        .into_iter()
        .find_map(|message| match message.message {
            DfsNetworkMessage::NamespaceResponse(response) => Some(response.result),
            _ => None,
        })
        .expect("B answers the phase")
}

fn is_phase_id(request_id: &str) -> bool {
    request_id.starts_with("xsj_") || request_id.starts_with("hlj_")
}

/// The request rows and receipts whose request id is a job phase's, in B's
/// copies of the root and services shards.
fn phase_request_rows(cluster: &Cluster) -> Vec<String> {
    let mut rows = Vec::new();
    for shard in ["root", "services"] {
        let copy = snapshot(&cluster.runtime, &cluster.b, shard);
        rows.extend(
            copy.tables
                .namespace_requests
                .iter()
                .map(|row| format!("{shard} row {}/{}", row.requester_node_id, row.request_id))
                .filter(|row| is_phase_id(row.rsplit('/').next().unwrap())),
        );
        rows.extend(
            copy.tables
                .namespace_request_receipts
                .iter()
                .map(|row| {
                    format!(
                        "{shard} receipt {}/{}",
                        row.requester_node_id, row.request_id
                    )
                })
                .filter(|row| is_phase_id(row.rsplit('/').next().unwrap())),
        );
    }
    rows
}

/// The phase A held completes once C has taken over: its call answers,
/// and `done` holds of the cluster.
fn finish(
    cluster: &Cluster,
    call: mpsc::Receiver<Result<(), String>>,
    pause: crate::DfsSourcePhasePause,
    partition: Partition,
) {
    c_takes_over(cluster, partition, Some(pause));
    call.recv_timeout(EVENT_BOUND)
        .expect("the call ends once C answers it")
        .unwrap();
}

/// A cross-shard rename of a file whose adoption A held, never sent, when
/// it was lost: C sends the adoption, and B adopts it once and keeps no
/// request row for it.
#[test]
fn native_adoption_a_lost_coordinator_never_sent_is_answered_once_at_its_successor() {
    let cluster = coordinator_on_a_switched_users_shard("native-phase-adopt-unsent");
    write(&cluster, "/users/moved", b"moved bytes");
    let call = start(
        &cluster,
        DfsNamespaceOperation::Rename {
            from: "/users/moved".into(),
            to: "/services/moved".into(),
        },
    );
    let (pause, _) = hold_phase(&cluster, |operation| {
        matches!(operation, DfsNamespaceOperation::AdoptObjectAtPath { .. })
    });
    finish(
        &cluster,
        call,
        pause,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    assert_eq!(
        live_at(&cluster, &cluster.b, "services", "/services/moved").len(),
        1
    );
    assert!(live_at(&cluster, &cluster.c, "users", "/users/moved").is_empty());
    assert_eq!(phase_request_rows(&cluster), Vec::<String>::new());
}

/// A cross-shard hardlink whose alias B adopted from A, A never learning it:
/// C sends the alias again, and B answers it from the alias it adopted.
#[test]
fn native_alias_a_lost_coordinator_had_adopted_is_answered_once_at_its_successor() {
    let cluster = coordinator_on_a_switched_users_shard("native-phase-alias-applied");
    write(&cluster, "/users/linked", b"linked bytes");
    let call = start(
        &cluster,
        DfsNamespaceOperation::Hardlink {
            existing_path: "/users/linked".into(),
            link_path: "/services/alias".into(),
        },
    );
    let (pause, captured) = hold_phase(&cluster, |operation| {
        matches!(operation, DfsNamespaceOperation::AdoptHardlinkAlias { .. })
    });
    assert_eq!(deliver(&cluster, &captured), DfsNamespaceResult::Applied);
    finish(
        &cluster,
        call,
        pause,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    let aliases = live_at(&cluster, &cluster.b, "services", "/services/alias");
    assert_eq!(aliases.len(), 1, "one alias: {aliases:?}");
    assert_eq!(aliases[0].kind, DfsObjectKind::Hardlink);
    let canonical = live_at(&cluster, &cluster.c, "users", "/users/linked");
    assert_eq!(canonical[0].namespace_link_count, Some(2), "counted once");
    assert_eq!(phase_request_rows(&cluster), Vec::<String>::new());
}

/// An alias on the users shard whose canonical target is on B, written
/// through B's client: B coordinates the link.
fn alias_of_a_services_file(cluster: &Cluster) {
    write(cluster, "/services/canonical", b"canonical bytes");
    cluster
        .runtime
        .client(&cluster.b)
        .unwrap()
        .posix_hardlink("/services/canonical", "/users/alias")
        .unwrap();
    for member in [&cluster.c, &cluster.x] {
        catch_up(&cluster.runtime, &cluster.users, "/users", member);
    }
}

/// The unlink of an alias whose canonical target's fence phase B applied
/// from A, A never learning it: C sends each fence phase again, and B
/// answers each from the fence row; the target is counted down once.
fn fence_phase_answered_once(name: &str, commit: bool) {
    let cluster = coordinator_on_a_switched_users_shard(name);
    alias_of_a_services_file(&cluster);
    let call = start(
        &cluster,
        DfsNamespaceOperation::Unlink {
            path: "/users/alias".into(),
        },
    );
    let (pause, captured) = hold_phase(&cluster, |operation| {
        if commit {
            matches!(
                operation,
                DfsNamespaceOperation::CommitHardlinkTargetFence { .. }
            )
        } else {
            matches!(
                operation,
                DfsNamespaceOperation::InstallHardlinkTargetFence { .. }
            )
        }
    });
    assert_eq!(deliver(&cluster, &captured), DfsNamespaceResult::Applied);
    finish(
        &cluster,
        call,
        pause,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    assert!(live_at(&cluster, &cluster.c, "users", "/users/alias").is_empty());
    let canonical = live_at(&cluster, &cluster.b, "services", "/services/canonical");
    assert_eq!(
        canonical[0].namespace_link_count,
        Some(1),
        "counted down once"
    );
    let fences = snapshot(&cluster.runtime, &cluster.b, "services")
        .tables
        .namespace_jobs
        .into_iter()
        .filter(|job| job.kind == crate::DfsNamespaceJobKind::HardlinkTargetFenceAcrossShardPrimary)
        .collect::<Vec<_>>();
    assert!(
        fences
            .iter()
            .all(|fence| fence.status == crate::DfsNamespaceJobStatus::Completed),
        "{fences:?}"
    );
    assert_eq!(phase_request_rows(&cluster), Vec::<String>::new());
}

#[test]
fn native_fence_install_a_lost_coordinator_had_applied_is_answered_once_at_its_successor() {
    fence_phase_answered_once("native-phase-fence-install", false);
}

#[test]
fn native_fence_commit_a_lost_coordinator_had_applied_is_answered_once_at_its_successor() {
    fence_phase_answered_once("native-phase-fence-commit", true);
}

/// A directory move whose destination release B applied from A, A never
/// learning it: C sends the release again, and B answers it from the
/// released reservation.
#[test]
fn native_destination_release_a_lost_coordinator_had_applied_is_answered_once_at_its_successor() {
    let cluster = coordinator_on_a_switched_users_shard("native-phase-release-applied");
    let mut client = cluster.runtime.client(&cluster.a).unwrap();
    client.posix_mkdir_all("/users/tree").unwrap();
    drop(client);
    write(&cluster, "/users/tree/leaf", b"leaf bytes");
    let call = start(
        &cluster,
        DfsNamespaceOperation::Rename {
            from: "/users/tree".into(),
            to: "/services/tree".into(),
        },
    );
    let (pause, captured) = hold_phase(&cluster, |operation| {
        matches!(
            operation,
            DfsNamespaceOperation::ReleaseDirectoryMoveDestination { .. }
        )
    });
    assert_eq!(deliver(&cluster, &captured), DfsNamespaceResult::Applied);
    finish(
        &cluster,
        call,
        pause,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    assert_eq!(
        live_at(&cluster, &cluster.b, "services", "/services/tree/leaf").len(),
        1
    );
    let reservations = snapshot(&cluster.runtime, &cluster.b, "services")
        .tables
        .namespace_jobs
        .into_iter()
        .filter(|job| job.directory_move_destination_reservation().is_some())
        .filter(|job| job.status == crate::DfsNamespaceJobStatus::Running)
        .collect::<Vec<_>>();
    assert!(
        reservations.is_empty(),
        "no reservation is left: {reservations:?}"
    );
    assert_eq!(phase_request_rows(&cluster), Vec::<String>::new());
}

/// A move of the users shard's root directory into services, which counts
/// `/` on the root shard, whose parent apply B applied from A, A never
/// learning it: C sends the apply again, and B answers it from the
/// participant row; `/` is counted down once.
#[test]
fn native_parent_apply_a_lost_coordinator_had_applied_is_answered_once_at_its_successor() {
    let cluster = coordinator_on_a_switched_users_shard("native-phase-parent-apply");
    let root_before = live_at(&cluster, &cluster.b, "root", "/").remove(0);
    let call = start(
        &cluster,
        DfsNamespaceOperation::Rename {
            from: "/users".into(),
            to: "/services/moved-users".into(),
        },
    );
    let (pause, captured) = hold_phase(&cluster, |operation| {
        matches!(
            operation,
            DfsNamespaceOperation::ParentCountParticipant {
                action: crate::DfsParentCountAction::Apply,
                ..
            }
        )
    });
    assert_eq!(deliver(&cluster, &captured), DfsNamespaceResult::Applied);
    finish(
        &cluster,
        call,
        pause,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    let root_after = live_at(&cluster, &cluster.b, "root", "/").remove(0);
    assert_eq!(
        root_after.namespace_link_count,
        root_before.namespace_link_count.map(|count| count - 1),
        "`/` counts the moved directory out once"
    );
    assert_eq!(
        live_at(&cluster, &cluster.b, "services", "/services/moved-users").len(),
        1
    );
    assert_eq!(phase_request_rows(&cluster), Vec::<String>::new());
}

/// A request row an earlier build admitted a job phase with, still
/// pending: the primary's pending-request recovery never runs it and writes
/// nothing for it, while the same pass recovers an ordinary pending request.
#[test]
fn native_pending_request_recovery_never_runs_a_job_phase_row() {
    let name = "native-phase-pending-row";
    let (runtime, service, root) =
        crate::test_support::current_native_metadata_service(name, 1, "/").unwrap();
    drop(service);
    let node = root.primary_node_id.clone();
    runtime
        .client(&node)
        .unwrap()
        .posix_write_file(
            "/canonical",
            b"canonical bytes",
            crate::DfsWriteOptions::replicated_eventual(vec![node.clone()]),
        )
        .unwrap();
    let phase = runtime
        .with_main_maintenance_service(&node, |service| {
            let target = service.lookup_sifs_path("/canonical").unwrap().unwrap();
            let mut alias = target.clone();
            alias.object_id = crate::DfsObjectId::generate();
            alias.path = "/alias".into();
            alias.kind = DfsObjectKind::Hardlink;
            alias.namespace_link_count = None;
            alias.link_target_object_id = Some(target.object_id.clone());
            alias.content_hash = None;
            alias.content_size_bytes = None;
            alias.current_locations = Vec::new();
            alias.version = crate::namespace::initial_version();
            let mut row = |request_id: &str, operation: DfsNamespaceOperation| {
                let (command, _) = service
                    .prepare_routed_namespace_request(
                        request_id,
                        root.file_system_id.clone(),
                        &node,
                        operation,
                        false,
                        false,
                    )
                    .unwrap();
                let now = time::OffsetDateTime::now_utc();
                let record = crate::DfsNamespaceRequestRecord {
                    file_system_id: root.file_system_id.clone(),
                    requester_node_id: node.clone(),
                    request_id: request_id.to_owned(),
                    operation_id: crate::service_routed_namespace::namespace_request_operation_id(
                        &node, request_id,
                    ),
                    authority_shard_id: crate::DfsMetadataShardId::new(root.shard_id.clone()),
                    operation: command.operation.clone(),
                    command_digest: crate::service_routed_namespace::namespace_command_digest(
                        &command,
                    )
                    .unwrap(),
                    status: crate::DfsNamespaceRequestStatus::Pending,
                    result: None,
                    posix_coordination_result: None,
                    recovery_attempts: 0,
                    last_recovery_error: None,
                    created_at: now,
                    updated_at: now,
                };
                service.publish_namespace_request_record(&record).unwrap();
                record
            };
            let phase = row(
                "xsj_00000000000000000000000000000000",
                DfsNamespaceOperation::AdoptHardlinkAlias {
                    alias,
                    source_path: "/canonical".into(),
                },
            );
            row(
                &sinomo_core::Id::generate().to_string(),
                DfsNamespaceOperation::Mkdir {
                    path: "/recovered".into(),
                },
            );
            service
                .recover_pending_namespace_requests_bounded(16)
                .unwrap();
            phase
        })
        .unwrap();
    let copy = snapshot(&runtime, &node, &root.shard_id).tables;
    let kinds = |path: &str| {
        copy.objects
            .iter()
            .filter(|object| object.path == path && object.kind != DfsObjectKind::Tombstone)
            .map(|object| object.kind.clone())
            .collect::<Vec<_>>()
    };
    // The negative control: the pass ran and recovered the ordinary request.
    assert_eq!(kinds("/recovered"), [DfsObjectKind::Directory]);
    assert!(kinds("/alias").is_empty(), "the phase row was never run");
    let rows = copy
        .namespace_requests
        .iter()
        .filter(|row| row.request_id == phase.request_id)
        .collect::<Vec<_>>();
    assert_eq!(rows, [&phase], "the phase row is left as it was written");
    assert!(
        copy.namespace_request_receipts
            .iter()
            .all(|receipt| receipt.request_id != phase.request_id)
    );
}

/// B's configuration projection still names A as the users shard's
/// primary when C sends the alias: B waits on its own projection for the
/// coordinator stamp, refusing nothing, and answers the phase once once the
/// projection catches up.
#[test]
fn native_phase_waits_on_a_receiver_projection_behind_its_coordinator_stamp() {
    let cluster = coordinator_on_a_switched_users_shard("native-phase-lagging-receiver");
    write(&cluster, "/users/linked", b"linked bytes");
    // The caller is X, whose projection follows the users shard's record.
    let call = start_with_id(
        &cluster,
        &cluster.x,
        &cluster.a,
        &sinomo_core::Id::generate().to_string(),
        DfsNamespaceOperation::Hardlink {
            existing_path: "/users/linked".into(),
            link_path: "/services/alias".into(),
        },
    );
    let (pause, _) = hold_phase(&cluster, |operation| {
        matches!(operation, DfsNamespaceOperation::AdoptHardlinkAlias { .. })
    });
    let held = cluster
        .runtime
        .hold_configuration_projection(&cluster.b)
        .unwrap();
    let waits = || crate::service_routed_namespace::stamp_ahead_test::waits(&cluster.b);
    let before = waits();
    c_takes_over(
        &cluster,
        Partition {
            kv: true,
            dfs: true,
        },
        Some(pause),
    );
    wait_until(
        "B waits on its projection for C's phase",
        &cluster.runtime,
        &[&cluster.c],
        || waits() > before,
    );
    held.release_held_publication();
    call.recv_timeout(EVENT_BOUND)
        .expect("the call ends once C answers it")
        .unwrap();
    let aliases = live_at(&cluster, &cluster.b, "services", "/services/alias");
    assert_eq!(aliases.len(), 1, "one alias: {aliases:?}");
    assert_eq!(phase_request_rows(&cluster), Vec::<String>::new());
}

/// A, cut off from cluster KV but not from B, sends its held alias after C
/// took the users shard over and B's record names C: B refuses it as a
/// sender that is not the coordinator, with no definite failure. The call,
/// sent again under its id to C, is answered once, with one alias.
#[test]
fn native_phase_from_a_coordinator_the_receiver_no_longer_names_is_refused() {
    let cluster = coordinator_on_a_switched_users_shard("native-phase-stale-sender");
    write(&cluster, "/users/linked", b"linked bytes");
    let id = sinomo_core::Id::generate().to_string();
    let operation = DfsNamespaceOperation::Hardlink {
        existing_path: "/users/linked".into(),
        link_path: "/services/alias".into(),
    };
    let call = start_with_id(&cluster, &cluster.b, &cluster.a, &id, operation.clone());
    let (pause, captured) = hold_phase(&cluster, |operation| {
        matches!(operation, DfsNamespaceOperation::AdoptHardlinkAlias { .. })
    });
    c_takes_over(
        &cluster,
        Partition {
            kv: true,
            dfs: false,
        },
        None,
    );
    wait_until(
        "B's record names C",
        &cluster.runtime,
        &[&cluster.c],
        || {
            record_from(&cluster.runtime, &cluster.users, &cluster.b)
                .shard
                .primary_node_id
                == cluster.c
        },
    );
    match deliver(&cluster, &captured) {
        DfsNamespaceResult::Rejected { posix_error, .. } => {
            assert_eq!(
                posix_error, None,
                "a refusal of the sender's role is not a definite failure"
            );
        }
        other => panic!("B refuses A's phase: {other:?}"),
    }
    // A's own send goes too, and is refused as well.
    drop(pause);
    let _ = call
        .recv_timeout(EVENT_BOUND)
        .expect("A answers the call it served");
    start_with_id(&cluster, &cluster.b, &cluster.c, &id, operation)
        .recv_timeout(EVENT_BOUND)
        .expect("C answers the call")
        .unwrap();
    let aliases = live_at(&cluster, &cluster.b, "services", "/services/alias");
    assert_eq!(aliases.len(), 1, "one alias: {aliases:?}");
    assert_eq!(phase_request_rows(&cluster), Vec::<String>::new());
}

/// A cross-shard rename job with no origin request, recorded by A's own
/// maintenance service: a jobs turn hands its adoption to the host, and the
/// host runs the job on by its id once the adoption completes.
#[test]
fn native_job_with_no_origin_request_continues_by_its_id_after_its_phase() {
    let cluster = coordinator_on_a_switched_users_shard("native-phase-no-origin");
    write(&cluster, "/users/orphan", b"orphan bytes");
    cluster
        .runtime
        .with_main_maintenance_service(&cluster.a, |service| {
            // The step yields its owned phase, which this checkout drops.
            let _ = service.posix_rename("/users/orphan", "/services/orphan");
        })
        .unwrap();
    let job = snapshot(&cluster.runtime, &cluster.a, "users")
        .tables
        .namespace_jobs
        .into_iter()
        .find(|job| job.root_path == "/users/orphan")
        .expect("the move's job is recorded");
    assert_eq!(job.origin, None);
    assert_eq!(job.status, crate::DfsNamespaceJobStatus::Running);
    crate::maintenance::job_triggers::request_jobs_turn(
        &cluster.runtime.data_dir(&cluster.a).root(),
        [crate::DfsMetadataShardId::new(
            cluster.users.shard_id.clone(),
        )],
    );
    wait_until("the job completes", &cluster.runtime, &[&cluster.a], || {
        snapshot(&cluster.runtime, &cluster.a, "users")
            .tables
            .namespace_jobs
            .iter()
            .all(|row| {
                row.job_id != job.job_id || row.status == crate::DfsNamespaceJobStatus::Completed
            })
    });
    assert_eq!(
        live_at(&cluster, &cluster.b, "services", "/services/orphan").len(),
        1
    );
}

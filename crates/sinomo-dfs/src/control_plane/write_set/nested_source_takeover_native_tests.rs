//! A cross-shard move whose source is on a nested shard, across the loss of
//! that source's primary alone, on the native test runtime.
//!
//! The users shard is on the write-set protocol with A its primary and C
//! and X its other members; root and services are B's alone. A nested
//! shard is rooted at `/users/dir/sub`, inside the directory the moves
//! move, on the write-set protocol with N its primary and C and X its other
//! members: N is neither the coordinator of a directory move of
//! `/users/dir` (A) nor its destination (B). C keeps the nested shard, so C
//! takes it over when N is lost; A and B stay.

use super::commit_native_tests::{cut, members, submit};
use super::job_checkpoint_native_tests::{Cluster, catch_up, live_at};
use super::job_phase_takeover_native_tests::{
    EVENT_BOUND, hold_phase, phase_request_rows, read, reservations, retires_source, start,
    stop_before_body,
};
use super::participant_takeover_native_tests::snapshot;
use super::takeover_driver_native_tests::{keep_with_paths, lose};
use super::takeover_loss_native_tests::{record_from, shard_events, wait_until};
use super::*;
use crate::DfsSourceFamilyReservationState as State;
use crate::source_adoption::{
    DfsReservationAddress, DfsReservationView, DfsSourceAdoptionRequest as Request,
    DfsSourceAdoptionRpcResponse as Response,
};
use crate::test_runtime::{FaultAction, FaultRule, Partition, RpcOrigin};
use crate::test_support::DfsTestRuntime;
use crate::{
    DfsNamespaceJobFrame, DfsNamespaceJobKind, DfsNamespaceJobStatus, DfsNamespaceOperation,
    DfsObjectKind, DfsPreparedMetadataEffect, DfsPreparedOperationPayload,
    DfsSourceFamilyReservation,
};
use sinomo_core::network::PeerPathVerdict;
use std::sync::{Arc, Mutex, mpsc};
use tokio::sync::Semaphore;

/// The nested shard's prefix: a child directory of the moving directory.
const NESTED_ROOT: &str = "/users/dir/sub";

/// The fixture: the shared cluster's roles, N and the nested shard.
struct Nested {
    cluster: Cluster,
    /// The nested shard's primary.
    n: NodeId,
    nested: DfsMetadataShardConfig,
    /// The settled reservations users and the nested shard hold before the
    /// test moves anything: building the tree renames a directory onto the
    /// nested root, which settles the users reservations of its family.
    settled: (usize, usize),
}

/// Five nodes, every one with a path to every other: the users shard
/// switched to {A, C, X} with A its primary, root and services on B alone,
/// and the nested shard switched to {N, C, X} with N its primary, holding
/// [`TREE`]. C's keeper runs.
fn nested_source_cluster(name: &str) -> Nested {
    let (runtime, service, users) =
        crate::test_support::current_native_metadata_service_with_kv_voters(name, 5, "/users")
            .unwrap();
    drop(service);
    let a = users.primary_node_id.clone();
    let others = DfsTestRuntime::ordered_node_ids(name, 5)
        .into_iter()
        .filter(|node| *node != a)
        .collect::<Vec<_>>();
    let (c, x, b, n) = (
        others[0].clone(),
        others[1].clone(),
        others[2].clone(),
        others[3].clone(),
    );
    let born = runtime
        .bootstrap_empty_metadata_prefix("nested", NESTED_ROOT)
        .unwrap();
    // The tree is written before any shard is reassigned.
    create_tree(&runtime, &a, &x);
    for shard in runtime.metadata_shards().unwrap() {
        if shard.shard_id != users.shard_id && shard.shard_id != born.shard_id {
            runtime
                .reassign_metadata_shard(
                    &shard.file_system_id,
                    &shard.shard_id,
                    b.clone(),
                    Vec::new(),
                )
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
    let nested = runtime
        .reassign_metadata_shard(
            &born.file_system_id,
            &born.shard_id,
            n.clone(),
            vec![c.clone(), x.clone()],
        )
        .unwrap();
    for node in [&a, &b, &c, &x, &n] {
        runtime
            .advertise_metadata_write_set_capability(node)
            .unwrap();
    }
    let all = [&a, &b, &c, &x, &n];
    for observer in all {
        for peer in all.into_iter().filter(|peer| *peer != observer) {
            runtime.set_peer_verdict(observer, peer, PeerPathVerdict::Path, false);
        }
    }
    for (config, path) in [(&users, "/users"), (&nested, NESTED_ROOT)] {
        for member in members(config)
            .iter()
            .filter(|member| **member != config.primary_node_id)
        {
            catch_up(&runtime, config, path, member);
        }
        let set = members(config).into_iter().collect();
        let switch = build_metadata_write_set_switch(&cut(&runtime, config), &set).unwrap();
        submit(&runtime, config, &switch);
    }
    let users = cut(&runtime, &users).shard;
    let nested = cut(&runtime, &nested).shard;
    keep_with_paths(&runtime, &nested, &[&c]);
    let cluster = Cluster {
        runtime,
        users,
        a,
        c,
        x,
        b,
    };
    let settled = (
        settled_reservations(&cluster, &cluster.a, "users"),
        settled_reservations(&cluster, &n, "nested"),
    );
    Nested {
        cluster,
        n,
        nested,
        settled,
    }
}

/// N is cut off and lost, and C takes the nested shard over and activates.
fn c_takes_the_nested_shard_over(fixture: &Nested) {
    let Nested {
        cluster, n, nested, ..
    } = fixture;
    let Cluster {
        runtime,
        a,
        c,
        x,
        b,
        ..
    } = cluster;
    runtime.partition_node(
        n,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    lose(runtime, &[c, x, a, b], n);
    wait_until(
        "C takes the nested shard over and activates",
        runtime,
        &[c],
        || !shard_events(runtime, c, nested, DfsMetadataTakeoverEvent::ACTIVATED).is_empty(),
    );
    assert_eq!(&record_from(runtime, nested, c).shard.primary_node_id, c);
}

/// The tree every test moves: `/users/dir` and its file `f` on the users
/// shard; the nested root `sub` and its file `g` on the nested shard.
const TREE: [&str; 4] = [
    "/users/dir",
    "/users/dir/f",
    NESTED_ROOT,
    "/users/dir/sub/g",
];

/// The shard each path of [`TREE`] is on.
fn shard_of(path: &str) -> &'static str {
    if path == NESTED_ROOT || path.starts_with("/users/dir/sub/") {
        "nested"
    } else {
        "users"
    }
}

/// Create [`TREE`] through `writer`'s client; every file's bytes are on
/// `holder`. A born shard's prefix is empty, and a directory is not created
/// across shards: the nested root is a users directory moved onto it.
fn create_tree(runtime: &DfsTestRuntime, writer: &NodeId, holder: &NodeId) {
    let [dir, f, sub, g] = TREE;
    let staging = "/users/staging";
    let mut client = runtime.client(writer).unwrap();
    let options = crate::DfsWriteOptions::replicated_eventual(vec![holder.clone()]);
    client.posix_mkdir(dir).unwrap();
    client
        .posix_write_file(f, f.as_bytes(), options.clone())
        .unwrap();
    client.posix_mkdir(staging).unwrap();
    client
        .posix_write_file(&g.replacen(sub, staging, 1), g.as_bytes(), options)
        .unwrap();
    client.posix_rename(staging, sub).unwrap();
}

/// The live objects at `path` in `node`'s copy of the shard it is on.
fn live(fixture: &Nested, node: &NodeId, path: &str) -> Vec<crate::DfsObjectMetadata> {
    live_at(&fixture.cluster, node, shard_of(path), path)
}

/// The statuses of the directory move jobs of `/users/dir` in A's copy of
/// the users shard, receipts included.
fn directory_move_jobs(fixture: &Nested) -> Vec<DfsNamespaceJobStatus> {
    directory_move_jobs_at(fixture, &fixture.cluster.a)
}

/// [`directory_move_jobs`] in `node`'s copy of the users shard.
fn directory_move_jobs_at(fixture: &Nested, node: &NodeId) -> Vec<DfsNamespaceJobStatus> {
    let copy = snapshot(&fixture.cluster.runtime, node, "users");
    copy.tables
        .namespace_jobs
        .iter()
        .filter(|row| {
            row.root_path == "/users/dir"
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

/// The fixture places the tree as it says, and a directory move of
/// `/users/dir` into services, which A coordinates, moves the nested root
/// and its file through N's reservations: each is captured, claimed,
/// released and settled on the nested shard.
#[test]
fn native_nested_source_fixture_moves_a_directory_with_a_nested_child() {
    let fixture = nested_source_cluster("native-nested-source-fixture");
    let Nested { cluster, n, .. } = &fixture;
    let original = tree_at_primaries(&fixture);
    assert_eq!(original[2].kind, DfsObjectKind::Directory);
    let at_n = watch(&cluster.runtime, n, TREE[3], |_| false);
    move_dir(cluster)
        .recv_timeout(EVENT_BOUND)
        .expect("the move ends")
        .unwrap();
    moved_once(&fixture, &original, n, &cluster.b);
    assert!(
        matches!(
            at_n.steps().as_slice(),
            [
                (0, State::Bound),
                (0, State::Claimed { .. }),
                (0, State::Released { .. })
            ]
        ),
        "{:?}",
        at_n.bodies()
    );
    one_body_per_step(&at_n.bodies());
}

/// The path `path` of [`TREE`] moves to.
fn destination(path: &str) -> String {
    path.replacen("/users/dir", "/services/dir", 1)
}

/// The directory move every test runs, coordinated by A, through B's
/// client.
fn move_dir(cluster: &Cluster) -> mpsc::Receiver<Result<(), String>> {
    start(
        cluster,
        DfsNamespaceOperation::Rename {
            from: "/users/dir".into(),
            to: "/services/dir".into(),
        },
    )
}

/// The same move through `caller`'s client.
fn move_dir_through(cluster: &Cluster, caller: &NodeId) -> mpsc::Receiver<Result<(), String>> {
    move_dir_via(cluster.runtime.client(caller).unwrap(), &cluster.a)
}

/// The same move through `client`, sent first to `primary`.
fn move_dir_via(
    mut client: crate::NetworkedDfsService<crate::DfsNodeTransport>,
    primary: &NodeId,
) -> mpsc::Receiver<Result<(), String>> {
    let primary = primary.clone();
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let done = client
            .route_namespace_operation_with_request_id(
                sinomo_core::Id::generate().to_string(),
                primary,
                DfsNamespaceOperation::Rename {
                    from: "/users/dir".into(),
                    to: "/services/dir".into(),
                },
            )
            .map(drop)
            .map_err(|error| error.to_string());
        let _ = sender.send(done);
    });
    receiver
}

/// The objects of [`TREE`] at their shards' primaries, in its order.
fn tree_at_primaries(fixture: &Nested) -> Vec<crate::DfsObjectMetadata> {
    TREE.iter()
        .map(|path| {
            let primary = if shard_of(path) == "nested" {
                &fixture.n
            } else {
                &fixture.cluster.a
            };
            let objects = live(fixture, primary, path);
            assert_eq!(objects.len(), 1, "{path}: {objects:?}");
            objects[0].clone()
        })
        .collect()
}

/// What one body a node publishes does to the reservation of one object:
/// the step it writes, whether it retires the object's source, and whether
/// it settles the reservation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Body {
    step: Option<(u32, State)>,
    reservation: Option<DfsSourceFamilyReservation>,
    retires: bool,
    settles: bool,
}

/// What `payload` does to the reservation of the object at `path`, if
/// anything.
fn body_of(payload: &DfsPreparedOperationPayload, path: &str) -> Option<Body> {
    let mut body = Body::default();
    for effect in &payload.metadata_effects {
        match effect {
            DfsPreparedMetadataEffect::PutNamespaceJob { job } => {
                if let Some(reservation) = job
                    .source_family_reservation()
                    .filter(|reservation| reservation.source_path == path)
                {
                    body.step = Some((reservation.attempt, reservation.state.clone()));
                    body.reservation = Some(reservation.clone());
                }
            }
            DfsPreparedMetadataEffect::PutNamespaceJobReceipt { receipt }
                if receipt.kind == DfsNamespaceJobKind::SourceFamilyReservation
                    && receipt.root_path == path =>
            {
                body.settles = true;
            }
            _ => {}
        }
    }
    body.retires = retires_source(payload, path);
    (body != Body::default()).then_some(body)
}

/// The bodies `node` publishes of the reservation of the object at `path`,
/// each as it is prepared (one prepared again is recorded again); `node`
/// stops before each that `stops` matches, reporting it, until the test
/// lets it go on. The guard ends the hook; a stop whose test has dropped
/// the watch goes on.
struct Watch {
    bodies: Arc<Mutex<Vec<Body>>>,
    stopped: mpsc::Receiver<Body>,
    go_on: mpsc::SyncSender<()>,
    _hook: Box<dyn std::any::Any + Send>,
}

impl Watch {
    fn bodies(&self) -> Vec<Body> {
        self.bodies.lock().unwrap().clone()
    }

    /// The distinct steps the bodies took, in order.
    fn steps(&self) -> Vec<(u32, State)> {
        let mut steps = Vec::<(u32, State)>::new();
        for step in self.bodies().into_iter().filter_map(|body| body.step) {
            if steps.last() != Some(&step) {
                steps.push(step);
            }
        }
        steps
    }

    /// Wait for the next stop.
    fn stopped(&self, what: &str) -> Body {
        self.stopped
            .recv_timeout(EVENT_BOUND)
            .unwrap_or_else(|_| panic!("{what}: {:?}", self.bodies()))
    }

    fn go_on(&self) {
        self.go_on.send(()).unwrap();
    }
}

/// Watch `node`'s bodies of the reservation of the object at `path`.
fn watch(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    path: &str,
    stops: impl Fn(&Body) -> bool + Send + Sync + 'static,
) -> Watch {
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&bodies);
    let (stopped_tx, stopped) = mpsc::sync_channel(4);
    let (go_on, go_on_rx) = mpsc::sync_channel::<()>(4);
    let stop = Mutex::new((stopped_tx, go_on_rx));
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
            let Some(body) = body_of(payload, &path) else {
                return Ok(());
            };
            let stop_here = stops(&body);
            recorded.lock().unwrap().push(body.clone());
            if stop_here {
                let stop = stop.lock().unwrap();
                if stop.0.send(body).is_ok() {
                    // Ends on the go-ahead, or when the test drops the watch.
                    let _ = stop.1.recv();
                }
            }
            Ok(())
        }),
    );
    Watch {
        bodies,
        stopped,
        go_on,
        _hook: Box::new(hook),
    }
}

/// The reservation of the object at `path` in `node`'s copy of the nested
/// shard, if it has one.
fn nested_reservation(
    fixture: &Nested,
    node: &NodeId,
    path: &str,
) -> Option<DfsSourceFamilyReservation> {
    reservations(&fixture.cluster, node, "nested")
        .0
        .into_iter()
        .find(|reservation| reservation.source_path == path)
}

/// The settled reservations in `node`'s copy of `shard`, which holds no
/// unsettled one.
fn settled_reservations(cluster: &Cluster, node: &NodeId, shard: &str) -> usize {
    let (rows, settled) = reservations(cluster, node, shard);
    assert_eq!(rows, Vec::new(), "{shard} holds no unsettled reservation");
    settled
}

/// Where the nested shard's primary is lost in the adopt step of one
/// nested object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SourceStop {
    /// Before the body that writes the remote Bound capture.
    BeforeCapture,
    /// Bound, the adoption held at A: nothing claimed it.
    Bound,
    /// Claimed, the destination's prepare of the adoption held.
    Claimed,
    /// The destination committed the adoption; before the body that retires
    /// the source and releases the reservation as committed.
    Committed,
    /// Released as committed; before the body that settles it.
    Released,
}

/// The users and nested objects of [`TREE`] all moved once to their
/// destinations at `services_primary`, each keeping its identity and the
/// bytes it had; every source is retired (the nested ones at
/// `nested_primary`); every reservation is settled; the move finished once
/// and, at B, left no phase row.
fn moved_once(
    fixture: &Nested,
    original: &[crate::DfsObjectMetadata],
    nested_primary: &NodeId,
    services_primary: &NodeId,
) {
    moved_once_at(
        fixture,
        original,
        &fixture.cluster.a,
        nested_primary,
        services_primary,
    );
}

/// [`moved_once`], with the users shard's primary `users_primary`.
fn moved_once_at(
    fixture: &Nested,
    original: &[crate::DfsObjectMetadata],
    users_primary: &NodeId,
    nested_primary: &NodeId,
    services_primary: &NodeId,
) {
    let cluster = &fixture.cluster;
    for (path, before) in TREE.iter().zip(original) {
        let moved = live_at(cluster, services_primary, "services", &destination(path));
        assert_eq!(moved.len(), 1, "{path} moved once: {moved:?}");
        assert_eq!(moved[0].object_id, before.object_id, "{path}");
        assert_eq!(moved[0].content_hash, before.content_hash, "{path}");
        let primary = if shard_of(path) == "nested" {
            nested_primary
        } else {
            users_primary
        };
        assert!(live(fixture, primary, path).is_empty(), "{path} is retired");
    }
    assert_eq!(
        reservations(cluster, nested_primary, "nested"),
        (Vec::new(), fixture.settled.1 + 2),
        "both nested reservations are settled"
    );
    assert_eq!(
        reservations(cluster, users_primary, "users"),
        (Vec::new(), fixture.settled.0 + 2),
        "both users reservations are settled"
    );
    assert_eq!(
        directory_move_jobs_at(fixture, users_primary),
        [DfsNamespaceJobStatus::Completed],
        "the move finished once"
    );
    if *services_primary == cluster.b {
        assert_eq!(phase_request_rows(cluster), Vec::<String>::new());
    }
}

/// Hold every answer `source` gets from `target` on the source adoption
/// route at a gate that lets them through until it is shut.
fn answer_gate(cluster: &Cluster, source: &NodeId, target: &NodeId) -> Arc<Semaphore> {
    gate_calls(
        cluster,
        source,
        target,
        None,
        32,
        FaultAction::PauseAfterDispatch,
        1_000,
    )
}

/// Install a rule that passes the next `hits` calls `source` sends `target`
/// on the source adoption route, from `origin` if one is given, through a
/// gate of `permits` permits at the point `action` names.
fn gate_calls(
    cluster: &Cluster,
    source: &NodeId,
    target: &NodeId,
    origin: Option<RpcOrigin>,
    hits: usize,
    action: fn(Arc<Semaphore>) -> FaultAction,
    permits: usize,
) -> Arc<Semaphore> {
    let gate = Arc::new(Semaphore::new(permits));
    cluster.runtime.install_fault(FaultRule {
        source: Some(source.clone()),
        target: Some(target.clone()),
        route: Some(crate::source_adoption::SOURCE_ADOPTION_ROUTE.into()),
        call_id: None,
        origin,
        remaining_hits: hits,
        action: action(Arc::clone(&gate)),
    });
    gate
}

/// Whether `rule` passes its calls through `gate`.
fn gates(rule: &FaultRule, gate: &Arc<Semaphore>) -> bool {
    matches!(
        &rule.action,
        FaultAction::PauseAfterDispatch(held) | FaultAction::PauseBeforeDispatch(held)
            if Arc::ptr_eq(held, gate)
    )
}

/// Remove `gate`'s rule: calls sent from now on pass freely.
fn remove_gate(cluster: &Cluster, gate: &Arc<Semaphore>) {
    cluster
        .runtime
        .remove_faults_matching(|rule| gates(rule, gate));
}

/// The calls `gate`'s rule, given `hits`, has taken so far.
fn calls_taken(cluster: &Cluster, gate: &Arc<Semaphore>, hits: usize) -> usize {
    let mut left = None;
    cluster.runtime.remove_faults_matching(|rule| {
        if gates(rule, gate) {
            left = Some(rule.remaining_hits);
        }
        false
    });
    hits - left.expect("the gate's rule is installed")
}

/// Hold every call A's host sends `target` on the source adoption route
/// before its dispatch, until [`release`]; the test's own calls pass.
fn hold_calls(cluster: &Cluster, target: &NodeId) -> Arc<Semaphore> {
    gate_calls(
        cluster,
        &cluster.a,
        target,
        Some(RpcOrigin::RegisteredHost),
        32,
        FaultAction::PauseBeforeDispatch,
        0,
    )
}

/// Let the calls `hold` holds, and every later one, through.
fn release(cluster: &Cluster, hold: &Arc<Semaphore>) {
    remove_gate(cluster, hold);
    hold.add_permits(1_000);
}

/// Lose the answer to the call that the answer gate `gate` passed and its
/// target is serving: A's later calls to `target` wait before their
/// dispatch on the hold returned, so the row stays as the call leaves it.
fn lose_answer(cluster: &Cluster, target: &NodeId, gate: &Arc<Semaphore>) -> Arc<Semaphore> {
    remove_gate(cluster, gate);
    let hold = hold_calls(cluster, target);
    gate.close();
    hold
}

/// Hold the answers at `gate` from now on.
fn shut(gate: &Semaphore) {
    let available = u32::try_from(gate.available_permits()).unwrap();
    if available > 0 {
        gate.try_acquire_many(available).unwrap().forget();
    }
}

/// A directory move of `/users/dir` into services, coordinated by A, whose
/// nested source's primary N alone is lost at `stop` in the adopt step of
/// the nested object at `object`: C takes the nested shard over, and A
/// finishes the step through C from the reservation. The move completes
/// once, with the generation the reservation captured, and never adopts
/// the object again; no reservation is left unsettled.
fn nested_source_lost(name: &str, object: &str, stop: SourceStop) {
    let fixture = nested_source_cluster(name);
    let Nested { cluster, n, .. } = &fixture;
    let c = &cluster.c;
    let original = tree_at_primaries(&fixture);
    let index = TREE.iter().position(|path| *path == object).unwrap();
    let target = destination(object);
    // N's bodies of the object's reservation, stopped before the one the
    // stop names; C's, from the takeover on.
    let at_n = watch(&cluster.runtime, n, object, move |body| match stop {
        SourceStop::BeforeCapture => body.step == Some((0, State::Bound)),
        SourceStop::Claimed => matches!(body.step, Some((0, State::Claimed { .. }))),
        SourceStop::Committed => body.retires,
        SourceStop::Released => body.settles,
        SourceStop::Bound => false,
    });
    // B's claim is answered by N once N commits it; the answer waits here
    // until C has taken over, so B prepares nothing before N is lost.
    let claim_answers = (stop == SourceStop::Claimed).then(|| answer_gate(cluster, &cluster.b, n));
    let call = move_dir(cluster);
    let held_adoption = match stop {
        SourceStop::Bound => Some(
            hold_phase(cluster, |operation| {
                matches!(operation, DfsNamespaceOperation::AdoptObjectAtPath { object, .. }
                    if object.path == target)
            })
            .0,
        ),
        SourceStop::Claimed => {
            at_n.stopped("N claims the object for B");
            shut(claim_answers.as_ref().unwrap());
            at_n.go_on();
            wait_until("N commits B's claim", &cluster.runtime, &[n], || {
                nested_reservation(&fixture, n, object)
                    .is_some_and(|held| matches!(held.state, State::Claimed { .. }))
            });
            None
        }
        _ => {
            at_n.stopped("N reaches the body it stops before");
            None
        }
    };
    let held = nested_reservation(&fixture, n, object);
    match stop {
        SourceStop::BeforeCapture => assert_eq!(held, None, "nothing is captured yet"),
        SourceStop::Bound => assert!(
            held.as_ref().is_some_and(
                |held| held.state == State::Bound && held.expected_source == original[index]
            ),
            "N captured the object Bound: {held:?}"
        ),
        SourceStop::Claimed | SourceStop::Committed => assert!(
            held.as_ref()
                .is_some_and(|held| matches!(held.state, State::Claimed { .. })),
            "B claimed the reservation: {held:?}"
        ),
        SourceStop::Released => assert!(
            held.as_ref().is_some_and(|held| matches!(
                held.state,
                State::Released {
                    outcome: crate::DfsSourceFamilyReservationOutcome::Committed { .. },
                }
            )),
            "the retirement released the reservation: {held:?}"
        ),
    }
    if stop == SourceStop::Bound {
        // A write to the moving family is refused as busy at N, and at C
        // from the takeover on.
        busy_write(&fixture, n, object);
    }
    let at_c = watch(&cluster.runtime, c, object, |_| false);
    c_takes_the_nested_shard_over(&fixture);
    if stop == SourceStop::Bound {
        busy_write(&fixture, c, object);
    }
    drop(at_n);
    if let Some(gate) = &claim_answers {
        remove_gate(cluster, gate);
        gate.add_permits(1_000);
    }
    drop(held_adoption);
    call.recv_timeout(EVENT_BOUND)
        .expect("the move ends once C serves its source")
        .unwrap();
    moved_once(&fixture, &original, c, &cluster.b);
    // Every step C took of the reservation is one the held reservation may
    // take; no claim is given back and no adoption is sent again.
    let steps = at_c.steps();
    let committed = |step: &(u32, State)| {
        matches!(
            step,
            (
                0,
                State::Released {
                    outcome: crate::DfsSourceFamilyReservationOutcome::Committed { .. },
                }
            )
        )
    };
    match stop {
        SourceStop::BeforeCapture => assert!(
            matches!(steps.as_slice(), [(0, State::Bound), (0, State::Claimed { .. }), last] if committed(last)),
            "{steps:?}"
        ),
        SourceStop::Bound => assert!(
            matches!(steps.as_slice(), [(0, State::Claimed { .. }), last] if committed(last)),
            "{steps:?}"
        ),
        SourceStop::Claimed | SourceStop::Committed => {
            assert!(
                matches!(steps.as_slice(), [last] if committed(last)),
                "{steps:?}"
            )
        }
        SourceStop::Released => assert!(steps.iter().all(committed), "{steps:?}"),
    }
    // The object at its destination is the one the reservation captured.
    let reservation = at_c
        .bodies()
        .into_iter()
        .chain(held.map(|held| Body {
            reservation: Some(held),
            ..Default::default()
        }))
        .find_map(|body| body.reservation)
        .expect("the object's reservation");
    assert_eq!(reservation.expected_source, original[index]);
    let moved = live_at(cluster, &cluster.b, "services", &target).remove(0);
    assert_eq!(moved.object_id, reservation.destination.object_id);
    if object.ends_with("/g") {
        // A moved directory changes again as its children arrive; the file
        // is as its adoption left it.
        assert_eq!(moved.version, reservation.destination.version);
        assert_eq!(read(cluster, &target), object.as_bytes());
        // The moved file takes writes at its destination.
        cluster
            .runtime
            .client(&cluster.b)
            .unwrap()
            .posix_write_file(
                &target,
                b"written after the move",
                crate::DfsWriteOptions::replicated_eventual(vec![cluster.x.clone()]),
            )
            .unwrap();
    }
}

/// A write to the moving object at `path` through `node`'s client is
/// refused as busy: a file is written, a directory gets a new child.
fn busy_write(fixture: &Nested, node: &NodeId, path: &str) {
    let mut client = fixture.cluster.runtime.client(node).unwrap();
    let options = crate::DfsWriteOptions::replicated_eventual(vec![fixture.cluster.x.clone()]);
    let refused = if path.ends_with("/g") {
        client.posix_write_file(path, b"other bytes", options)
    } else {
        client.posix_write_file(&format!("{path}/new"), b"new bytes", options)
    };
    assert!(
        matches!(
            refused,
            Err(crate::DfsPosixError::Dfs(crate::DfsError::Busy { .. }))
        ),
        "a write to the moving {path} through {node} is refused as busy: {refused:?}"
    );
}

#[test]
fn native_nested_file_source_lost_before_its_capture() {
    nested_source_lost(
        "native-nested-file-capture",
        TREE[3],
        SourceStop::BeforeCapture,
    );
}

#[test]
fn native_nested_file_source_lost_bound() {
    nested_source_lost("native-nested-file-bound", TREE[3], SourceStop::Bound);
}

#[test]
fn native_nested_file_source_lost_claimed() {
    nested_source_lost("native-nested-file-claimed", TREE[3], SourceStop::Claimed);
}

#[test]
fn native_nested_file_source_lost_committed() {
    nested_source_lost(
        "native-nested-file-committed",
        TREE[3],
        SourceStop::Committed,
    );
}

#[test]
fn native_nested_file_source_lost_released() {
    nested_source_lost("native-nested-file-released", TREE[3], SourceStop::Released);
}

#[test]
fn native_nested_root_source_lost_before_its_capture() {
    nested_source_lost(
        "native-nested-root-capture",
        NESTED_ROOT,
        SourceStop::BeforeCapture,
    );
}

#[test]
fn native_nested_root_source_lost_bound() {
    nested_source_lost("native-nested-root-bound", NESTED_ROOT, SourceStop::Bound);
}

#[test]
fn native_nested_root_source_lost_claimed() {
    nested_source_lost(
        "native-nested-root-claimed",
        NESTED_ROOT,
        SourceStop::Claimed,
    );
}

#[test]
fn native_nested_root_source_lost_committed() {
    nested_source_lost(
        "native-nested-root-committed",
        NESTED_ROOT,
        SourceStop::Committed,
    );
}

#[test]
fn native_nested_root_source_lost_released() {
    nested_source_lost(
        "native-nested-root-released",
        NESTED_ROOT,
        SourceStop::Released,
    );
}

/// Whether `payload` is the checkpoint of A's directory move that schedules
/// the adoption of the object at `path`.
fn schedules(payload: &DfsPreparedOperationPayload, path: &str) -> bool {
    payload.metadata_effects.iter().any(|effect| {
        matches!(effect,
            DfsPreparedMetadataEffect::PutNamespaceJob { job }
                if job.root_path == "/users/dir"
                    && job.kind == DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries
                    && job.pending_frames.iter().any(|frame| matches!(frame,
                        DfsNamespaceJobFrame::CrossShardAdopt { old_path, .. } if old_path == path)))
    })
}

/// A nested file written after the scan page that schedules it and before
/// its adopt step captures it: the write is refused as busy, so the
/// generation the scan read is still the file's when the move adopts it.
#[test]
fn native_nested_file_written_between_its_scan_and_its_capture_is_refused_as_busy() {
    let fixture = nested_source_cluster("native-nested-scan-write");
    let Nested { cluster, n, .. } = &fixture;
    let g = TREE[3];
    let original = tree_at_primaries(&fixture);
    // A checkpoints the scan page of `sub` that schedules g once it has
    // moved `sub` itself (a child directory's adoption runs before its
    // scan). From then on A's calls to N wait before their dispatch, so A
    // captures nothing at N until the test releases them.
    let (stopped, go_on, stop) =
        stop_before_body(cluster, &cluster.a, move |payload| schedules(payload, g));
    let call = move_dir(cluster);
    stopped
        .recv_timeout(EVENT_BOUND)
        .expect("A checkpoints the scan page that schedules g");
    let hold = hold_calls(cluster, n);
    go_on.send(()).unwrap();
    drop(stop);
    busy_write(&fixture, &cluster.b, g);
    assert_eq!(
        nested_reservation(&fixture, n, g),
        None,
        "the write came before g's capture"
    );
    release(cluster, &hold);
    call.recv_timeout(EVENT_BOUND)
        .expect("the move ends")
        .unwrap();
    moved_once(&fixture, &original, n, &cluster.b);
}

/// Send `request` to N as A, the coordinator shard's primary, and return
/// the reservation as N's answer gives it.
fn call_as_coordinator(fixture: &Nested, request: &Request) -> DfsReservationView {
    match answer_as_coordinator(fixture, request) {
        Response::ReservationView(view) => view,
        other => panic!("a reservation call answers its reservation: {other:?}"),
    }
}

/// The address of `reservation` on the nested shard.
fn address_of(fixture: &Nested, reservation: &DfsSourceFamilyReservation) -> DfsReservationAddress {
    DfsReservationAddress {
        file_system_id: fixture.nested.file_system_id.clone(),
        source_shard_id: crate::DfsMetadataShardId::new(fixture.nested.shard_id.clone()),
        phase_id: reservation.phase_id.clone(),
    }
}

/// Send again the call A made on `reservation`, rebuilt from N's row: N
/// answers it from the row as the first call left it.
fn call_again(fixture: &Nested, call: LostAnswer, reservation: &DfsSourceFamilyReservation) {
    let address = address_of(fixture, reservation);
    let request = match call {
        LostAnswer::Inspect => Request::InspectReservation { address },
        LostAnswer::Capture => Request::CaptureReservation {
            capture: Box::new(crate::source_adoption::DfsSourceFamilyCapture {
                address,
                coordinator_shard_id: reservation.coordinator_shard_id.clone(),
                coordinator_job_id: reservation.coordinator_job_id.clone(),
                binding_digest: reservation.binding_digest.clone(),
                object_id: reservation.object_id.clone(),
                source_path: reservation.source_path.clone(),
                target_shard_id: reservation.target_shard_id.clone(),
                destination: reservation.destination.clone(),
                transfer_id: reservation.transfer_id.clone(),
            }),
        },
        LostAnswer::Step => Request::StepReservation {
            address,
            next: Box::new(reservation.clone()),
        },
        LostAnswer::Complete => {
            let State::Released {
                outcome: crate::DfsSourceFamilyReservationOutcome::Committed { digest, commit },
            } = &reservation.state
            else {
                panic!("a completed reservation is released as committed: {reservation:?}");
            };
            Request::CompleteReservation {
                address,
                digest: digest.clone(),
                commit: commit.clone(),
            }
        }
        LostAnswer::Settle => Request::SettleReservation { address },
    };
    let view = call_as_coordinator(fixture, &request);
    match call {
        LostAnswer::Settle => assert!(view.settled, "{view:?}"),
        _ => assert_eq!(
            view.reservation().unwrap(),
            Some(reservation),
            "the call sent again answers the row as the first left it"
        ),
    }
}

/// The calls a move's coordinator makes on a remote reservation, each
/// answered and its answer lost: the coordinator's step runs again from an
/// inspection of the row, and the same call sent again is answered from the
/// reservation as the first call left it, writing nothing more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LostAnswer {
    Inspect,
    Capture,
    Step,
    Complete,
    Settle,
}

/// Each body N published of the reservation once: no call's re-send wrote
/// again. The source was retired once and the reservation settled once.
fn one_body_per_step(bodies: &[Body]) {
    let mut seen = Vec::new();
    for body in bodies {
        assert!(!seen.contains(body), "{body:?} published twice: {bodies:?}");
        seen.push(body.clone());
    }
    assert_eq!(
        bodies.iter().filter(|body| body.retires).count(),
        1,
        "{bodies:?}"
    );
    assert_eq!(
        bodies.iter().filter(|body| body.settles).count(),
        1,
        "{bodies:?}"
    );
}

/// A directory move of `/users/dir` into services, coordinated by A, in
/// which the answer to A's `call` on the reservation of `/users/dir/sub/g`
/// at N is lost once. A's next call on N waits until the test has sent the
/// call again, which N answers from the row as the first call left it. The
/// move completes once and N publishes each step of the reservation once.
fn nested_call_answer_lost(name: &str, call: LostAnswer) {
    let fixture = nested_source_cluster(name);
    let Nested { cluster, n, .. } = &fixture;
    let g = TREE[3];
    let original = tree_at_primaries(&fixture);
    // Every answer from N to A passes this gate until it is closed: the call
    // in flight then loses its answer.
    let gate = answer_gate(cluster, &cluster.a, n);
    let at_n = watch(&cluster.runtime, n, g, move |body| match call {
        // The claim's body comes from B; A's next call on N is the
        // inspection that reads the claim.
        LostAnswer::Inspect => matches!(body.step, Some((0, State::Claimed { .. }))),
        LostAnswer::Capture => body.step == Some((0, State::Bound)),
        LostAnswer::Complete => body.retires,
        LostAnswer::Settle => body.settles,
        LostAnswer::Step => unreachable!("see the unclaim test"),
    });
    let moving = move_dir(cluster);
    at_n.stopped("N reaches the call's body");
    let hold = if call == LostAnswer::Inspect {
        // The inspection's answer alone waits at a gate of its own.
        remove_gate(cluster, &gate);
        let inspection = gate_calls(
            cluster,
            &cluster.a,
            n,
            None,
            1,
            FaultAction::PauseAfterDispatch,
            0,
        );
        at_n.go_on();
        wait_until("A inspects the claim", &cluster.runtime, &[n], || {
            calls_taken(cluster, &inspection, 1) == 1
        });
        lose_answer(cluster, n, &inspection)
    } else {
        let hold = lose_answer(cluster, n, &gate);
        at_n.go_on();
        hold
    };
    wait_until("A calls N again", &cluster.runtime, &[n], || {
        calls_taken(cluster, &hold, 32) > 0
    });
    let held = nested_reservation(&fixture, n, g);
    let row = match call {
        LostAnswer::Settle => {
            assert_eq!(held, None, "N settled the reservation");
            at_n.bodies()
                .into_iter()
                .rev()
                .find_map(|body| body.reservation)
        }
        _ => held,
    }
    .expect("the reservation");
    assert!(
        match call {
            LostAnswer::Inspect => matches!(row.state, State::Claimed { .. }),
            LostAnswer::Capture => row.state == State::Bound,
            LostAnswer::Complete | LostAnswer::Settle => {
                matches!(row.state, State::Released { .. })
            }
            LostAnswer::Step => unreachable!(),
        },
        "N served the call: {row:?}"
    );
    call_again(&fixture, call, &row);
    release(cluster, &hold);
    moving
        .recv_timeout(EVENT_BOUND)
        .expect("the move ends")
        .unwrap();
    moved_once(&fixture, &original, n, &cluster.b);
    let steps = at_n.steps();
    assert!(
        matches!(
            steps.as_slice(),
            [
                (0, State::Bound),
                (0, State::Claimed { .. }),
                (0, State::Released { .. })
            ]
        ),
        "{steps:?}"
    );
    one_body_per_step(&at_n.bodies());
}

#[test]
fn native_nested_inspection_whose_answer_was_lost_is_answered_again_from_its_row() {
    nested_call_answer_lost("native-nested-lost-inspect", LostAnswer::Inspect);
}

#[test]
fn native_nested_capture_whose_answer_was_lost_is_answered_again_from_its_row() {
    nested_call_answer_lost("native-nested-lost-capture", LostAnswer::Capture);
}

#[test]
fn native_nested_completion_whose_answer_was_lost_is_answered_again_from_its_row() {
    nested_call_answer_lost("native-nested-lost-complete", LostAnswer::Complete);
}

#[test]
fn native_nested_settlement_whose_answer_was_lost_is_answered_again_from_its_row() {
    nested_call_answer_lost("native-nested-lost-settle", LostAnswer::Settle);
}

/// A directory move of `/users/dir` into a services shard switched to
/// {B, C, X}, coordinated by A, whose destination B is lost once N has
/// committed B's claim of `/users/dir/sub/g` and before B prepares the
/// file's adoption: the claimed adoption is inactive at B's successor, so A
/// gives the claim back through N, whose answer to that step is lost. The
/// same step sent again is answered from the row; A's step goes on from an
/// inspection, and the adoption is claimed again at the successor's epoch.
/// The move completes once and N publishes each step once.
#[test]
fn native_nested_unclaim_whose_answer_was_lost_is_answered_again_from_its_row() {
    let fixture = nested_source_cluster("native-nested-lost-step");
    let Nested { cluster, n, .. } = &fixture;
    let Cluster {
        runtime,
        a,
        b,
        c,
        x,
        ..
    } = cluster;
    let g = TREE[3];
    let original = tree_at_primaries(&fixture);
    let services = runtime
        .metadata_shards()
        .unwrap()
        .into_iter()
        .find(|shard| shard.shard_id == "services")
        .unwrap();
    let services = runtime
        .reassign_metadata_shard(
            &services.file_system_id,
            &services.shard_id,
            b.clone(),
            vec![c.clone(), x.clone()],
        )
        .unwrap();
    for member in [c, x] {
        catch_up(runtime, &services, "/services", member);
    }
    let set = members(&services).into_iter().collect();
    let switch = build_metadata_write_set_switch(&cut(runtime, &services), &set).unwrap();
    submit(runtime, &services, &switch);
    let services = cut(runtime, &services).shard;
    keep_with_paths(runtime, &services, &[x]);
    let gate = answer_gate(cluster, a, n);
    let at_n = watch(runtime, n, g, |body| {
        matches!(body.step, Some((0, State::Claimed { .. })))
            || body.step == Some((1, State::Bound))
    });
    let moving = move_dir_through(cluster, x);
    at_n.stopped("N claims the file for B");
    // B is cut off before the claim's answer reaches it: the claim commits
    // at N, and B prepares nothing its members hold.
    runtime.partition_node(
        b,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    at_n.go_on();
    lose(runtime, &[a, c, x, n], b);
    wait_until(
        "a member takes the services shard over",
        runtime,
        &[c, x],
        || record_from(runtime, &services, x).shard.primary_node_id != *b,
    );
    let successor = record_from(runtime, &services, x).shard;
    at_n.stopped("A gives the claim back");
    let hold = lose_answer(cluster, n, &gate);
    at_n.go_on();
    wait_until("A calls N again", runtime, &[n], || {
        calls_taken(cluster, &hold, 32) > 0
    });
    let row = nested_reservation(&fixture, n, g).unwrap();
    assert_eq!(
        (row.attempt, &row.state),
        (1, &State::Bound),
        "N gave the claim back"
    );
    call_again(&fixture, LostAnswer::Step, &row);
    release(cluster, &hold);
    moving
        .recv_timeout(EVENT_BOUND)
        .expect("the move ends")
        .unwrap();
    moved_once(&fixture, &original, n, &successor.primary_node_id);
    let steps = at_n.steps();
    assert!(
        matches!(steps.as_slice(), [
            (0, State::Bound),
            (0, State::Claimed { target: first }),
            (1, State::Bound),
            (1, State::Claimed { target: second }),
            (1, State::Released { .. }),
        ] if first.owner_epoch == services.epoch && second.owner_epoch == successor.epoch),
        "{steps:?}"
    );
    one_body_per_step(&at_n.bodies());
}

/// A touch of g's object, as a body published on the nested shard by
/// `node`'s service for it, past every path guard: the refusal it meets and
/// the guards that refused it on this thread.
fn touch_g(
    fixture: &Nested,
    g_object: &crate::DfsObjectMetadata,
    node: &NodeId,
    operation_id: &str,
) -> (
    Result<(), crate::DfsError>,
    Vec<crate::maintenance::guard_waits::DfsRefusingGuard>,
) {
    let mut service = fixture
        .cluster
        .runtime
        .metadata_primary_service(TREE[3])
        .unwrap();
    assert_eq!(
        service.node_id(),
        node,
        "{node} is the nested shard's primary"
    );
    let mut touched = g_object.clone();
    touched.modified_at_unix_nanos += 1;
    touched.changed_at_unix_nanos += 1;
    touched.version = crate::DfsVersion::generate();
    let scope = crate::maintenance::guard_waits::DfsGuardRefusalScope::enter();
    let outcome = service.put_visible_object_and_version_with_operation_id(
        &touched,
        None,
        Some(operation_id.to_owned()),
    );
    (outcome, scope.finish())
}

/// With g's reservation Bound and its adoption held, C takes the nested
/// shard over. A body that touches g, published on the nested shard at C
/// past the move root's path guard, is refused by the reservation row in
/// C's copy alone; once the move has settled the row, the row refuses it no
/// more (the body then fails only because g's source is retired).
#[test]
fn native_nested_reservation_row_alone_refuses_a_body_on_its_family_at_the_successor() {
    let fixture = nested_source_cluster("native-nested-row-fence");
    let cluster = &fixture.cluster;
    let c = &cluster.c;
    let g = TREE[3];
    let original = tree_at_primaries(&fixture);
    let target = destination(g);
    let call = move_dir(cluster);
    let (held_adoption, _) = hold_phase(cluster, |operation| {
        matches!(operation, DfsNamespaceOperation::AdoptObjectAtPath { object, .. }
            if object.path == target)
    });
    c_takes_the_nested_shard_over(&fixture);
    let row = nested_reservation(&fixture, c, g).expect("C holds g's reservation");
    assert_eq!(row.state, State::Bound);
    let g_object = live(&fixture, c, g).remove(0);
    let (outcome, refusals) = touch_g(&fixture, &g_object, c, "nested-row-fence-held");
    assert!(
        matches!(&outcome, Err(crate::DfsError::Busy { path }) if path == g),
        "{outcome:?}"
    );
    assert_eq!(
        refusals,
        [
            crate::maintenance::guard_waits::DfsRefusingGuard::SourceReservation {
                job_id: DfsSourceFamilyReservation::job_id_for(&row.phase_id),
                shard_id: crate::DfsMetadataShardId::new("nested"),
                path: g.to_owned(),
            }
        ],
        "only g's reservation row refused the body"
    );
    drop(held_adoption);
    call.recv_timeout(EVENT_BOUND)
        .expect("the move ends")
        .unwrap();
    moved_once(&fixture, &original, c, &cluster.b);
    let (outcome, refusals) = touch_g(&fixture, &g_object, c, "nested-row-fence-settled");
    assert_eq!(
        refusals,
        Vec::new(),
        "the settled row refuses nothing: {outcome:?}"
    );
    assert!(
        !matches!(outcome, Err(crate::DfsError::Busy { .. })),
        "{outcome:?}"
    );
}

/// N's answer to `request`, sent as A, the coordinator shard's primary,
/// under A's records of the nested and the users shards.
fn answer_as_coordinator(fixture: &Nested, request: &Request) -> Response {
    let cluster = &fixture.cluster;
    let call = crate::source_adoption::DfsSourceAdoptionCall {
        stamps: [&fixture.nested, &cluster.users]
            .into_iter()
            .map(|shard| {
                crate::source_adoption::DfsShardEpochStamp::of(
                    &record_from(&cluster.runtime, shard, &cluster.a).shard,
                )
            })
            .collect(),
        request: request.clone(),
    };
    let request = sinomo_core::network::ObjectRpcRequest::encode_body(
        crate::source_adoption::SOURCE_ADOPTION_ROUTE,
        crate::DFS_RPC_CATEGORY,
        &call,
    )
    .unwrap();
    fixture
        .cluster
        .runtime
        .rpc_request(&fixture.cluster.a, &fixture.n, request, EVENT_BOUND)
        .unwrap()
        .decode_body::<Response>()
        .unwrap()
}

/// With g's reservation Bound at N and its adoption held, A asks N, as the
/// move's coordinator, for steps that give no claim back: to give the bound
/// reservation up, to claim it, and to bind it again at its next attempt.
/// N refuses each with its typed refusal and writes nothing; the move then
/// completes once, and N publishes each step of the reservation once.
#[test]
fn native_nested_source_refuses_a_coordinator_step_that_gives_no_claim_back() {
    let fixture = nested_source_cluster("native-nested-step-refused");
    let Nested { cluster, n, .. } = &fixture;
    let g = TREE[3];
    let original = tree_at_primaries(&fixture);
    let target = destination(g);
    let at_n = watch(&cluster.runtime, n, g, |_| false);
    let moving = move_dir(cluster);
    let (held_adoption, _) = hold_phase(cluster, |operation| {
        matches!(operation, DfsNamespaceOperation::AdoptObjectAtPath { object, .. }
            if object.path == target)
    });
    let row = nested_reservation(&fixture, n, g).expect("N holds g's reservation");
    assert_eq!((row.attempt, &row.state), (0, &State::Bound));
    let given_up = DfsSourceFamilyReservation {
        state: State::Released {
            outcome: crate::DfsSourceFamilyReservationOutcome::Cancelled,
        },
        ..row.clone()
    };
    let claimed = DfsSourceFamilyReservation {
        state: State::Claimed {
            target: crate::DfsPreparedOperationScope {
                file_system_id: fixture.nested.file_system_id.clone(),
                shard_id: crate::DfsMetadataShardId::new("services"),
                owner_epoch: 1,
                operation_id: "coordinator-claim".into(),
            },
        },
        ..row.clone()
    };
    let bound_again = DfsSourceFamilyReservation {
        attempt: 1,
        ..row.clone()
    };
    for next in [given_up, claimed, bound_again] {
        let answer = answer_as_coordinator(
            &fixture,
            &Request::StepReservation {
                address: address_of(&fixture, &row),
                next: Box::new(next.clone()),
            },
        );
        assert!(
            matches!(answer, Response::ReservationStepRefused),
            "N refuses the step to {next:?}: {answer:?}"
        );
        assert_eq!(
            nested_reservation(&fixture, n, g).as_ref(),
            Some(&row),
            "the refused step leaves the row as it was"
        );
    }
    drop(held_adoption);
    moving
        .recv_timeout(EVENT_BOUND)
        .expect("the move ends")
        .unwrap();
    moved_once(&fixture, &original, n, &cluster.b);
    let steps = at_n.steps();
    assert!(
        matches!(
            steps.as_slice(),
            [
                (0, State::Bound),
                (0, State::Claimed { .. }),
                (0, State::Released { .. })
            ]
        ),
        "{steps:?}"
    );
    one_body_per_step(&at_n.bodies());
}

/// A directory move of `/users/dir` into services that A's maintenance
/// alone drives, with no request: every object of [`TREE`] moves once, the
/// nested root and its file through N's reservations.
#[test]
fn native_nested_directory_move_its_coordinators_maintenance_drives_moves_the_nested_child() {
    let fixture = nested_source_cluster("native-nested-maintenance-move");
    let cluster = &fixture.cluster;
    let original = tree_at_primaries(&fixture);
    let a_root = cluster.runtime.data_dir(&cluster.a).root();
    cluster
        .runtime
        .with_main_maintenance_service(&cluster.a, |service| {
            let _ = service.posix_rename("/users/dir", "/services/dir");
        })
        .unwrap();
    crate::maintenance::job_triggers::request_jobs_turn(
        &a_root,
        [crate::DfsMetadataShardId::new("users")],
    );
    wait_until("the move ends", &cluster.runtime, &[&cluster.a], || {
        directory_move_jobs(&fixture) == [DfsNamespaceJobStatus::Completed]
    });
    let left = TREE
        .iter()
        .filter(|path| {
            let source = if shard_of(path) == "nested" {
                &fixture.n
            } else {
                &cluster.a
            };
            !live(&fixture, source, path).is_empty()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        left,
        Vec::<&&str>::new(),
        "the move left these at their sources"
    );
    moved_once(&fixture, &original, &fixture.n, &cluster.b);
}

/// Start the directory move of `/users/dir` into services from A's
/// maintenance alone, `rewrite` its durable job before any pass runs it,
/// and let A's maintenance drive it to its end.
fn move_with_rewritten_job(
    fixture: &Nested,
    rewrite: impl FnOnce(&mut crate::DfsNamespaceJobRecord),
) {
    let cluster = &fixture.cluster;
    cluster
        .runtime
        .with_main_maintenance_service(&cluster.a, |service| {
            let _ = service.posix_rename("/users/dir", "/services/dir");
            let mut job = service
                .metadata_backend
                .as_ref()
                .expect("A holds metadata")
                .list_namespace_jobs()
                .unwrap()
                .into_iter()
                .find(|job| {
                    job.root_path == "/users/dir"
                        && job.kind == DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries
                })
                .expect("A runs the directory move");
            rewrite(&mut job);
            service.persist_namespace_job(&job).unwrap();
        })
        .unwrap();
    crate::maintenance::job_triggers::request_jobs_turn(
        &cluster.runtime.data_dir(&cluster.a).root(),
        [crate::DfsMetadataShardId::new("users")],
    );
    wait_until("the move ends", &cluster.runtime, &[&cluster.a], || {
        directory_move_jobs(fixture) == [DfsNamespaceJobStatus::Completed]
    });
}

/// A recorded cursor of `/users/dir`'s scan after `f` that names `shard`.
fn cursor_after_f(
    original: &[crate::DfsObjectMetadata],
    shard: Option<&str>,
) -> crate::DfsDirectoryPageCursor {
    crate::DfsDirectoryPageCursor {
        path: TREE[1].to_owned(),
        object_id: original[1].object_id.clone(),
        dentry: None,
        shard_id: shard.map(crate::DfsMetadataShardId::new),
    }
}

/// A move whose scan of `/users/dir` recorded a cursor without a shard, as
/// a listing of one node's metadata records it, scans the directory again
/// from its start: every object of [`TREE`] moves once.
#[test]
fn native_nested_directory_scan_whose_cursor_names_no_shard_starts_again() {
    let fixture = nested_source_cluster("native-nested-scan-shardless-cursor");
    let original = tree_at_primaries(&fixture);
    move_with_rewritten_job(&fixture, |job| {
        let scan = job
            .pending_frames
            .iter_mut()
            .find_map(|frame| match frame {
                DfsNamespaceJobFrame::CrossShardDirScan {
                    source_path,
                    cursor,
                    ..
                } if source_path == TREE[0] => Some(cursor),
                _ => None,
            })
            .expect("the move scans its root");
        *scan = Some(cursor_after_f(&original, None));
    });
    moved_once(&fixture, &original, &fixture.n, &fixture.cluster.b);
}

/// A move of `/users/dir` whose first page moved every child and whose
/// recorded next page names services, which owns no child of it, scans the
/// directory again from its start: the children that moved have left their
/// sources, so every object of [`TREE`] moves once.
#[test]
fn native_nested_directory_scan_whose_cursor_names_no_owner_starts_again_past_moved_children() {
    let fixture = nested_source_cluster("native-nested-scan-unowned-cursor");
    let original = tree_at_primaries(&fixture);
    move_with_rewritten_job(&fixture, |job| {
        let first_page = job
            .pending_frames
            .iter()
            .position(|frame| {
                matches!(
                    frame,
                    DfsNamespaceJobFrame::CrossShardDirScan { source_path, .. }
                        if source_path == TREE[0]
                )
            })
            .expect("the move scans its root");
        // Below the first page's frame, as the next page a first page
        // records runs after that page's children.
        job.pending_frames.insert(
            first_page,
            DfsNamespaceJobFrame::CrossShardDirScan {
                source_path: TREE[0].to_owned(),
                target_path: destination(TREE[0]),
                cursor: Some(cursor_after_f(&original, Some("services"))),
            },
        );
    });
    moved_once(&fixture, &original, &fixture.n, &fixture.cluster.b);
}

/// N's projection is held, and then `change` gives one of the move's shards
/// a new primary, C, and returns that shard's record and the node the move
/// is sent to. The directory move that follows reaches N under C's record:
/// N, whose own record still names the former primary, waits for its
/// projection instead of refusing, and answers once the projection is
/// released. The move's coordinator's re-send timer is set past the test,
/// so nothing N refused would be sent again.
fn source_behind_a_new_primary_waits(
    fixture: &Nested,
    change: impl FnOnce(&Nested) -> (DfsMetadataShardConfig, NodeId),
) {
    let Nested { cluster, n, .. } = fixture;
    let Cluster { runtime, b, c, .. } = cluster;
    // Every node's startup is waited for here, the lost one's included.
    let client = runtime.client(b).unwrap();
    let held = runtime.hold_configuration_projection(n).unwrap();
    let waits = || crate::service_routed_namespace::stamp_ahead_test::waits(n);
    let before = waits();
    let (changed, coordinator) = change(fixture);
    wait_until("the coordinator's record names C", runtime, &[c], || {
        record_from(runtime, &changed, &coordinator)
            .shard
            .primary_node_id
            == *c
    });
    crate::maintenance::phase_resends::set_first_backoff_for_test(
        &runtime.data_dir(&coordinator).root(),
        std::time::Duration::from_secs(3_600),
    );
    let moving = move_dir_via(client, &coordinator);
    wait_until(
        "N waits on its projection under C's record",
        runtime,
        &[&coordinator, c],
        || waits() > before,
    );
    held.release_held_publication();
    moving
        .recv_timeout(EVENT_BOUND)
        .expect("the move ends")
        .unwrap();
}

/// A is lost and C takes the users shard over. N, whose projection still
/// holds A's record, gets C's first source read of the move, the page of
/// `/users/dir` it owns a child of: it waits for its projection to reach
/// C's record of the job's coordinator shard, then answers. Every object
/// moves once.
#[test]
fn native_nested_source_behind_a_new_coordinator_waits_for_its_projection_on_a_job_read() {
    let fixture = nested_source_cluster("native-nested-read-behind-coordinator");
    let original = tree_at_primaries(&fixture);
    source_behind_a_new_primary_waits(&fixture, |fixture| {
        let Nested { cluster, n, .. } = fixture;
        let Cluster {
            runtime,
            users,
            a,
            b,
            c,
            x,
        } = cluster;
        runtime.partition_node(
            a,
            Partition {
                kv: true,
                dfs: true,
            },
        );
        lose(runtime, &[x, b, n, c], a);
        wait_until(
            "C takes the users shard over and activates",
            runtime,
            &[c],
            || !shard_events(runtime, c, users, DfsMetadataTakeoverEvent::ACTIVATED).is_empty(),
        );
        (users.clone(), c.clone())
    });
    let Nested { cluster, n, .. } = &fixture;
    moved_once_at(&fixture, &original, &cluster.c, n, &cluster.b);
}

/// The id of the directory move of `/users/dir` in A's copy of the users
/// shard.
fn directory_move_job_id(fixture: &Nested) -> String {
    snapshot(&fixture.cluster.runtime, &fixture.cluster.a, "users")
        .tables
        .namespace_jobs
        .iter()
        .find(|row| {
            row.root_path == "/users/dir"
                && row.kind == DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries
        })
        .map(|row| row.job_id.clone())
        .expect("A runs the directory move")
}

/// A directory move of `/users/dir` into services that A's maintenance
/// alone drives, with no request whose caller could send it again. Its
/// capture of `/users/dir/sub/g` at N loses its answer, as does every later
/// answer N gives A: A's step parks on the undecided call. A's re-send
/// timer is set past the test, so only an event can run the step again,
/// and N's path never comes back. N is lost and C takes the nested shard
/// over: A's publication of the nested shard at C's epoch runs the step
/// again, which finishes the move through C from the reservation N
/// captured.
#[test]
fn native_nested_call_undecided_at_a_lost_source_runs_again_at_the_takeover() {
    undecided_call_runs_again_at_the_takeover("native-nested-source-wake", false);
}

/// As [`native_nested_call_undecided_at_a_lost_source_runs_again_at_the_takeover`],
/// with C's configuration projection held where it was before the
/// takeover: A's step, run again at A's publication of C's epoch, calls C
/// while C still holds the nested shard at N's. C waits for its own
/// projection instead of refusing the call, and answers once released.
#[test]
fn native_nested_call_at_a_takeover_source_behind_its_caller_waits_for_its_projection() {
    undecided_call_runs_again_at_the_takeover("native-nested-source-behind", true);
}

fn undecided_call_runs_again_at_the_takeover(name: &str, c_behind: bool) {
    let fixture = nested_source_cluster(name);
    let Nested {
        cluster, n, nested, ..
    } = &fixture;
    let c = &cluster.c;
    let g = TREE[3];
    let original = tree_at_primaries(&fixture);
    let a_root = cluster.runtime.data_dir(&cluster.a).root();
    let gate = answer_gate(cluster, &cluster.a, n);
    let at_n = watch(&cluster.runtime, n, g, |body| {
        body.step == Some((0, State::Bound))
    });
    cluster
        .runtime
        .with_main_maintenance_service(&cluster.a, |service| {
            // The move's first step yields a remote phase, which this
            // checkout drops: the job is Running with nothing sent.
            let _ = service.posix_rename("/users/dir", "/services/dir");
        })
        .unwrap();
    let job_id = directory_move_job_id(&fixture);
    crate::maintenance::job_triggers::request_jobs_turn(
        &a_root,
        [crate::DfsMetadataShardId::new("users")],
    );
    at_n.stopped("N captures g");
    // From here on no timer sends the step again. (The timer's re-send
    // count, `timer_resends_for_test`, sees refused steps only, not one
    // whose call decided nothing.)
    crate::maintenance::phase_resends::set_first_backoff_for_test(
        &a_root,
        std::time::Duration::from_secs(3_600),
    );
    gate.close();
    at_n.go_on();
    let job = crate::read_handoff::DfsReadOwner::Job(job_id);
    wait_until(
        "A parks the move on its undecided call",
        &cluster.runtime,
        &[&cluster.a],
        || crate::maintenance::phase_resends::parked_owners(&a_root).get(&job) == Some(&false),
    );
    let row = nested_reservation(&fixture, n, g).expect("N captured g");
    assert_eq!((row.attempt, &row.state), (0, &State::Bound));
    let at_c = watch(&cluster.runtime, c, g, |_| false);
    if c_behind {
        let held = cluster.runtime.hold_configuration_projection(c).unwrap();
        let waits = || crate::service_routed_namespace::stamp_ahead_test::waits(c);
        let before = waits();
        cluster.runtime.partition_node(
            n,
            Partition {
                kv: true,
                dfs: true,
            },
        );
        lose(
            &cluster.runtime,
            &[c, &cluster.x, &cluster.a, &cluster.b],
            n,
        );
        wait_until(
            "C waits on its projection for A's call",
            &cluster.runtime,
            &[&cluster.a, c],
            || waits() > before,
        );
        assert_eq!(
            &record_from(&cluster.runtime, nested, &cluster.a)
                .shard
                .primary_node_id,
            c,
            "A called C under C's record"
        );
        held.release_held_publication();
    } else {
        c_takes_the_nested_shard_over(&fixture);
    }
    wait_until(
        "the takeover's publication runs the parked step again",
        &cluster.runtime,
        &[&cluster.a, c],
        || directory_move_jobs(&fixture) == [DfsNamespaceJobStatus::Completed],
    );
    remove_gate(cluster, &gate);
    moved_once(&fixture, &original, c, &cluster.b);
    assert!(crate::maintenance::phase_resends::parked_owners(&a_root).is_empty());
    let steps = at_c.steps();
    assert!(
        matches!(
            steps.as_slice(),
            [
                (0, State::Claimed { .. }),
                (
                    0,
                    State::Released {
                        outcome: crate::DfsSourceFamilyReservationOutcome::Committed { .. }
                    }
                )
            ]
        ),
        "C takes the reservation N captured on: {steps:?}"
    );
}

/// The services shard is handed from B to C. N, whose projection still
/// holds B's record of it, gets C's claim of a nested reservation as the
/// destination's primary: it waits for its projection to reach C's record,
/// then answers. Every object moves once.
#[test]
fn native_nested_source_behind_a_new_destination_waits_for_its_projection_on_its_claim() {
    let fixture = nested_source_cluster("native-nested-claim-behind-destination");
    let original = tree_at_primaries(&fixture);
    source_behind_a_new_primary_waits(&fixture, |fixture| {
        let Cluster {
            runtime, a, b, c, ..
        } = &fixture.cluster;
        let services = runtime
            .metadata_shards()
            .unwrap()
            .into_iter()
            .find(|shard| shard.shard_id == "services")
            .expect("the services shard");
        // B stays a member: once C leads the shard, C's keeper switches it
        // to the write-set protocol, which changes members only by recruit
        // and remove.
        runtime
            .reassign_metadata_shard(
                &services.file_system_id,
                "services",
                c.clone(),
                vec![b.clone()],
            )
            .unwrap();
        (services, a.clone())
    });
    let Nested { cluster, n, .. } = &fixture;
    moved_once_at(&fixture, &original, &cluster.a, n, &cluster.c);
}

/// A directory move that A coordinates through B's client: N captures
/// `/users/dir/sub/g`, and A is lost before N's answer reaches it. N's
/// projection is held from before A's loss, so N still holds A's record of
/// the users shard when C takes it over. B's call follows the users shard's
/// record to C, which resumes the move at g's adopt step: its first call to
/// N is the inspection of g's reservation, under C's record of the job's
/// coordinator shard. C's re-send timer is set past the test. N waits for
/// its projection instead of refusing C as not the coordinator, answers
/// once the projection is released, and the move finishes through C from
/// the reservation N captured.
#[test]
fn native_nested_source_behind_a_new_coordinator_waits_for_its_projection_on_its_reservation() {
    let fixture = nested_source_cluster("native-nested-call-behind-coordinator");
    let Nested { cluster, n, .. } = &fixture;
    let Cluster {
        runtime,
        users,
        a,
        b,
        c,
        x,
    } = cluster;
    let g = TREE[3];
    let original = tree_at_primaries(&fixture);
    crate::maintenance::phase_resends::set_first_backoff_for_test(
        &runtime.data_dir(c).root(),
        std::time::Duration::from_secs(3_600),
    );
    let at_n = watch(runtime, n, g, |body| body.step == Some((0, State::Bound)));
    let moving = move_dir_through(cluster, b);
    at_n.stopped("N captures g");
    let held = runtime.hold_configuration_projection(n).unwrap();
    let waits = || crate::service_routed_namespace::stamp_ahead_test::waits(n);
    let before = waits();
    runtime.partition_node(
        a,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    lose(runtime, &[x, b, n, c], a);
    wait_until(
        "C takes the users shard over and activates",
        runtime,
        &[c],
        || !shard_events(runtime, c, users, DfsMetadataTakeoverEvent::ACTIVATED).is_empty(),
    );
    at_n.go_on();
    drop(at_n);
    wait_until(
        "N waits on its projection for C's call",
        runtime,
        &[c],
        || waits() > before,
    );
    held.release_held_publication();
    moving
        .recv_timeout(EVENT_BOUND)
        .expect("the move ends")
        .unwrap();
    moved_once_at(&fixture, &original, c, n, b);
}

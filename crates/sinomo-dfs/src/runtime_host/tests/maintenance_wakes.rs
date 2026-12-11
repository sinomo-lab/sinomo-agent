//! The maintenance loop runs on events only: a quiet node runs nothing, each
//! wake runs its work once and at once, wakes during a tick coalesce into
//! one follow-up pass, a released mounted-mutation lease is its marker's
//! event, and only a failed tick keeps a timer.

use super::*;
use crate::maintenance::phase_runs::{
    EXECUTOR_TURN_LAUNCH, FULL_TICK_COMPLETION, FULL_TICK_LAUNCH, JOBS_TURN_LAUNCH, PROBE,
    WRITES_TURN_LAUNCH, count,
};

/// What `root`'s maintenance loop has launched: probes, full ticks, and
/// executor, jobs and writes turns.
fn launched(root: &std::path::Path) -> [u64; 5] {
    [
        count(root, PROBE),
        count(root, FULL_TICK_LAUNCH),
        count(root, EXECUTOR_TURN_LAUNCH),
        count(root, JOBS_TURN_LAUNCH),
        count(root, WRITES_TURN_LAUNCH),
    ]
}

/// Waits until each node's maintenance has run its startup probe and then
/// launched nothing for `quiet`.
fn settle(native: &crate::test_runtime::DfsTestRuntime, nodes: &[NodeId], quiet: Duration) {
    let roots = nodes
        .iter()
        .map(|node| native.data_dir(node).root())
        .collect::<Vec<_>>();
    let all = || roots.iter().map(|root| launched(root)).collect::<Vec<_>>();
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut last = all();
    let mut since = Instant::now();
    loop {
        std::thread::sleep(Duration::from_millis(100));
        let now = all();
        if now != last {
            last = now;
            since = Instant::now();
        } else if last.iter().all(|counts| counts[0] > 0) && since.elapsed() >= quiet {
            return;
        }
        assert!(Instant::now() < deadline, "maintenance settles: {last:?}");
    }
}

/// Waits until `root`'s full ticks have all completed and `root` then
/// launched nothing for `quiet`; returns what it launched.
fn idle_after(root: &std::path::Path, quiet: Duration) -> [u64; 5] {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut last = launched(root);
    let mut since = Instant::now();
    loop {
        std::thread::sleep(Duration::from_millis(20));
        let now = launched(root);
        if now != last {
            last = now;
            since = Instant::now();
        } else if count(root, FULL_TICK_COMPLETION) == last[1] && since.elapsed() >= quiet {
            return last;
        }
        assert!(Instant::now() < deadline, "maintenance goes idle: {last:?}");
    }
}

fn delta(after: [u64; 5], before: [u64; 5]) -> [u64; 5] {
    std::array::from_fn(|index| after[index] - before[index])
}

/// A cluster with no work runs no probe, tick or turn on any node.
#[test]
fn a_quiet_cluster_runs_no_maintenance() {
    let (native, nodes) =
        crate::test_runtime::DfsTestRuntime::start_cluster("dfs-maintenance-quiet-cluster", 2)
            .unwrap();
    settle(&native, &nodes, Duration::from_secs(3));
    let before = nodes
        .iter()
        .map(|node| launched(&native.data_dir(node).root()))
        .collect::<Vec<_>>();
    std::thread::sleep(Duration::from_secs(60));
    let after = nodes
        .iter()
        .map(|node| launched(&native.data_dir(node).root()))
        .collect::<Vec<_>>();
    native.close().unwrap();
    assert_eq!(
        after, before,
        "a quiet cluster probes and ticks nothing over 60 s: [probes, full ticks, executor, jobs, writes turns] per node"
    );
}

/// Wakes `root`'s maintenance with `wake` and returns what it launched until
/// idle, after checking that the first launch came at once.
fn launched_by(
    case: &str,
    data_dir: &SinomoDataDir,
    wake: impl FnOnce(&SinomoDataDir),
) -> [u64; 5] {
    let root = data_dir.root();
    let before = launched(&root);
    let woken = Instant::now();
    wake(data_dir);
    let first = loop {
        if launched(&root) != before {
            break woken.elapsed();
        }
        assert!(
            woken.elapsed() < Duration::from_secs(5),
            "{case}: nothing ran"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    assert!(
        first < Duration::from_secs(1),
        "{case}: ran after {first:?}"
    );
    delta(idle_after(&root, Duration::from_secs(2)), before)
}

/// The full ticks one maintenance request runs on an idle node: the rest of
/// the pass a previous wake left at a page bound, then the first tick of a
/// fresh pass, whose phases all run after the wake.
fn one_wake(native: &crate::test_runtime::DfsTestRuntime, node: &NodeId) -> u64 {
    let pass = launched_by(
        "a maintenance request",
        native.data_dir(node),
        notify_daemon_dfs_maintenance_work,
    );
    assert!(pass[1] >= 1, "a maintenance request runs a tick: {pass:?}");
    assert_eq!(
        pass,
        [pass[1], pass[1], 0, 0, 0],
        "each of its ticks has its own post-tick probe, and nothing else runs"
    );
    pass[1]
}

/// Each kind of wake runs its own work exactly once, at once. A maintenance
/// request is how a mounted-mutation report, a committed edge, a handed-off
/// read's answer or event, and a handoff observed by default reconciliation
/// reach maintenance. A probe request is how a publication of a probe input (a placement job, a
/// membership handoff, its completion proof, a shard assignment or a
/// filesystem configuration), the executor's needs reaching zero, and the
/// admission release after a yielded full turn reach it.
#[test]
fn each_maintenance_wake_runs_its_work_once_and_at_once() {
    let (native, nodes) =
        crate::test_runtime::DfsTestRuntime::start_cluster("dfs-maintenance-wake-kinds", 1)
            .unwrap();
    let node = nodes[0].clone();
    let data_dir = native.data_dir(&node).clone();
    settle(&native, &nodes, Duration::from_secs(3));
    // The first wake leaves the node where every later wake starts: a fresh
    // pass stopped at its first page bound.
    one_wake(&native, &node);
    let ticks = one_wake(&native, &node);
    assert_eq!(
        one_wake(&native, &node),
        ticks,
        "every maintenance request runs the same pass's ticks"
    );
    assert_eq!(
        launched_by(
            "a probe request",
            &data_dir,
            request_daemon_dfs_maintenance_probe
        ),
        [1, 0, 0, 0, 0],
        "a probe request with no work for this node probes once and runs no tick"
    );
    assert_eq!(
        launched_by("an executor wake", &data_dir, |data_dir| {
            crate::repair_executor::wake_repair_executor(&data_dir.root(), "test")
        }),
        [0, 0, 1, 0, 0],
        "an executor wake runs one executor turn"
    );
    native.close().unwrap();
}

/// Wakes that arrive while a tick runs coalesce into one follow-up pass,
/// whatever their number: they run exactly what one wake runs. Probe
/// requests made meanwhile are served by the tick's own post-tick probe.
#[test]
fn a_burst_of_wakes_during_a_tick_runs_one_follow_up_tick() {
    let (native, nodes) =
        crate::test_runtime::DfsTestRuntime::start_cluster("dfs-maintenance-wake-burst", 1)
            .unwrap();
    let data_dir = native.data_dir(&nodes[0]).clone();
    let root = data_dir.root();
    settle(&native, &nodes, Duration::from_secs(3));
    one_wake(&native, &nodes[0]);
    let one = one_wake(&native, &nodes[0]);
    let before = launched(&root);
    let hold = crate::maintenance::phase_runs::hold_full_ticks(&root);
    notify_daemon_dfs_maintenance_work(&data_dir);
    let held = Instant::now() + Duration::from_secs(5);
    while count(&root, FULL_TICK_LAUNCH) == before[1] {
        assert!(Instant::now() < held, "the wake launched a tick");
        std::thread::sleep(Duration::from_millis(1));
    }
    for _ in 0..32 {
        notify_daemon_dfs_maintenance_work(&data_dir);
        request_daemon_dfs_maintenance_probe(&data_dir);
    }
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(
        delta(launched(&root), before),
        [0, 1, 0, 0, 0],
        "the held tick is the only one running"
    );
    drop(hold);
    let after = idle_after(&root, Duration::from_secs(3));
    native.close().unwrap();
    assert_eq!(
        delta(after, before),
        [one, one, 0, 0, 0],
        "the held tick and the 32 wakes run what one wake runs ({one} ticks), each with its own post-tick probe"
    );
}

/// A tick that fails runs again on its fallback timer, whose delay doubles:
/// 5 s after the first failure, 10 s after the second.
#[test]
fn a_failed_tick_runs_again_on_its_doubling_fallback() {
    let name = "dfs-maintenance-failed-tick-fallback";
    let root = temp_root(name);
    let data_dir = SinomoDataDir::new(root.path());
    let node = NodeId::generate();
    write_test_cluster_state(root.path(), &node);
    let cluster = Arc::new(TestDfsClusterAccess {
        local_data_dir: data_dir.clone(),
        authority_data_dir: data_dir.clone(),
        peers: None,
        object_rpc: None,
        forward_reads: false,
        full_commit_calls: AtomicUsize::new(0),
        compact_commit_calls: AtomicUsize::new(0),
    });
    let host = Arc::new(DfsRuntimeHost::new(
        cluster,
        Arc::new(TestDfsObjectRpcTransport),
        None,
    ));
    register_dfs_runtime_host(&data_dir, &host).unwrap();
    let runtime = daemon_test_runtime(name);
    let (resources, monitor) = sinomo_device::node_resource_channel();
    resources.publish(sinomo_device::NodeResourceSnapshot::observed(
        sinomo_device::NodeResourceMode::Normal,
        sinomo_device::NodeNetworkMetering::Unmetered,
    ));
    let data_root = data_dir.root();
    let notify = daemon_dfs_maintenance_notify(&data_dir).unwrap();
    let (_prepared, prepared_rx) = tokio::sync::watch::channel(true);
    let (shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = runtime.spawn(super::super::component_runtime::run_component_maintenance(
        DfsRuntimePaths::new(&data_dir),
        runtime.handle().clone(),
        monitor,
        prepared_rx,
        shutdown_rx,
    ));
    let started = Instant::now() + Duration::from_secs(5);
    while count(
        &data_root,
        crate::maintenance::phase_runs::MAINTENANCE_LOOP_ITERATION,
    ) == 0
    {
        assert!(Instant::now() < started, "the maintenance loop started");
        std::thread::sleep(Duration::from_millis(5));
    }
    // Every tick now fails at once: it finds no runtime owner.
    unregister_dfs_runtime_host(&data_dir);
    let woken = Instant::now();
    notify.notify_one();
    let ticks_at = |seconds: u64| {
        std::thread::sleep(
            (woken + Duration::from_secs(seconds)).saturating_duration_since(Instant::now()),
        );
        count(&data_root, FULL_TICK_LAUNCH)
    };
    // The startup probe is due 15 s after the loop started; every sample is
    // taken before it.
    let ticks = [ticks_at(3), ticks_at(8), ticks_at(13)];
    shutdown.send(true).unwrap();
    runtime.block_on(task).unwrap();
    host.shutdown();
    crate::repair_executor::reset_repair_executor_for_test(&data_root);
    assert_eq!(
        ticks,
        [1, 2, 2],
        "the wake's tick, its fallback 5 s later, and none in the 10 s that follow"
    );
}

/// Waits up to `bound` for `done`, and returns how long it took.
fn within(what: &str, bound: Duration, mut done: impl FnMut() -> bool) -> Duration {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < bound, "{what} within {bound:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    started.elapsed()
}

/// A placement job another node publishes wakes the root primary's
/// maintenance through its probe, and its ticks run the job to completion
/// with no manual tick and no timer. The publisher, which is not the root
/// primary, probes and runs no tick for it.
#[test]
fn a_placement_job_published_elsewhere_runs_at_the_root_primary_at_once() {
    let (native, nodes) = crate::test_runtime::DfsTestRuntime::start_cluster(
        "dfs-maintenance-placement-publication",
        2,
    )
    .unwrap();
    let root_primary = native.root_shard().unwrap().primary_node_id;
    let publisher = nodes
        .iter()
        .find(|node| **node != root_primary)
        .unwrap()
        .clone();
    settle(&native, &nodes, Duration::from_secs(3));
    let primary_root = native.data_dir(&root_primary).root();
    let publisher_root = native.data_dir(&publisher).root();
    let primary_before = launched(&primary_root);
    let publisher_before = launched(&publisher_root);
    let mut policy =
        crate::DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 1).unwrap();
    policy.required_node_ids.push(root_primary.clone());
    let job = native
        .apply_placement_policy(
            &publisher,
            "/placement-wake",
            crate::DfsPlacementScope::Subtree,
            policy,
        )
        .unwrap();
    let control = native.shared_control_plane().unwrap();
    let state = || {
        control.with_client(|kv| {
            DfsControlPlaneStore::new(kv.as_mut())
                .placement_reconciliation(&job.file_system_id, &job.job_id)
                .unwrap()
                .unwrap()
                .state
        })
    };
    let took = within(
        "the root primary runs the published job to its end",
        Duration::from_secs(20),
        || state().is_terminal(),
    );
    let final_state = state();
    let primary = delta(
        idle_after(&primary_root, Duration::from_secs(2)),
        primary_before,
    );
    let publisher_ran = delta(launched(&publisher_root), publisher_before);
    drop(control);
    native.close().unwrap();
    assert_eq!(
        final_state,
        crate::DfsPlacementReconciliationState::Completed
    );
    assert!(
        primary[0] >= 1 && primary[1] >= 1,
        "the root primary probed and ticked: {primary:?}"
    );
    assert_eq!(
        publisher_ran[1], 0,
        "the publisher holds no placement work: {publisher_ran:?}"
    );
    assert!(
        took < Duration::from_secs(10),
        "ran without a timer: {took:?}"
    );
}

/// A primary handoff another node requests wakes the retiring primary's
/// maintenance through its probe, which completes the handoff. The
/// completion proof's publication then wakes the promoted primary's
/// maintenance, whose probe finds the rebind and runs a tick for it.
/// Neither waits for a timer or a manual tick.
/// A probe request that arrives while a tick runs is an event of its own: a
/// placement job published while the root primary's tick runs, after that
/// tick's page found no job, runs in the follow-up tick with no other event.
#[test]
fn work_published_during_a_tick_runs_in_the_follow_up_tick() {
    let (native, nodes) = crate::test_runtime::DfsTestRuntime::start_cluster(
        "dfs-maintenance-published-during-tick",
        2,
    )
    .unwrap();
    let root_primary = native.root_shard().unwrap().primary_node_id;
    let publisher = nodes
        .iter()
        .find(|node| **node != root_primary)
        .unwrap()
        .clone();
    settle(&native, &nodes, Duration::from_secs(3));
    let primary_root = native.data_dir(&root_primary).root();
    // A requested reconciliation runs a pass on the root primary whose
    // placement page finds no job; its loop then waits after the pass's last
    // tick, which leaves nothing at its bound, before the probe that follows.
    let hold = crate::maintenance::phase_runs::hold_after_pass_end(&primary_root);
    let pass_ends = count(&primary_root, crate::maintenance::phase_runs::PASS_END);
    request_daemon_dfs_maintenance_reconciliation(&DaemonPaths::new(
        native.data_dir(&root_primary),
    ))
    .unwrap();
    within(
        "the root primary's pass ends",
        Duration::from_secs(20),
        || count(&primary_root, crate::maintenance::phase_runs::PASS_END) > pass_ends,
    );
    let mut policy =
        crate::DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 1).unwrap();
    policy.required_node_ids.push(root_primary.clone());
    let job = native
        .apply_placement_policy(
            &publisher,
            "/published-during-tick",
            crate::DfsPlacementScope::Subtree,
            policy,
        )
        .unwrap();
    // The root primary's publication shows the job, so its probe request was
    // made while the loop held.
    let key = crate::control_plane::placement_reconciliation_key(&job.file_system_id, &job.job_id);
    let publication = native.authority_publication(&root_primary).unwrap();
    within(
        "the root primary publishes the job",
        Duration::from_secs(20),
        || {
            publication
                .borrow()
                .entry(&key)
                .is_some_and(|entry| entry.is_some())
        },
    );
    drop(hold);
    let control = native.shared_control_plane().unwrap();
    let state = || {
        control.with_client(|kv| {
            DfsControlPlaneStore::new(kv.as_mut())
                .placement_reconciliation(&job.file_system_id, &job.job_id)
                .unwrap()
                .unwrap()
                .state
        })
    };
    let finished = {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if state().is_terminal() {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let final_state = state();
    drop(control);
    native.close().unwrap();
    assert!(
        finished,
        "the request made during the tick runs the job in the follow-up tick: {final_state:?}"
    );
    assert_eq!(
        final_state,
        crate::DfsPlacementReconciliationState::Completed
    );
}

#[test]
fn a_primary_handoff_requested_elsewhere_completes_and_rebinds_at_once() {
    let (native, service, current) = crate::test_support::current_native_metadata_service(
        "dfs-maintenance-handoff-wakes",
        3,
        "/",
    )
    .unwrap();
    drop(service);
    assert_eq!(current.replica_node_ids.len(), 2);
    let retiring = current.primary_node_id.clone();
    let promoted = current.replica_node_ids[0].clone();
    let requester = current.replica_node_ids[1].clone();
    let nodes = [retiring.clone(), promoted.clone(), requester.clone()];
    settle(&native, &nodes, Duration::from_secs(3));
    let work = |node: &NodeId| {
        daemon_dfs_pending_reactive_maintenance_work_on_runtime(
            &DaemonPaths::new(native.data_dir(node)),
            crate::test_runtime::executor().handle(),
        )
        .unwrap()
    };
    let retiring_before = launched(&native.data_dir(&retiring).root());
    let promoted_before = launched(&native.data_dir(&promoted).root());
    let requested = Instant::now();
    let mut control = native.configuration_publisher(&requester);
    DfsControlPlaneStore::new(control.as_mut())
        .request_metadata_shard_primary_handoff(&current, &promoted)
        .unwrap()
        .expect("the handoff is recorded");
    drop(control);
    within(
        "the retiring primary's maintenance completes the handoff",
        Duration::from_secs(20),
        || {
            native.metadata_shards().unwrap().iter().any(|shard| {
                shard.shard_id == current.shard_id && shard.primary_node_id == promoted
            })
        },
    );
    within(
        "the promoted primary's maintenance rebinds the shard",
        Duration::from_secs(10),
        || work(&promoted).completed_local_primary_handoff_rebind_count == 0,
    );
    let took = requested.elapsed();
    let retiring_ran = delta(
        launched(&native.data_dir(&retiring).root()),
        retiring_before,
    );
    let promoted_ran = delta(
        launched(&native.data_dir(&promoted).root()),
        promoted_before,
    );
    assert_eq!(work(&retiring).pending_local_membership_handoff_count, 0);
    native.close().unwrap();
    assert!(
        retiring_ran[1] >= 1,
        "the retiring primary ticked: {retiring_ran:?}"
    );
    // The proof's publication woke the promoted primary. Its probe runs a
    // tick for the rebind, unless the promoted lane's own open or a served
    // request rebound first.
    assert!(
        promoted_ran[0] >= 1,
        "the promoted primary probed: {promoted_ran:?}"
    );
    assert!(
        took < Duration::from_secs(20),
        "ran without a timer: {took:?}"
    );
}

/// Prepares a mounted mutation and captures its success, so that its marker
/// is exactly recoverable once its lease is released.
fn captured_mounted_mutation<'session>(
    store: &sinomo_dfs::MountedSifsMutationOutboxStore,
    session: &'session sinomo_dfs::MountedSifsHostMountSessionLease,
    label: &str,
) -> sinomo_dfs::MountedSifsMutationLease<'session> {
    let mut mutation = store
        .prepare(session, Some(label.to_string()), "mkdir")
        .expect("prepare mounted mutation");
    let arm = sinomo_core::Id::generate();
    store
        .arm_live(
            &mutation.marker().marker_id,
            &mutation.marker().marker_nonce,
            &arm,
        )
        .expect("arm mounted mutation");
    mutation
        .record_captured_success(
            &arm,
            sinomo_dfs::MountedSifsMutationCapturedWork::new(sinomo_dfs::DfsCommittedWork {
                publish_metadata: true,
                ..sinomo_dfs::DfsCommittedWork::default()
            }),
        )
        .expect("capture mounted mutation");
    mutation
}

fn pending_mounted_markers(store: &sinomo_dfs::MountedSifsMutationOutboxStore) -> usize {
    store.status().expect("outbox status").pending_marker_count
}

/// A probe that finds a marker whose mount still holds its lease waits for
/// that lease and probes nothing more; the lease's drop wakes maintenance at
/// once, and the woken tick recovers the marker.
#[test]
fn a_dropped_mounted_mutation_lease_wakes_maintenance_at_once() {
    let (native, nodes) =
        crate::test_runtime::DfsTestRuntime::start_cluster("dfs-maintenance-mounted-drop", 1)
            .unwrap();
    settle(&native, &nodes, Duration::from_secs(2));
    let data_dir = native.data_dir(&nodes[0]);
    let store = sinomo_dfs::MountedSifsMutationOutboxStore::new(data_dir).unwrap();
    let session = store
        .open_host_mount_session(
            sinomo_dfs::MountedSifsMutationAdapter::Fuse,
            "/mnt/sinomo-dropped-lease",
        )
        .unwrap();
    let mutation = captured_mounted_mutation(&store, &session, "dropped-lease");
    let probed = launched_by(
        "a probe of a live marker",
        data_dir,
        request_daemon_dfs_maintenance_probe,
    );
    assert_eq!(probed, [1, 0, 0, 0, 0], "a live marker is no work yet");
    let root = data_dir.root();
    let held = launched(&root);
    std::thread::sleep(Duration::from_secs(7));
    assert_eq!(
        launched(&root),
        held,
        "nothing probes a marker whose lease is held"
    );
    let released = launched_by("the lease's drop", data_dir, |_| drop(mutation));
    assert!(
        released[0] >= 1 && released[1] >= 1,
        "the drop probes and runs the recovery: {released:?}"
    );
    within(
        "the woken tick recovers the marker",
        Duration::from_secs(10),
        || pending_mounted_markers(&store) == 0,
    );
    drop(session);
    native.close().unwrap();
}

const MOUNTED_LEASE_HOLDER_ROOT: &str = "SINOMO_TEST_MOUNTED_LEASE_HOLDER_ROOT";
const MOUNTED_LEASE_HOLDER_READY: &str = "mounted-lease-holder-ready";

/// Holds a mounted mutation's leases for an adapter process that the test
/// kills; it runs only as that child process, and ends with its parent.
#[test]
#[ignore = "the adapter process of a_killed_mounted_adapter_wakes_maintenance_at_once"]
fn mounted_lease_holder_process() {
    use std::io::{Read as _, Write as _};
    let root = std::env::var(MOUNTED_LEASE_HOLDER_ROOT).expect("the parent names the data root");
    let data_dir = SinomoDataDir::new(root);
    let store = sinomo_dfs::MountedSifsMutationOutboxStore::new(&data_dir).unwrap();
    let session = store
        .open_host_mount_session(
            sinomo_dfs::MountedSifsMutationAdapter::Fuse,
            "/mnt/sinomo-killed-adapter",
        )
        .unwrap();
    let mutation = captured_mounted_mutation(&store, &session, "killed-adapter");
    let mut stdout = std::io::stdout();
    writeln!(stdout, "{MOUNTED_LEASE_HOLDER_READY}").unwrap();
    stdout.flush().unwrap();
    // The parent holds this pipe open until it kills the process.
    let _ = std::io::stdin().read_to_end(&mut Vec::new());
    drop(mutation);
    drop(session);
}

/// The OS releases a killed adapter's leases, and that release wakes the
/// daemon's maintenance at once with no timer; the woken tick recovers the
/// adapter's marker.
#[test]
fn a_killed_mounted_adapter_wakes_maintenance_at_once() {
    use std::io::BufRead as _;
    struct Adapter(std::process::Child);
    impl Drop for Adapter {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let (native, nodes) =
        crate::test_runtime::DfsTestRuntime::start_cluster("dfs-maintenance-mounted-kill", 1)
            .unwrap();
    settle(&native, &nodes, Duration::from_secs(2));
    let data_dir = native.data_dir(&nodes[0]);
    let mut adapter = Adapter(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime_host::tests::maintenance_wakes::mounted_lease_holder_process",
                "--ignored",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env(MOUNTED_LEASE_HOLDER_ROOT, data_dir.root())
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn the adapter process"),
    );
    let stdout = adapter.0.stdout.take().unwrap();
    // The harness prints the test's name ahead of the helper's line.
    let ready = std::io::BufReader::new(stdout)
        .lines()
        .map_while(Result::ok)
        .any(|line| line.ends_with(MOUNTED_LEASE_HOLDER_READY));
    assert!(ready, "the adapter process holds its leases");
    let store = sinomo_dfs::MountedSifsMutationOutboxStore::new(data_dir).unwrap();
    assert_eq!(pending_mounted_markers(&store), 1);
    let probed = launched_by(
        "a probe of a live marker",
        data_dir,
        request_daemon_dfs_maintenance_probe,
    );
    assert_eq!(probed, [1, 0, 0, 0, 0], "a live marker is no work yet");
    let killed = launched_by("the adapter's death", data_dir, |_| {
        adapter.0.kill().expect("kill the adapter process");
        adapter.0.wait().expect("reap the adapter process");
    });
    assert!(
        killed[0] >= 1 && killed[1] >= 1,
        "the release probes and runs the recovery: {killed:?}"
    );
    within(
        "the woken tick recovers the killed adapter's marker",
        Duration::from_secs(10),
        || pending_mounted_markers(&store) == 0,
    );
    native.close().unwrap();
}

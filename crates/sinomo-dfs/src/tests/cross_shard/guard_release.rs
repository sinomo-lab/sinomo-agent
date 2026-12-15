//! A job step another node's guard refuses as busy waits for that guard's
//! end, which the refusing primary reports to the job's node; a step whose
//! phase decided nothing, or whose refusal's report is lost, is sent again by
//! its re-send timer.
//!
//! Each shard of the fixture has one member: the root shard's primary R
//! coordinates the refused job, the services primary S holds the guard, and
//! the users primary U coordinates or receives the other move. The refused
//! job has no origin request and runs only on maintenance's events, so no
//! caller's retry drives it.

use super::namespace_counts::disjoint_shard_cluster;
use super::*;
use crate::maintenance::guard_waits::notices_sent;
use crate::maintenance::phase_resends::{parked_owners, set_first_backoff_for_test};
use crate::read_handoff::DfsReadOwner;
use crate::{DfsJobGuardKind, DfsNamespaceJobStatus};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// The bound on every wait for an event.
const EVENT_BOUND: Duration = Duration::from_secs(90);
/// A first re-send backoff no test reaches: only a notice wakes the step.
const NEVER: Duration = Duration::from_secs(3600);

fn wait_for(label: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + EVENT_BOUND;
    while !done() {
        assert!(Instant::now() < deadline, "{label} within {EVENT_BOUND:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// How many times R sent each job phase to S: a parked step sends nothing
/// until its guard's end or its timer.
fn most_sends_of_a_phase(cluster: &SifsTwoPrimaryCluster) -> usize {
    let mut sends = BTreeMap::<String, usize>::new();
    for observation in cluster._runtime.rpc_observations() {
        if observation.source == cluster.replica_node
            && observation.target == cluster.services_primary_node
            && observation.route == crate::DFS_DATA_NAMESPACE_ROUTE
            && observation.phase == crate::test_runtime::RpcPhase::Decoded
            && let Some(request) = observation.dfs_request_id
            && (request.starts_with("xsj_") || request.starts_with("hlj_"))
        {
            *sends.entry(request).or_default() += 1;
        }
    }
    sends.into_values().max().unwrap_or(0)
}

fn root_of(cluster: &SifsTwoPrimaryCluster, node: &NodeId) -> PathBuf {
    cluster._runtime.data_dir(node).root()
}

fn write_options(cluster: &SifsTwoPrimaryCluster) -> DfsWriteOptions {
    DfsWriteOptions::replicated_eventual(vec![cluster.replica_node.clone()])
}

/// The job `node` holds whose root path is `root_path`.
fn job_at(cluster: &SifsTwoPrimaryCluster, node: &NodeId, path: &str) -> DfsNamespaceJobRecord {
    let jobs = cluster
        ._runtime
        .node_metadata(node)
        .unwrap()
        .list_namespace_jobs()
        .unwrap();
    jobs.iter()
        .find(|job| {
            (job.root_path == path || job.target_path.as_deref() == Some(path))
                && job.kind != DfsNamespaceJobKind::ParentCountParticipant
        })
        .cloned()
        .unwrap_or_else(|| panic!("the job of {path} on {node}: {jobs:?}"))
}

/// Record, through R's own maintenance service, a job for `operation` with
/// no origin request, and request R's jobs turn: R's maintenance runs it.
fn start_origin_less_job(
    cluster: &SifsTwoPrimaryCluster,
    root_path: &str,
    operation: impl FnOnce(&mut NetworkedDfsService<DfsNodeTransport>) + Send,
) -> String {
    let r = cluster.replica_node.clone();
    cluster
        ._runtime
        .with_main_maintenance_service(&r, |service| {
            // The step yields its first remote phase, which this checkout
            // drops; the job is Running with nothing sent.
            operation(service);
        })
        .unwrap();
    let job = job_at(cluster, &r, root_path);
    assert_eq!(job.origin, None);
    assert_eq!(job.status, DfsNamespaceJobStatus::Running);
    crate::maintenance::job_triggers::request_jobs_turn(
        &root_of(cluster, &r),
        [DfsMetadataShardId::new("root")],
    );
    job.job_id
}

fn job_status(cluster: &SifsTwoPrimaryCluster, job_id: &str) -> Option<DfsNamespaceJobRecord> {
    cluster
        ._runtime
        .node_metadata(&cluster.replica_node)
        .unwrap()
        .list_namespace_jobs()
        .unwrap()
        .into_iter()
        .find(|job| job.job_id == job_id)
}

fn wait_parked_on_refusal(cluster: &SifsTwoPrimaryCluster, job_id: &str) {
    let root = root_of(cluster, &cluster.replica_node);
    let owner = DfsReadOwner::Job(job_id.into());
    wait_for("the refused step parks on its refusal", || {
        parked_owners(&root).get(&owner) == Some(&true)
    });
    assert_eq!(
        job_status(cluster, job_id).map(|job| job.status),
        Some(DfsNamespaceJobStatus::Running),
        "a refused step keeps its job Running"
    );
}

fn wait_job_ended(cluster: &SifsTwoPrimaryCluster, job_id: &str) -> DfsNamespaceJobRecord {
    let deadline = Instant::now() + EVENT_BOUND;
    loop {
        if let Some(ended) =
            job_status(cluster, job_id).filter(|job| job.status != DfsNamespaceJobStatus::Running)
        {
            return ended;
        }
        assert!(
            Instant::now() < deadline,
            "the refused job runs on and ends within {EVENT_BOUND:?}: parked {:?}, notices {}, sends {}, job {:?}",
            parked_owners(&root_of(cluster, &cluster.replica_node)),
            notices_sent(&root_of(cluster, &cluster.services_primary_node), None),
            most_sends_of_a_phase(cluster),
            job_status(cluster, job_id).map(|job| job.pending_frames),
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A move from `caller`'s client, held at the first phase its coordinator
/// sends that `hold_at` selects; the earlier phases go through.
struct HeldMove {
    pause: crate::DfsSourcePhasePause,
    moving: std::thread::JoinHandle<Result<DfsStat, DfsPosixError>>,
}

impl HeldMove {
    fn start(
        cluster: &SifsTwoPrimaryCluster,
        coordinator: &NodeId,
        caller: &NodeId,
        from: &'static str,
        to: &'static str,
        hold_at: impl Fn(&DfsNamespaceOperation) -> bool,
    ) -> Self {
        Self::start_with(cluster, coordinator, caller, hold_at, move |mover| {
            mover.posix_rename(from, to)
        })
    }

    /// [`Self::start`] for any `operation` of `caller`'s client.
    fn start_with(
        cluster: &SifsTwoPrimaryCluster,
        coordinator: &NodeId,
        caller: &NodeId,
        hold_at: impl Fn(&DfsNamespaceOperation) -> bool,
        operation: impl FnOnce(
            &mut NetworkedDfsService<DfsNodeTransport>,
        ) -> Result<DfsStat, DfsPosixError>
        + Send
        + 'static,
    ) -> Self {
        let mut mover = cluster._runtime.client(caller).unwrap();
        let mut pause = cluster
            ._runtime
            .pause_remote_namespace_phase(coordinator)
            .unwrap();
        let moving = std::thread::spawn(move || operation(&mut mover));
        for _ in 0..16 {
            let command = pause
                .wait_captured(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT)
                .unwrap();
            let DfsNetworkMessage::NamespaceRequest(request) = command.routed_message.message
            else {
                panic!("captured another remote phase kind");
            };
            let next = cluster
                ._runtime
                .pause_remote_namespace_phase(coordinator)
                .unwrap();
            if hold_at(&request.operation) {
                drop(next);
                return Self { pause, moving };
            }
            pause.release();
            pause = next;
        }
        panic!("the held operation did not reach its held phase");
    }

    fn finish(self) -> Result<DfsStat, DfsPosixError> {
        self.pause.release();
        drop(self.pause);
        self.moving.join().unwrap()
    }
}

/// A directory move from /users/a/dir to /services/b/dir, held at its first
/// child adoption: its root is adopted and its destination reservation is
/// Running on S.
fn reserved_destination(cluster: &mut SifsTwoPrimaryCluster) -> HeldMove {
    reserved_destination_held_at(cluster, |operation| {
        matches!(operation, DfsNamespaceOperation::AdoptObjectAtPath { object, .. }
            if object.path != "/services/b/dir")
    })
}

/// [`reserved_destination`], held at the first phase `hold_at` selects.
fn reserved_destination_held_at(
    cluster: &mut SifsTwoPrimaryCluster,
    hold_at: impl Fn(&DfsNamespaceOperation) -> bool,
) -> HeldMove {
    let options = write_options(cluster);
    cluster.replica.posix_mkdir("/users/a").unwrap();
    cluster.replica.posix_mkdir("/users/a/dir").unwrap();
    for name in ["first", "second"] {
        cluster
            .replica
            .posix_write_file(
                &format!("/users/a/dir/{name}"),
                name.as_bytes(),
                options.clone(),
            )
            .unwrap();
    }
    cluster.replica.posix_mkdir("/services/b").unwrap();
    // The move's caller is its coordinator U: nothing of it runs on R.
    let users = cluster.users_primary_node.clone();
    let held = HeldMove::start(
        cluster,
        &users,
        &users,
        "/users/a/dir",
        "/services/b/dir",
        hold_at,
    );
    assert_eq!(
        cluster
            ._runtime
            .node_metadata(&cluster.services_primary_node)
            .unwrap()
            .directory_move_destination_reservations(
                &DfsMetadataShardId::new("services"),
                &sifs_file_system_id(),
                "/services/b/dir",
            )
            .unwrap()
            .len(),
        1,
        "the held move reserves its destination"
    );
    held
}

/// R's move of /x into the reserved destination is refused by the
/// reservation and parks. With `restart`, S restarts while the step is
/// parked and loses its record of the refusal.
fn reservation_refusal(name: &str, restart: bool) {
    let (mut cluster, _) = disjoint_shard_cluster(name);
    let (r, s) = (
        cluster.replica_node.clone(),
        cluster.services_primary_node.clone(),
    );
    let (r_root, s_root) = (root_of(&cluster, &r), root_of(&cluster, &s));
    set_first_backoff_for_test(&r_root, NEVER);
    let options = write_options(&cluster);
    cluster
        .replica
        .posix_write_file("/x", b"moved into a reserved directory", options)
        .unwrap();
    let moved = cluster.replica.posix_lstat_distributed("/x").unwrap();
    let held = reserved_destination(&mut cluster);
    let job = start_origin_less_job(&cluster, "/x", |service| {
        let _ = service.posix_rename("/x", "/services/b/dir/x");
    });
    wait_parked_on_refusal(&cluster, &job);
    if restart {
        // S loses its records of the refusals it made, as a restart does.
        // (A real restart also publishes S's start, whose events run R's
        // jobs again: a re-send S would record anew.)
        crate::maintenance::guard_waits::release_for_stopped_node(&s_root);
    }
    held.finish().expect("the reserving move finishes");
    if restart {
        // S has no record of the refusal: R's re-send timer, made due
        // here, sends the adoption again.
        assert_eq!(
            parked_owners(&r_root).get(&DfsReadOwner::Job(job.clone())),
            Some(&true)
        );
        crate::maintenance::phase_resends::elapse_backoffs_for_test(&r_root);
    }
    let ended = wait_job_ended(&cluster, &job);
    assert_eq!(ended.status, DfsNamespaceJobStatus::Completed, "{ended:?}");
    let adopted = node_store_object_at(&cluster._runtime, &s, "/services/b/dir/x")
        .expect("the refused move adopted its file once the reservation ended");
    assert_eq!(adopted.object_id, moved.object_id);
    assert!(node_store_object_at(&cluster._runtime, &r, "/x").is_none());
    assert!(parked_owners(&r_root).is_empty());
    assert_eq!(
        most_sends_of_a_phase(&cluster),
        2,
        "refused once, then sent once more"
    );
    // The timer sent the step again only where S lost its record: after
    // the reservation ended, as a missed notice.
    assert_eq!(
        crate::maintenance::phase_resends::timer_resends_for_test(&r_root),
        if restart { (1, 0) } else { (0, 0) }
    );
    let reservation = Some(DfsJobGuardKind::DestinationReservation);
    if restart {
        assert_eq!(
            notices_sent(&s_root, reservation),
            0,
            "the timer, not a notice"
        );
    } else {
        assert_eq!(
            notices_sent(&s_root, reservation),
            1,
            "one notice for the one refusal"
        );
    }
    // The guards of the other move refused nothing else: they report nothing.
    assert_eq!(
        notices_sent(&root_of(&cluster, &cluster.users_primary_node), None),
        0
    );
    cluster.close();
}

/// T1: an adoption refused by another move's destination reservation runs
/// on the reservation's release, which S reports to R.
#[test]
fn guard_release_an_adoption_refused_by_a_reservation_runs_when_it_is_released() {
    reservation_refusal("native-guard-release-reservation", false);
}

/// T4: S loses its record of the refusal, as a restart does, while R's step
/// is parked; R's re-send timer sends the adoption again, and it completes.
#[test]
fn guard_release_a_refusal_whose_receiver_restarted_is_sent_again_by_the_timer() {
    reservation_refusal("native-guard-release-restart", true);
}

/// A directory move into another move's reserved destination: its root
/// adoption is refused by the reservation and waits, and the move completes
/// once the reservation is released.
#[test]
fn guard_release_a_directory_adoption_refused_by_a_reservation_runs_when_it_is_released() {
    let (mut cluster, _) = disjoint_shard_cluster("native-guard-release-parent");
    let (r, s) = (
        cluster.replica_node.clone(),
        cluster.services_primary_node.clone(),
    );
    set_first_backoff_for_test(&root_of(&cluster, &r), NEVER);
    let options = write_options(&cluster);
    cluster.replica.posix_mkdir("/rdir").unwrap();
    cluster
        .replica
        .posix_write_file("/rdir/child", b"child", options)
        .unwrap();
    let held = reserved_destination(&mut cluster);
    let job = start_origin_less_job(&cluster, "/rdir", |service| {
        let _ = service.posix_rename("/rdir", "/services/b/dir/sub");
    });
    wait_parked_on_refusal(&cluster, &job);
    held.finish().expect("the reserving move finishes");
    let ended = wait_job_ended(&cluster, &job);
    assert_eq!(ended.status, DfsNamespaceJobStatus::Completed, "{ended:?}");
    assert_eq!(
        node_store_object_at(&cluster._runtime, &s, "/services/b/dir/sub")
            .map(|object| object.kind),
        Some(DfsObjectKind::Directory)
    );
    assert!(node_store_object_at(&cluster._runtime, &s, "/services/b/dir/sub/child").is_some());
    assert_eq!(
        most_sends_of_a_phase(&cluster),
        2,
        "refused once, then sent once more"
    );
    assert!(
        notices_sent(
            &root_of(&cluster, &s),
            Some(DfsJobGuardKind::DestinationReservation)
        ) >= 1
    );
    cluster.close();
}

/// Contention: a directory move whose parent-count reservation another
/// move's destination reservation refuses as busy stays Preparing, instead of
/// aborting, and completes once that reservation is released.
///
/// A participant exists only for a parent on another shard than its child,
/// so a fourth shard zz is born at /services/b/dir/zz, inside the destination
/// the held move reserves on S, which is held at the release of that
/// reservation; a birth declares the prefix and leaves it empty. R moves /rdir onto /services/b/dir/zz: the move's target parent
/// /services/b/dir is a participant on S, and S refuses its Reserve under the
/// reservation.
#[test]
fn guard_release_a_parent_count_reserve_refused_as_busy_waits_instead_of_aborting() {
    let (mut cluster, _) = disjoint_shard_cluster("native-guard-release-parent-reserve");
    let (r, s) = (
        cluster.replica_node.clone(),
        cluster.services_primary_node.clone(),
    );
    let r_root = root_of(&cluster, &r);
    set_first_backoff_for_test(&r_root, NEVER);
    let options = write_options(&cluster);
    cluster.replica.posix_mkdir("/rdir").unwrap();
    cluster
        .replica
        .posix_write_file("/rdir/child", b"child", options)
        .unwrap();
    let moved = cluster.replica.posix_lstat_distributed("/rdir").unwrap();
    // Held after every adoption, so nothing changes the parent once R's move
    // records it as its participant's expected row.
    let held = reserved_destination_held_at(&mut cluster, |operation| {
        matches!(
            operation,
            DfsNamespaceOperation::ReleaseDirectoryMoveDestination { .. }
        )
    });
    let zz = cluster
        ._runtime
        .bootstrap_empty_metadata_prefix("zz", "/services/b/dir/zz")
        .expect("a shard born inside the reserved destination");
    let job = start_origin_less_job(&cluster, "/rdir", |service| {
        let _ = service.posix_rename("/rdir", "/services/b/dir/zz");
    });
    let owner = DfsReadOwner::Job(job.clone());
    wait_for("the refused Reserve parks, or the move ends", || {
        parked_owners(&r_root).get(&owner) == Some(&true)
            || job_status(&cluster, &job)
                .is_some_and(|job| job.status != DfsNamespaceJobStatus::Running)
    });
    let waiting = job_status(&cluster, &job).unwrap();
    assert_eq!(
        waiting.status,
        DfsNamespaceJobStatus::Running,
        "a busy parent reservation does not abort the move: {:?}",
        waiting.failure_reason
    );
    assert_eq!(
        waiting
            .directory_move_counts()
            .unwrap()
            .and_then(|counts| counts.parent_participants.as_ref())
            .map(|plan| (plan.phase.clone(), plan.participants.len())),
        Some((crate::DfsParentCountPhase::Preparing, 1)),
        "the move waits before any parent effect"
    );
    held.finish().expect("the reserving move finishes");
    let ended = wait_job_ended(&cluster, &job);
    assert_eq!(ended.status, DfsNamespaceJobStatus::Completed, "{ended:?}");
    assert_eq!(
        node_store_object_at(&cluster._runtime, &zz.primary_node_id, "/services/b/dir/zz")
            .map(|object| (object.object_id, object.kind)),
        Some((moved.object_id, DfsObjectKind::Directory)),
        "the moved directory is the born shard's root"
    );
    assert!(
        node_store_object_at(
            &cluster._runtime,
            &zz.primary_node_id,
            "/services/b/dir/zz/child"
        )
        .is_some()
    );
    assert!(node_store_object_at(&cluster._runtime, &r, "/rdir").is_none());
    assert!(parked_owners(&r_root).is_empty());
    assert_eq!(
        most_sends_of_a_phase(&cluster),
        2,
        "refused once, then sent once more"
    );
    assert_eq!(
        notices_sent(
            &root_of(&cluster, &s),
            Some(DfsJobGuardKind::DestinationReservation)
        ),
        1,
        "one notice for the one refusal"
    );
    cluster.close();
}

/// T2: a hardlink's alias adoption into a path S's moving job holds is
/// refused by S's lock and parks; the lock's end, which S reports, runs it
/// again, and what that move left there decides it. A hardlink needs its
/// caller's request: the caller is U, so nothing of it runs on R but the
/// coordinator's own work.
#[test]
fn guard_release_an_alias_adoption_refused_by_a_lock_runs_when_the_lock_ends() {
    let (mut cluster, _) = disjoint_shard_cluster("native-guard-release-lock");
    let (r, s) = (
        cluster.replica_node.clone(),
        cluster.services_primary_node.clone(),
    );
    let u = cluster.users_primary_node.clone();
    set_first_backoff_for_test(&root_of(&cluster, &r), NEVER);
    let options = write_options(&cluster);
    cluster
        .replica
        .posix_write_file("/x2", b"linked", options)
        .unwrap();
    cluster.replica.posix_mkdir("/services/d").unwrap();
    let pause = cluster._runtime.pause_remote_namespace_phase(&r).unwrap();
    let mut linker = cluster._runtime.client(&u).unwrap();
    let linking = std::thread::spawn(move || linker.posix_hardlink("/x2", "/services/d/l"));
    let captured = pause
        .wait_captured(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT)
        .unwrap();
    let DfsNetworkMessage::NamespaceRequest(request) = captured.routed_message.message else {
        panic!("captured another remote phase kind");
    };
    assert!(
        matches!(
            request.operation,
            DfsNamespaceOperation::AdoptHardlinkAlias { .. }
        ),
        "{:?}",
        request.operation
    );
    let job = job_at(&cluster, &r, "/x2").job_id;
    // The other move holds /services/d before the alias adoption reaches S.
    let held = HeldMove::start(&cluster, &s, &s, "/services/d", "/users/d", |_| true);
    release_paused_job(&cluster, pause);
    wait_parked_on_refusal(&cluster, &job);
    held.finish().expect("the locking move finishes");
    let ended = wait_job_ended(&cluster, &job);
    let linked = linking.join().unwrap();
    assert_ne!(ended.status, DfsNamespaceJobStatus::Running, "{linked:?}");
    assert!(node_store_object_at(&cluster._runtime, &s, "/services/d/l").is_none());
    assert!(node_store_object_at(&cluster._runtime, &u, "/users/d/l").is_none());
    // The caller's own attempt and the job's maintenance run are refused;
    // the lock's end sends it once more.
    assert!(
        most_sends_of_a_phase(&cluster) <= 3,
        "{}",
        most_sends_of_a_phase(&cluster)
    );
    assert!(notices_sent(&root_of(&cluster, &s), Some(DfsJobGuardKind::MoveLock)) >= 1);
    cluster.close();
}

/// [`start_origin_less_job`] with R's remote phases paused, so the job's
/// first phase is held until [`release_paused_job`].
fn start_origin_less_job_paused(
    cluster: &SifsTwoPrimaryCluster,
    root_path: &str,
    operation: impl FnOnce(&mut NetworkedDfsService<DfsNodeTransport>) + Send,
) -> (String, crate::DfsSourcePhasePause) {
    let pause = cluster
        ._runtime
        .pause_remote_namespace_phase(&cluster.replica_node)
        .unwrap();
    let job = start_origin_less_job(cluster, root_path, operation);
    pause
        .wait_captured(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT)
        .expect("the job's first phase is held");
    (job, pause)
}

fn release_paused_job(_cluster: &SifsTwoPrimaryCluster, pause: crate::DfsSourcePhasePause) {
    pause.release();
    drop(pause);
}

/// Contention: an adoption into a path another move holds is refused as
/// busy and waits, instead of failing with a conflict; once that move
/// finishes, what it left at the destination decides the adoption.
#[test]
fn guard_release_an_adoption_into_a_locked_path_waits_instead_of_conflicting() {
    let (mut cluster, _) = disjoint_shard_cluster("native-guard-release-locked-adopt");
    let (r, s) = (
        cluster.replica_node.clone(),
        cluster.services_primary_node.clone(),
    );
    set_first_backoff_for_test(&root_of(&cluster, &r), NEVER);
    let options = write_options(&cluster);
    cluster
        .replica
        .posix_write_file("/x3", b"adopted later", options)
        .unwrap();
    cluster.replica.posix_mkdir("/services/e").unwrap();
    let job = start_origin_less_job_paused(&cluster, "/x3", |service| {
        let _ = service.posix_rename("/x3", "/services/e/x3");
    });
    let held = HeldMove::start(&cluster, &s, &s, "/services/e", "/users/e", |_| true);
    release_paused_job(&cluster, job.1);
    wait_parked_on_refusal(&cluster, &job.0);
    held.finish().expect("the locking move finishes");
    let ended = wait_job_ended(&cluster, &job.0);
    let reason = ended.failure_reason.clone().unwrap_or_default();
    assert!(
        !reason.contains("held by another cross-shard move"),
        "decided by the path the other move left, not by the collision: {ended:?}"
    );
    assert!(node_store_object_at(&cluster._runtime, &s, "/services/e/x3").is_none());
    assert!(
        node_store_object_at(&cluster._runtime, &r, "/x3").is_some(),
        "the file stays"
    );
    assert!(
        notices_sent(&root_of(&cluster, &s), Some(DfsJobGuardKind::MoveLock)) >= 1,
        "the lock's end reported the refusal"
    );
    assert_eq!(
        most_sends_of_a_phase(&cluster),
        2,
        "refused once, then sent once more"
    );
    cluster.close();
}

/// A phase whose reply keeps being lost keeps deciding nothing. Its job is
/// paced: each re-send waits for the step's re-send timer, whose backoff
/// doubles, and an admission release on R does not make it due; once a
/// reply arrives the job completes, answered from what the first delivery
/// did. The adoption's reply is lost once; the step then asks S for the
/// outcome of the adoption S claimed the move's reservation for, and the
/// rule loses three of those replies, so at least two of the step's sends
/// are paced by its timer (the transport may deliver a call whose reply is
/// lost twice).
#[test]
fn guard_release_an_undecided_phase_is_sent_again_at_its_timer_pace() {
    let (mut cluster, _) = disjoint_shard_cluster("native-guard-release-undecided");
    let (r, s) = (
        cluster.replica_node.clone(),
        cluster.services_primary_node.clone(),
    );
    let r_root = root_of(&cluster, &r);
    const FIRST: Duration = Duration::from_secs(3);
    set_first_backoff_for_test(&r_root, FIRST);
    let options = write_options(&cluster);
    cluster
        .replica
        .posix_write_file("/x4", b"answer lost", options.clone())
        .unwrap();
    cluster.replica.posix_mkdir("/services/f").unwrap();
    cluster.replica.posix_mkdir("/admission").unwrap();
    let moved = cluster.replica.posix_lstat_distributed("/x4").unwrap();
    let (job, pause) = start_origin_less_job_paused(&cluster, "/x4", |service| {
        let _ = service.posix_rename("/x4", "/services/f/x4");
    });
    for (route, hits) in [
        (crate::DFS_DATA_NAMESPACE_ROUTE, 1),
        (crate::source_adoption::SOURCE_ADOPTION_ROUTE, 3),
    ] {
        cluster
            ._runtime
            .install_fault(crate::test_runtime::FaultRule {
                source: Some(r.clone()),
                target: Some(s.clone()),
                route: Some(route.into()),
                call_id: None,
                origin: None,
                remaining_hits: hits,
                action: crate::test_runtime::FaultAction::LoseReplyAfterDispatch,
            });
    }
    release_paused_job(&cluster, pause);
    let owner = DfsReadOwner::Job(job.clone());
    wait_for("the first undecided answer parks the step", || {
        parked_owners(&r_root).get(&owner) == Some(&false)
    });
    let parked_at = Instant::now();
    // Negative control: a publication on R releases admission; the paced
    // step is neither made due nor unparked by it. (The transport may still
    // deliver an earlier call twice when its reply is lost, so sends are not
    // counted here.)
    cluster
        .replica
        .posix_write_file("/admission/write", b"release", options)
        .unwrap();
    assert!(!crate::read_handoff::due_owners(&r_root).contains(&owner));
    assert_eq!(parked_owners(&r_root).get(&owner), Some(&false));
    assert!(
        parked_at.elapsed() < FIRST,
        "the release came before the first backoff ended, so only it could have made the step due"
    );
    // Each spent rule is removed once its deliveries lost their replies, so
    // a later send is answered.
    let mut spent = 0;
    wait_for("four replies are lost", || {
        spent += cluster._runtime.remove_faults_matching(|rule| {
            rule.remaining_hits == 0
                && matches!(
                    rule.action,
                    crate::test_runtime::FaultAction::LoseReplyAfterDispatch
                )
        });
        spent == 2
    });
    let ended = wait_job_ended(&cluster, &job);
    let paced = parked_at.elapsed();
    assert_eq!(ended.status, DfsNamespaceJobStatus::Completed, "{ended:?}");
    assert!(
        paced >= FIRST * 3,
        "re-sends paced at 1 and 2 times the first backoff, not back to back: {paced:?}"
    );
    assert_eq!(
        node_store_object_at(&cluster._runtime, &s, "/services/f/x4")
            .map(|object| object.object_id),
        Some(moved.object_id)
    );
    assert!(parked_owners(&r_root).is_empty());
    cluster.close();
}

/// Admit, through R's own maintenance service, the pending request of R's
/// client to move the directory `from` to `to`, as durable admission records
/// it before the request runs, and wake R's maintenance: its pending-request
/// recovery, which a turn runs before its jobs pass, runs the request, which
/// starts the move's job. Each continuation after one of the job's phases
/// runs that request, so a read the job's step hands off there is the
/// request's. Returns the request's owner.
fn admit_request_driven_move(
    cluster: &SifsTwoPrimaryCluster,
    from: &str,
    to: &str,
) -> DfsReadOwner {
    let r = cluster.replica_node.clone();
    let request_id = format!("guard-release-request-{}", sinomo_core::Id::generate());
    let operation = DfsNamespaceOperation::Rename {
        from: from.into(),
        to: to.into(),
    };
    let command = DfsNamespaceCommand {
        storage_revision: None,
        coordinator_shard: None,
        request_id: request_id.clone(),
        file_system_id: sifs_file_system_id(),
        requesting_node_id: r.clone(),
        include_metadata_journal_batches: false,
        metadata_journal_after_sequences: Vec::new(),
        authority_shards: Vec::new(),
        operation: operation.clone(),
    };
    let now = time::OffsetDateTime::now_utc();
    let record = crate::DfsNamespaceRequestRecord {
        file_system_id: sifs_file_system_id(),
        requester_node_id: r.clone(),
        request_id: request_id.clone(),
        operation_id: crate::service_routed_namespace::namespace_request_operation_id(
            &r,
            &request_id,
        ),
        authority_shard_id: DfsMetadataShardId::new("root"),
        operation,
        command_digest: crate::service_routed_namespace::namespace_command_digest(&command)
            .unwrap(),
        status: crate::DfsNamespaceRequestStatus::Pending,
        result: None,
        posix_coordination_result: None,
        recovery_attempts: 0,
        last_recovery_error: None,
        created_at: now,
        updated_at: now,
    };
    cluster
        ._runtime
        .with_main_maintenance_service(&r, |service| {
            service.publish_namespace_request_record(&record)
        })
        .unwrap()
        .unwrap();
    crate::runtime_host::notify_daemon_dfs_maintenance_work(cluster._runtime.data_dir(&r));
    DfsReadOwner::request(&r, &request_id)
}

/// Namespace calls from R to S, started and decoded at S, as `(started,
/// decoded)`.
fn calls_to(cluster: &SifsTwoPrimaryCluster, source: &NodeId, target: &NodeId) -> (usize, usize) {
    let observations = cluster._runtime.rpc_observations();
    let count = |phase: crate::test_runtime::RpcPhase| {
        observations
            .iter()
            .filter(|call| {
                call.source == *source
                    && call.target == *target
                    && call.route == crate::DFS_DATA_NAMESPACE_ROUTE
                    && call.phase == phase
            })
            .count()
    };
    (
        count(crate::test_runtime::RpcPhase::BeforeDispatch),
        count(crate::test_runtime::RpcPhase::Decoded),
    )
}

/// R moves a directory to U for its own request; the directory holds an alias
/// of S's file /services/q/peer, whose record the move's step reads from S
/// (a metadata query) after the root adoption, in the continuation its
/// request runs: the read is the request's. A hardlink S makes of that file holds the path, its
/// lock, and S refuses the read as busy. The step parks on that refusal, and
/// nothing sends a read again while the lock holds. The lock's end, which S
/// reports, runs the step again and the move completes. A request made due
/// while its step is parked runs once, is refused again and parks the step
/// again, without turns following each other at once. With `lose_notice`,
/// every report is lost, and the step's re-send timer sends the read again,
/// after the lock ended: a missed notice.
///
/// A read leaves the job to any driver, so the job's own run may hand off the
/// same read too. R's calls to S are held, and the request's read, the first
/// out, is let through alone: its refusal parks the step while the job's
/// read, if any, is still held.
fn request_read_refusal(name: &str, lose_notice: bool) {
    let (mut cluster, _) = disjoint_shard_cluster(name);
    let (r, s, u) = (
        cluster.replica_node.clone(),
        cluster.services_primary_node.clone(),
        cluster.users_primary_node.clone(),
    );
    let (r_root, s_root) = (root_of(&cluster, &r), root_of(&cluster, &s));
    set_first_backoff_for_test(&r_root, NEVER);
    let options = write_options(&cluster);
    cluster.replica.posix_mkdir_all("/rq/tree").unwrap();
    cluster.replica.posix_mkdir("/services/q").unwrap();
    cluster
        .replica
        .posix_write_file("/services/q/peer", b"read under a request", options)
        .unwrap();
    cluster
        .replica
        .posix_hardlink("/services/q/peer", "/rq/tree/peer-alias")
        .unwrap();
    // S's hardlink of the file to U holds /services/q/peer until released.
    let held = HeldMove::start_with(
        &cluster,
        &s,
        &s,
        |_| true,
        |linker| linker.posix_hardlink("/services/q/peer", "/users/ql"),
    );
    cluster
        ._runtime
        .checkpoint_rpc_observation_window()
        .unwrap();
    // R's calls to S are the move's reads: hold them, first come first out.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    cluster
        ._runtime
        .install_fault(crate::test_runtime::FaultRule {
            source: Some(r.clone()),
            target: Some(s.clone()),
            route: Some(crate::DFS_DATA_NAMESPACE_ROUTE.into()),
            call_id: None,
            origin: None,
            remaining_hits: 32,
            action: crate::test_runtime::FaultAction::PauseBeforeDispatch(Arc::clone(&gate)),
        });
    let request = admit_request_driven_move(&cluster, "/rq/tree", "/users/rq");
    wait_for("the request's read on S is out", || {
        crate::read_handoff::waiting(&r_root, &request) && calls_to(&cluster, &r, &s).0 > 0
    });
    let job = super::namespace_counts::directory_move_job(&cluster._runtime, &r, "/rq/tree");
    let DfsReadOwner::Request {
        requester_node_id,
        request_id,
    } = &request
    else {
        unreachable!("a request's owner");
    };
    assert!(
        job.origin
            .as_ref()
            .is_some_and(|origin| &origin.requester_node_id == requester_node_id
                && &origin.request_id == request_id),
        "the request started the job: {job:?}"
    );
    let step = DfsReadOwner::Job(job.job_id.clone());
    // The request's read goes through alone and is refused.
    gate.add_permits(1);
    let deadline = Instant::now() + EVENT_BOUND;
    while parked_owners(&r_root).get(&step) != Some(&true) {
        assert!(
            Instant::now() < deadline,
            "the request's refused read parks its step within {EVENT_BOUND:?}: parked {:?}, \
             request waits {}, step waits {}, due {:?}, calls R->S {:?}, notices S {}, job {:?}, \
             pending on R {:?}",
            parked_owners(&r_root),
            crate::read_handoff::waiting(&r_root, &request),
            crate::read_handoff::waiting(&r_root, &step),
            crate::read_handoff::due_owners(&r_root),
            calls_to(&cluster, &r, &s),
            notices_sent(&s_root, None),
            job_status(&cluster, &job.job_id).map(|job| (job.status, job.pending_frames)),
            cluster
                ._runtime
                .node_metadata(&r)
                .unwrap()
                .list_pending_namespace_requests_page(None, 16)
                .unwrap()
                .requests
                .into_iter()
                .map(|request| (request.recovery_attempts, request.last_recovery_error))
                .collect::<Vec<_>>(),
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !crate::read_handoff::waiting(&r_root, &request),
        "the refusal that parked the step is the request's read's"
    );
    assert!(crate::maintenance::phase_resends::request_parked(
        &r_root, &request
    ));
    assert_eq!(calls_to(&cluster, &r, &s).1, 1, "one read refused so far");
    // The job's own read, if its run handed one off, is refused too, and its
    // answer parks the step again.
    cluster._runtime.remove_faults_matching(|rule| {
        matches!(&rule.action, crate::test_runtime::FaultAction::PauseBeforeDispatch(held)
            if Arc::ptr_eq(held, &gate))
    });
    gate.add_permits(64);
    wait_for("every read handed off so far is answered", || {
        let (started, decoded) = calls_to(&cluster, &r, &s);
        started == decoded
            && !crate::read_handoff::waiting(&r_root, &step)
            && !crate::read_handoff::due_owners(&r_root).contains(&step)
            && parked_owners(&r_root).get(&step) == Some(&true)
    });
    let reads_before_resume = calls_to(&cluster, &r, &s).0;
    assert!(reads_before_resume <= 2, "the request's read and the job's");
    // The request becomes due while its step is parked, as a released step
    // claim or a served call's end makes it. It runs: its read is refused
    // again and parks the step again. A due request left to the step's
    // events would stay due, and each turn would follow the last at once.
    let turns = || {
        use crate::maintenance::phase_runs::{FULL_TICK_LAUNCH, count};
        count(&r_root, FULL_TICK_LAUNCH)
    };
    let before = turns();
    crate::read_handoff::resume(&r_root, &request);
    crate::runtime_host::notify_daemon_dfs_maintenance_work(cluster._runtime.data_dir(&r));
    let deadline = Instant::now() + EVENT_BOUND;
    loop {
        let (started, decoded) = calls_to(&cluster, &r, &s);
        // The request clears its due flag before handing off its next read.
        // Until that read starts, the previous refusal can still look parked.
        if started > reads_before_resume
            && !crate::read_handoff::due_owners(&r_root).contains(&request)
            && !crate::read_handoff::waiting(&r_root, &request)
            && started == decoded
            && parked_owners(&r_root).get(&step) == Some(&true)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the due request runs and its step parks again within {EVENT_BOUND:?}: {} turns, \
             due {:?}, parked {:?}, calls {:?}",
            turns() - before,
            crate::read_handoff::due_owners(&r_root),
            parked_owners(&r_root),
            calls_to(&cluster, &r, &s),
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // The request's two runs and the turns its records' publications wake;
    // turns following each other at once would number in the hundreds.
    let ran = turns() - before;
    assert!(
        ran <= 20,
        "turns ran back to back while the step was parked: {ran}"
    );
    let (refused, _) = calls_to(&cluster, &r, &s);
    let drop_notices = 16;
    if lose_notice {
        cluster
            ._runtime
            .install_fault(crate::test_runtime::FaultRule {
                source: Some(s.clone()),
                target: Some(r.clone()),
                route: Some(crate::DFS_DATA_NAMESPACE_ROUTE.into()),
                call_id: None,
                origin: None,
                remaining_hits: drop_notices,
                action: crate::test_runtime::FaultAction::TransientRouteFailureBeforeDispatch,
            });
    }
    held.finish()
        .expect("the hardlink holding the path completes");
    if lose_notice {
        // S reports each refusal, and each report is lost.
        wait_for("S's notices are lost", || {
            let sent = notices_sent(&s_root, Some(DfsJobGuardKind::MoveLock));
            let mut left = None;
            cluster._runtime.remove_faults_matching(|rule| {
                if matches!(
                    rule.action,
                    crate::test_runtime::FaultAction::TransientRouteFailureBeforeDispatch
                ) {
                    left = Some(rule.remaining_hits);
                }
                false
            });
            sent >= refused && left == Some(drop_notices - sent)
        });
        assert_eq!(
            calls_to(&cluster, &r, &s).0,
            refused,
            "nothing sent a read again while the lock held"
        );
        assert_eq!(
            parked_owners(&r_root).get(&step),
            Some(&true),
            "only the timer is left to send the read again"
        );
        cluster._runtime.remove_faults_matching(|rule| {
            matches!(
                rule.action,
                crate::test_runtime::FaultAction::TransientRouteFailureBeforeDispatch
            )
        });
        crate::maintenance::phase_resends::elapse_backoffs_for_test(&r_root);
    }
    let ended = wait_job_ended(&cluster, &job.job_id);
    assert_eq!(ended.status, DfsNamespaceJobStatus::Completed, "{ended:?}");
    assert!(
        cluster
            .replica
            .posix_namespace_lstat_distributed("/users/rq/peer-alias")
            .is_ok(),
        "the alias moved with its directory"
    );
    assert!(parked_owners(&r_root).is_empty());
    assert_eq!(
        crate::maintenance::phase_resends::timer_resends_for_test(&r_root),
        if lose_notice { (1, 0) } else { (0, 0) },
        "the timer sends the read again only where S's notices were lost"
    );
    assert!(
        notices_sent(&s_root, Some(DfsJobGuardKind::MoveLock)) >= refused,
        "a notice for each refusal"
    );
    assert_eq!(notices_sent(&root_of(&cluster, &u), None), 0);
    cluster.close();
}

/// A read a job's step hands off under the request that started the job,
/// refused by another node's lock, runs again on that lock's end, which the
/// lock's node reports.
#[test]
fn guard_release_a_request_read_refused_by_a_lock_runs_when_the_lock_ends() {
    request_read_refusal("native-guard-release-request-read", false);
}

/// The same read, whose report of the lock's end is lost: the step's re-send
/// timer sends it again.
#[test]
fn guard_release_a_request_read_whose_notice_is_lost_is_sent_again_by_the_timer() {
    request_read_refusal("native-guard-release-request-read-lost", true);
}

/// A directory move whose root adoption is rejected definitely ends with that
/// answer. R moves /rdir2 into /services/p for a caller on U, while S's move
/// of /services/p, held at its adoption on U, fences it: S refuses the root
/// adoption as busy, and once S's move finishes, the parent is gone and S
/// rejects the adoption with MissingParent. The move has no parent-count
/// participants; it fails with that answer, its source stays, and the
/// caller's request, sent again under its operation id, gets the answer.
#[test]
fn a_directory_move_whose_root_adoption_lost_its_parent_fails_with_that_answer() {
    let (mut cluster, _) = disjoint_shard_cluster("native-guard-release-missing-parent");
    let (r, s, u) = (
        cluster.replica_node.clone(),
        cluster.services_primary_node.clone(),
        cluster.users_primary_node.clone(),
    );
    set_first_backoff_for_test(&root_of(&cluster, &r), NEVER);
    let options = write_options(&cluster);
    cluster.replica.posix_mkdir("/rdir2").unwrap();
    cluster
        .replica
        .posix_write_file("/rdir2/child", b"child", options)
        .unwrap();
    cluster.replica.posix_mkdir("/services/p").unwrap();
    let operation = sinomo_core::Id::generate().to_string();
    let pause = cluster._runtime.pause_remote_namespace_phase(&r).unwrap();
    let mut caller = cluster._runtime.client(&u).unwrap();
    let moving = std::thread::spawn({
        let operation = operation.clone();
        move || {
            let answer =
                caller.posix_rename_with_operation_id("/rdir2", "/services/p/sub", &operation);
            (caller, answer)
        }
    });
    pause
        .wait_captured(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT)
        .expect("the move's root adoption is held");
    let job = job_at(&cluster, &r, "/rdir2").job_id;
    let held = HeldMove::start(&cluster, &s, &s, "/services/p", "/users/p", |operation| {
        matches!(operation, DfsNamespaceOperation::AdoptObjectAtPath { object, .. }
            if object.path == "/users/p")
    });
    release_paused_job(&cluster, pause);
    wait_parked_on_refusal(&cluster, &job);
    held.finish().expect("the fencing move finishes");
    let ended = wait_job_ended(&cluster, &job);
    assert_eq!(ended.status, DfsNamespaceJobStatus::Failed, "{ended:?}");
    let (mut caller, first) = moving.join().unwrap();
    let answer = match first {
        Err(DfsPosixError::Dfs(DfsError::Busy { .. })) => {
            caller.posix_rename_with_operation_id("/rdir2", "/services/p/sub", &operation)
        }
        other => other,
    };
    assert!(
        matches!(&answer, Err(DfsPosixError::MissingParent { path }) if path == "/services/p"),
        "the caller gets the move's answer: {answer:?}"
    );
    assert!(node_store_object_at(&cluster._runtime, &r, "/rdir2/child").is_some());
    assert!(node_store_object_at(&cluster._runtime, &u, "/users/p/sub").is_none());
    drop(caller);
    cluster.close();
}

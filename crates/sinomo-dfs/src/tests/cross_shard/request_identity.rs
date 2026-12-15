//! Operations at the paths of a running cross-shard move, on the native
//! two-primary cluster: the users shard on one primary, the services shard
//! on another. A request that carries an identity is answered only from its
//! own job; a different request at the same paths is its own operation,
//! which waits for that job to end. An operation without an identity, and a
//! job that records no origin, keep matching a running move by its paths.

use super::*;

fn write_source(cluster: &mut SifsTwoPrimaryCluster, path: &str, bytes: &[u8]) -> DfsStat {
    cluster
        .users_primary
        .posix_write_file(
            path,
            bytes,
            DfsWriteOptions::replicated_eventual(vec![cluster.users_primary_node.clone()]),
        )
        .unwrap()
}

/// The users primary's durable job for the move of `from` to `to`.
fn move_job(cluster: &SifsTwoPrimaryCluster, from: &str, to: &str) -> DfsNamespaceJobRecord {
    cluster
        ._runtime
        .node_metadata(&cluster.users_primary_node)
        .unwrap()
        .list_namespace_jobs()
        .unwrap()
        .into_iter()
        .find(|job| job.root_path == from && job.target_path.as_deref() == Some(to))
        .expect("the move's durable job")
}

/// Rename `from` to `to` on the users primary under `operation` while the
/// adoption carrier fails, so the move's job stays Running. The carrier
/// keeps failing, and the job stays Running, until the returned fault is
/// dropped and the runtime's faults are cleared.
fn park_move(
    cluster: &mut SifsTwoPrimaryCluster,
    from: &str,
    to: &str,
    operation: &str,
) -> (DfsNamespaceJobRecord, NativeAdoptionCarrierFault) {
    let carrier_fault = fail_native_adoption_carrier(
        &cluster._runtime,
        &cluster.users_primary_node,
        &cluster.services_primary_node,
        from,
        to,
    );
    cluster.users_primary.single_attempt_for_test(true);
    let refused = cluster
        .users_primary
        .posix_rename_with_operation_id(from, to, operation);
    cluster.users_primary.single_attempt_for_test(false);
    assert!(refused.is_err(), "the carrier is unavailable: {refused:?}");
    carrier_fault.assert_observed();
    let job = move_job(cluster, from, to);
    assert_eq!(job.status, DfsNamespaceJobStatus::Running);
    (job, carrier_fault)
}

fn restore_carrier(cluster: &SifsTwoPrimaryCluster, carrier_fault: NativeAdoptionCarrierFault) {
    drop(carrier_fault);
    cluster._runtime.clear_faults();
}

/// The job `job_id` finished, or was collected after it finished.
fn assert_finished(cluster: &SifsTwoPrimaryCluster, job_id: &str) {
    let job = cluster
        ._runtime
        .node_metadata(&cluster.users_primary_node)
        .unwrap()
        .get_namespace_job(job_id)
        .unwrap();
    if let Some(job) = job {
        assert_eq!(job.status, DfsNamespaceJobStatus::Completed, "{job:?}");
    }
}

/// The bound on every wait this test makes for an event.
const EVENT_BOUND: Duration = Duration::from_secs(60);

/// Two requests rename the same source. The first one's adoption is held at
/// its dispatch, so its job runs with its step out; the second, under its
/// own operation id and from another node, arrives while that job runs. It
/// is neither refused nor answered from the first request's job: it waits,
/// as an operation at a moving path does, and leaves that job as it was.
/// Once the first request's move completes, the second request runs again
/// and finds the source gone, as one of two racing renames of one source
/// does.
#[test]
fn a_different_request_waits_for_another_requests_running_move() {
    let mut cluster = sifs_two_primary_cluster("native-move-request-identity");
    let (from, to) = ("/users/identity-source", "/services/identity-target");
    let written = write_source(&mut cluster, from, b"moved once");
    let pause = cluster
        ._runtime
        .pause_remote_namespace_phase(&cluster.users_primary_node)
        .unwrap();
    let first = sinomo_core::Id::generate().to_string();
    let second = sinomo_core::Id::generate().to_string();
    let mut first_caller = cluster
        ._runtime
        .client(&cluster.users_primary_node)
        .unwrap();
    let mut second_caller = cluster._runtime.client(&cluster.replica_node).unwrap();
    let request_row = |cluster: &SifsTwoPrimaryCluster| {
        cluster
            ._runtime
            .node_metadata(&cluster.users_primary_node)
            .unwrap()
            .get_namespace_request(&cluster.replica_node, &second)
            .unwrap()
    };
    std::thread::scope(|scope| {
        let moving = scope.spawn({
            let first = first.clone();
            move || first_caller.posix_rename_with_operation_id(from, to, &first)
        });
        let release = pause.release_on_drop();
        pause
            .wait_captured(EVENT_BOUND)
            .expect("the first request's adoption is held");
        let parked = move_job(&cluster, from, to);
        assert_eq!(parked.status, DfsNamespaceJobStatus::Running);
        assert!(
            parked.origin.is_some(),
            "the first request's job records its origin"
        );

        let raced = scope.spawn({
            let second = second.clone();
            move || second_caller.posix_rename_with_operation_id(from, to, &second)
        });
        let arrived = Instant::now();
        while request_row(&cluster)
            .is_none_or(|row| row.status != DfsNamespaceRequestStatus::Pending)
        {
            assert!(
                arrived.elapsed() < EVENT_BOUND,
                "the second request is admitted: {:?}",
                request_row(&cluster)
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !raced.is_finished(),
            "the second request waits while the first one's move runs"
        );
        let job = move_job(&cluster, from, to);
        assert_eq!(job.job_id, parked.job_id);
        assert_eq!(job.status, DfsNamespaceJobStatus::Running);
        assert_eq!(job.pending_frames, parked.pending_frames);

        drop(release);
        let moved = moving
            .join()
            .unwrap()
            .expect("the first request completes its move");
        assert_eq!(moved.object_id, written.object_id);
        assert_finished(&cluster, &parked.job_id);

        let again = raced.join().unwrap();
        assert!(
            matches!(&again, Err(DfsPosixError::NotFound { .. })),
            "the second request, run again after the move, finds the source gone: {again:?}"
        );
    });
    assert_eq!(
        cluster.replica.posix_read_file_distributed(to).unwrap(),
        b"moved once"
    );
    cluster.close();
}

/// A request's move that failed leaves the source as it was, and its job
/// Failed. A different request that renames the same unchanged source to the
/// same path once the failure's cause is gone runs a move of its own: it is
/// not answered with the first request's failure. The first request's
/// same-id retry is still answered from its own job.
#[test]
fn a_different_request_after_another_requests_failed_move_runs_its_own() {
    let mut cluster = sifs_two_primary_cluster("native-move-after-failed-job");
    let (from, to) = ("/users/failed-source", "/services/later-parent/target");
    let written = write_source(&mut cluster, from, b"moved after a failure");
    let first = sinomo_core::Id::generate().to_string();
    let failed = cluster
        .replica
        .posix_rename_with_operation_id(from, to, &first);
    assert!(
        matches!(&failed, Err(DfsPosixError::MissingParent { .. })),
        "the destination's parent is missing: {failed:?}"
    );
    let job = move_job(&cluster, from, to);
    assert_eq!(job.status, DfsNamespaceJobStatus::Failed, "{job:?}");
    assert!(job.origin.is_some(), "the failed job records its request");

    cluster
        .replica
        .posix_mkdir("/services/later-parent")
        .unwrap();
    let moved = cluster
        .replica
        .posix_rename_with_operation_id(from, to, &sinomo_core::Id::generate().to_string())
        .expect("another request runs its own move");
    assert_eq!(moved.object_id, written.object_id);
    assert_eq!(moved.path, to);
    assert_eq!(
        cluster.replica.posix_read_file_distributed(to).unwrap(),
        b"moved after a failure"
    );
    assert!(matches!(
        cluster.replica.posix_stat_distributed(from),
        Err(DfsPosixError::NotFound { .. })
    ));
    let retried = cluster
        .replica
        .posix_rename_with_operation_id(from, to, &first);
    assert!(
        matches!(&retried, Err(DfsPosixError::MissingParent { .. })),
        "the first request's retry is answered from its own failed job: {retried:?}"
    );
    cluster.close();
}

/// A running move is matched by its paths for its own request, for an
/// operation without an identity and, for any request, when its job
/// records no origin. A request's same-id retry resumes its own move to
/// completion. On the coordinator's Main service, where an operation runs
/// without a request, the running move belongs to that operation and to the
/// move's own request, not to another request; a copy of the job without
/// an origin belongs to every operation.
#[test]
fn a_same_id_retry_and_operations_without_identity_resume_a_running_move() {
    let mut cluster = sifs_two_primary_cluster("native-move-resume-by-paths");

    let (from, to) = ("/users/same-id-retry", "/services/same-id-retry");
    let written = write_source(&mut cluster, from, b"same id");
    let operation = sinomo_core::Id::generate().to_string();
    let (parked, carrier_fault) = park_move(&mut cluster, from, to, &operation);
    restore_carrier(&cluster, carrier_fault);
    let moved = cluster
        .users_primary
        .posix_rename_with_operation_id(from, to, &operation)
        .expect("the same-id retry resumes its own move");
    assert_eq!(moved.object_id, written.object_id);
    assert_finished(&cluster, &parked.job_id);
    assert_eq!(
        cluster.replica.posix_read_file_distributed(to).unwrap(),
        b"same id"
    );

    let (from, to) = ("/users/without-identity", "/services/without-identity");
    write_source(&mut cluster, from, b"without identity");
    let operation = sinomo_core::Id::generate().to_string();
    let (parked, carrier_fault) = park_move(&mut cluster, from, to, &operation);
    let origin = parked
        .origin
        .clone()
        .expect("the request's job records its origin");
    let own = cluster
        ._runtime
        .node_metadata(&cluster.users_primary_node)
        .unwrap()
        .get_namespace_request(&origin.requester_node_id, &origin.request_id)
        .unwrap()
        .expect("the move's request row");
    let mut another = own.clone();
    another.request_id = sinomo_core::Id::generate().to_string();
    another.operation_id = crate::service_routed_namespace::namespace_request_operation_id(
        &another.requester_node_id,
        &another.request_id,
    );
    let mut without_origin = parked.clone();
    without_origin.origin = None;
    let belongs = cluster
        ._runtime
        .with_main_maintenance_service(&cluster.users_primary_node, |service| {
            let mut belongs = Vec::new();
            for request in [None, Some(own.clone()), Some(another.clone())] {
                service.namespace_execution.begin_request(request);
                belongs.push((
                    service.job_belongs_to_active_operation(&parked),
                    service.job_belongs_to_active_operation(&without_origin),
                ));
                service.namespace_execution.finish_request();
            }
            belongs
        })
        .unwrap();
    assert_eq!(
        belongs,
        [(true, true), (true, true), (false, true)],
        "[without identity, the move's request, another request] x [the job, without origin]"
    );
    restore_carrier(&cluster, carrier_fault);
    let moved = cluster
        .users_primary
        .posix_rename_with_operation_id(from, to, &operation)
        .expect("the same-id retry resumes its own move");
    assert_eq!(moved.path, to);
    cluster.close();
}

/// A retry can fail to read its reserved family before writing any new
/// job row. The original Running row still owns the request.
#[test]
fn a_refused_local_source_retry_keeps_its_running_move_pending() {
    let mut cluster = sifs_two_primary_cluster("native-move-source-refusal");
    let (from, to) = ("/users/source-refusal", "/services/source-refusal");
    let written = write_source(&mut cluster, from, b"resume this move");
    let operation = sinomo_core::Id::generate().to_string();
    let (parked, carrier_fault) = park_move(&mut cluster, from, to, &operation);
    let origin = parked.origin.as_ref().unwrap();
    let node = cluster.users_primary_node.clone();

    // Refuse this job's local source read, including on maintenance retries.
    // Leave the destination fault in place until the source has stopped.
    let expected_job = parked.job_id.clone();
    let source_fault = crate::runtime_host::install_daemon_dfs_pre_dispatch_test_hook(
        cluster._runtime.data_dir(&node),
        Arc::new(move |point, _, _| {
            if let crate::runtime_host::DaemonDfsPreDispatchTestPoint::BeforeReservedSourceRead {
                job_id,
            } = point
                && job_id == expected_job
            {
                return Err(DfsError::Metadata {
                    message: "injected reserved source read failure".into(),
                });
            }
            Ok(())
        }),
    );
    cluster.users_primary.single_attempt_for_test(true);
    let refused = cluster
        .users_primary
        .posix_rename_with_operation_id(from, to, &operation)
        .unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("injected reserved source read failure"),
        "the retry must reach the reserved source: {refused:?}"
    );

    let current = move_job(&cluster, from, to);
    assert_eq!(current.job_id, parked.job_id);
    assert_eq!(current.status, DfsNamespaceJobStatus::Running);
    assert_eq!(current.pending_frames, parked.pending_frames);
    {
        let backend = cluster._runtime.node_metadata(&node).unwrap();
        let request = backend
            .get_namespace_request(&origin.requester_node_id, &origin.request_id)
            .unwrap()
            .unwrap();
        assert!(origin.matches_request(&request));
        assert_eq!(
            request.status,
            DfsNamespaceRequestStatus::Pending,
            "{request:?}"
        );
        assert!(request.result.is_none());
        assert!(
            backend
                .get_namespace_request_receipt(&origin.requester_node_id, &origin.request_id)
                .unwrap()
                .is_none()
        );
    }

    drop(cluster.users_primary);
    cluster._runtime.stop_node(&node).unwrap();
    drop(source_fault);
    drop(carrier_fault);
    cluster._runtime.clear_faults();
    cluster._runtime.reopen_node(node.clone()).unwrap();
    cluster.users_primary = cluster._runtime.client(&node).unwrap();
    for _ in 0..2 {
        let moved = cluster
            .users_primary
            .posix_rename_with_operation_id(from, to, &operation)
            .unwrap();
        assert_eq!(moved.object_id, written.object_id);
        assert_eq!(moved.path, to);
    }
    assert_finished(&cluster, &parked.job_id);
    assert_eq!(
        cluster.replica.posix_read_file_distributed(to).unwrap(),
        b"resume this move"
    );
    assert!(matches!(
        cluster.replica.posix_stat_distributed(from),
        Err(DfsPosixError::NotFound { .. })
    ));
    cluster.close();
}

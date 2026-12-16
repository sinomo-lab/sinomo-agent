//! Maintenance waits for the local authority's publication with no deadline
//! of its own, and the Main maintenance service waits for it before it
//! takes the node's global admission.

use super::reconciliation_preflight_wait::{BOUND, HeldPublication, held_at_a_new_term};
use super::*;
use crate::runtime_host::preflight_wait_test::{Site, observed, wait_until};
use crate::test_runtime::Partition;
use std::sync::mpsc;

/// A maintenance turn waits in its authority preflight for the held
/// publication past the network timeout that bounded the wait before, with
/// no error, and goes on once the publication is released.
#[test]
fn native_maintenance_turn_preflight_waits_for_a_held_publication_without_a_deadline() {
    let HeldPublication {
        native,
        leader,
        local,
        root,
        held,
    } = held_at_a_new_term("native-maintenance-preflight-wait");
    let site = Site::MaintenanceTurn;
    let before = observed(&root, site);

    // One turn of the node's maintenance, run as its maintenance owner runs
    // one.
    let paths = DfsRuntimePaths::new(native.data_dir(&local));
    let resources = sinomo_device::NodeResourceSnapshot::observed(
        sinomo_device::NodeResourceMode::Normal,
        sinomo_device::NodeNetworkMetering::Unmetered,
    );
    let (_cancel, cancelled) = tokio::sync::watch::channel(false);
    let (done, turn) = mpsc::channel();
    let executor = crate::test_runtime::executor();
    let runtime = executor.handle().clone();
    executor.spawn(async move {
        let result =
            run_daemon_dfs_maintenance_tick_in_blocking_task(paths, runtime, resources, cancelled)
                .await;
        let _ = done.send(result.map_err(|error| error.to_string()));
    });
    let waiting = wait_until(&root, site, BOUND, |now| now.waits > before.waits)
        .unwrap_or_else(|now| panic!("the turn waits on its preflight: {now:?}"));

    match turn.recv_timeout(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT * 2) {
        Err(mpsc::RecvTimeoutError::Timeout) => {}
        other => panic!("the turn returned while its publication was held: {other:?}"),
    }
    assert_eq!(
        observed(&root, site).ended,
        waiting.ended,
        "the preflight still waits"
    );

    held.release_held_publication();
    let returned = turn
        .recv_timeout(BOUND)
        .expect("the release lets the turn go on");
    assert!(returned.is_ok(), "the turn completes: {returned:?}");
    drop(held);
    native.partition_node(&leader, Partition::default());
    native.close().unwrap();
}

/// The Main maintenance service warms its authority preflight before it
/// takes the node's global admission: while the warm waits for the held
/// publication, another global admission is taken and released, the warm
/// still waits past the network timeout, and the service runs its
/// operation once the publication arrives.
#[test]
fn native_main_maintenance_warms_before_it_takes_the_global_admission() {
    let HeldPublication {
        native,
        leader,
        local,
        root,
        held,
    } = held_at_a_new_term("native-main-maintenance-warm");
    let site = Site::MainMaintenance;
    let before = observed(&root, site);

    let data_dir = native.data_dir(&local).clone();
    let executor = crate::test_runtime::executor();
    let (done, ran) = mpsc::channel();
    let (service_dir, runtime) = (data_dir.clone(), executor.handle().clone());
    let service = std::thread::spawn(move || {
        let result = with_daemon_dfs_main_maintenance_service(&service_dir, &runtime, |_| "ran");
        let _ = done.send(result.map_err(|error| error.to_string()));
    });
    let waiting = wait_until(&root, site, BOUND, |now| now.waits > before.waits)
        .unwrap_or_else(|now| panic!("the service waits to warm: {now:?}"));

    // Another global admission is taken while the service waits.
    let scheduler = daemon_dfs_mutation_scheduler(&data_dir).unwrap();
    let admission = executor
        .block_on(async {
            tokio::time::timeout(
                BOUND,
                scheduler.admit(&DfsMessageExecutionScope::GlobalExclusive),
            )
            .await
        })
        .expect("another global admission is taken while the service waits")
        .unwrap();
    match ran.try_recv() {
        Err(mpsc::TryRecvError::Empty) => {}
        other => panic!("the service returned before its publication arrived: {other:?}"),
    }
    assert_eq!(
        observed(&root, site).ended,
        waiting.ended,
        "the service still waits to warm"
    );
    drop(admission);
    // Past the network timeout, it still waits to warm.
    match ran.recv_timeout(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT * 2) {
        Err(mpsc::RecvTimeoutError::Timeout) => {}
        other => panic!("the service returned while its publication was held: {other:?}"),
    }

    held.release_held_publication();
    let returned = ran
        .recv_timeout(BOUND)
        .expect("the service runs once the publication arrives");
    assert_eq!(returned, Ok("ran"));
    service.join().unwrap();
    drop(held);
    native.partition_node(&leader, Partition::default());
    native.close().unwrap();
}

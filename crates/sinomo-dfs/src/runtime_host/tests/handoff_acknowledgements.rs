//! A membership handoff's tick sends its probes and returns: each
//! acknowledgement is its own event that wakes the retiring primary's
//! maintenance, a member with no path is not awaited and is probed again when
//! its path comes back, and the acknowledgements kept for a handoff are
//! dropped once it completes or is abandoned.

use super::*;
use crate::maintenance::phase_runs::{FULL_TICK_COMPLETION, FULL_TICK_LAUNCH, count};
use crate::service_sync::handoff_acks::{
    DfsHandoffAckOwner, DfsHandoffAckScope, entry_for_test, open,
};
use crate::test_runtime::{DfsTestRuntime, FaultAction, FaultRule};
use crate::{
    DfsMetadataShardConfig, DfsMetadataShardMembershipHandoff,
    DfsMetadataShardMembershipHandoffFence, DfsMetadataShardMembershipHandoffProof,
};
use sinomo_core::network::PeerPathVerdict;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

/// Waits up to `bound` for `done`, and returns how long it took.
fn within(what: &str, bound: Duration, mut done: impl FnMut() -> bool) -> Duration {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < bound, "{what} within {bound:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
    started.elapsed()
}

/// Waits until `root`'s maintenance has completed every full tick it launched
/// and launched none for `quiet`; returns how many it launched.
fn ticks_idle(root: &std::path::Path, quiet: Duration) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut last = count(root, FULL_TICK_LAUNCH);
    let mut since = Instant::now();
    loop {
        std::thread::sleep(Duration::from_millis(20));
        let now = count(root, FULL_TICK_LAUNCH);
        if now != last {
            last = now;
            since = Instant::now();
        } else if count(root, FULL_TICK_COMPLETION) >= last && since.elapsed() >= quiet {
            return last;
        }
        assert!(Instant::now() < deadline, "maintenance goes idle");
    }
}

/// Counts the handoff probes `source` sends `target`, holding each at the
/// target's ingress until `gate`, if any, gives it a permit.
fn probes(
    native: &DfsTestRuntime,
    source: &NodeId,
    target: &NodeId,
    gate: Option<Arc<Semaphore>>,
) -> Arc<AtomicUsize> {
    let seen = Arc::new(AtomicUsize::new(0));
    native.install_fault(FaultRule {
        source: Some(source.clone()),
        target: Some(target.clone()),
        route: None,
        call_id: None,
        origin: None,
        remaining_hits: 32,
        action: FaultAction::HoldHandoffProbe {
            gate,
            seen: Arc::clone(&seen),
        },
    });
    seen
}

struct Handoff {
    native: DfsTestRuntime,
    current: DfsMetadataShardConfig,
    retiring: NodeId,
    promoted: NodeId,
    other: NodeId,
}

impl Handoff {
    /// A three-member shard whose primary hands off to its first replica.
    fn start(name: &str) -> Self {
        let (native, service, current) =
            crate::test_support::current_native_metadata_service(name, 3, "/").unwrap();
        drop(service);
        assert_eq!(current.replica_node_ids.len(), 2);
        Self {
            retiring: current.primary_node_id.clone(),
            promoted: current.replica_node_ids[0].clone(),
            other: current.replica_node_ids[1].clone(),
            native,
            current,
        }
    }

    fn request(&self) -> DfsMetadataShardMembershipHandoff {
        let mut control = self.native.configuration_publisher(&self.other);
        DfsControlPlaneStore::new(control.as_mut())
            .request_metadata_shard_primary_handoff(&self.current, &self.promoted)
            .unwrap()
            .expect("the handoff is recorded")
    }

    fn retiring_root(&self) -> std::path::PathBuf {
        self.native.data_dir(&self.retiring).root()
    }

    fn owner(&self) -> DfsHandoffAckOwner {
        DfsHandoffAckOwner::Node(self.retiring_root())
    }

    /// The acknowledgements the retiring primary keeps for the shard.
    fn kept(&self) -> Option<BTreeSet<NodeId>> {
        entry_for_test(
            &self.owner(),
            &self.current.file_system_id,
            &self.current.shard_id,
        )
        .map(|(_, acknowledged)| acknowledged)
    }

    fn completed(&self) -> bool {
        self.native.metadata_shards().unwrap().iter().any(|shard| {
            shard.shard_id == self.current.shard_id && shard.primary_node_id == self.promoted
        })
    }

    fn proof(&self) -> DfsMetadataShardMembershipHandoffProof {
        let control = self.native.shared_control_plane().unwrap();
        control
            .with_client(|kv| {
                DfsControlPlaneStore::new(kv.as_mut()).get_metadata_shard_membership_handoff_proof(
                    &self.current.file_system_id,
                    &self.current.shard_id,
                )
            })
            .unwrap()
            .expect("the completion proof")
    }

    fn close(self) {
        self.native.clear_faults();
        self.native.close().unwrap();
    }
}

/// The tick that sends the promoted primary its probe returns while that
/// probe's answer is held, and nothing runs while it is out. The answer,
/// once released, wakes the retiring primary's maintenance, whose tick
/// completes the handoff; its acknowledgements are then dropped, and a stale
/// entry for a handoff that is no longer pending is dropped by the next tick.
#[test]
fn a_late_handoff_acknowledgement_completes_the_handoff_on_its_own_wake() {
    let case = Handoff::start("dfs-handoff-late-acknowledgement");
    let root = case.retiring_root();
    let gate = Arc::new(Semaphore::new(0));
    let held = probes(
        &case.native,
        &case.retiring,
        &case.promoted,
        Some(Arc::clone(&gate)),
    );
    let handoff = case.request();
    within(
        "the promoted primary's probe is held",
        Duration::from_secs(20),
        || held.load(Ordering::SeqCst) >= 1,
    );
    within(
        "the other member's acknowledgement is kept",
        Duration::from_secs(10),
        || case.kept().is_some_and(|kept| kept.contains(&case.other)),
    );
    let launched = ticks_idle(&root, Duration::from_millis(500));
    std::thread::sleep(Duration::from_secs(2));
    let launched_while_out = count(&root, FULL_TICK_LAUNCH) - launched;
    let completed_while_out = case.completed();
    let released = Instant::now();
    gate.add_permits(32);
    within(
        "the late acknowledgement completes the handoff",
        Duration::from_secs(10),
        || case.completed(),
    );
    let took = released.elapsed();
    let launched_after = count(&root, FULL_TICK_LAUNCH) - launched;
    let proof = case.proof();
    within(
        "the completed handoff's acknowledgements are dropped",
        Duration::from_secs(5),
        || case.kept().is_none(),
    );
    // A handoff that is no longer pending abandons whatever is kept for it.
    let stale = DfsHandoffAckScope {
        owner: case.owner(),
        file_system_id: case.current.file_system_id.clone(),
        shard_id: case.current.shard_id.clone(),
        fence: DfsMetadataShardMembershipHandoffFence {
            handoff_id: format!("{}-abandoned", handoff.handoff_id),
            primary_node_id: case.retiring.clone(),
            journal_sequence: proof.journal_sequence,
            state_fingerprint: proof.state_fingerprint.clone(),
        },
    };
    open(&stale, None, None);
    notify_daemon_dfs_maintenance_work(case.native.data_dir(&case.retiring));
    within(
        "the next tick drops an abandoned handoff's entry",
        Duration::from_secs(10),
        || case.kept().is_none(),
    );
    let promoted = case.promoted.clone();
    case.close();
    assert_eq!(
        launched_while_out, 0,
        "no tick or timer runs while the answer is out"
    );
    assert!(
        !completed_while_out,
        "nothing completes without the promoted primary's acknowledgement"
    );
    assert!(
        launched_after >= 1,
        "the acknowledgement's wake ran the completing tick"
    );
    assert_eq!(proof.handoff_id, handoff.handoff_id);
    assert!(proof.acknowledged_node_ids.contains(&promoted));
    assert!(
        took < Duration::from_secs(5),
        "completion follows the acknowledgement: {took:?}"
    );
}

/// A member this node has no path to is not probed, and the handoff
/// completes with the acknowledgements of the others.
#[test]
fn a_member_with_no_path_does_not_hold_the_handoff() {
    let case = Handoff::start("dfs-handoff-no-path-member");
    case.native
        .set_peer_verdict(&case.retiring, &case.other, PeerPathVerdict::NoPath, false);
    let to_other = probes(&case.native, &case.retiring, &case.other, None);
    let to_promoted = probes(&case.native, &case.retiring, &case.promoted, None);
    case.request();
    within(
        "the handoff completes without the member with no path",
        Duration::from_secs(20),
        || case.completed(),
    );
    let proof = case.proof();
    within(
        "the completed handoff's acknowledgements are dropped",
        Duration::from_secs(5),
        || case.kept().is_none(),
    );
    let (to_other, to_promoted) = (
        to_other.load(Ordering::SeqCst),
        to_promoted.load(Ordering::SeqCst),
    );
    let retiring = case.retiring.clone();
    let promoted = case.promoted.clone();
    case.close();
    assert_eq!(to_other, 0, "a member with no path is not probed");
    assert!(to_promoted >= 1);
    assert_eq!(
        proof
            .acknowledged_node_ids
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([retiring, promoted]),
    );
}

/// A member with no path is probed once its path comes back, while the
/// handoff still waits: its acknowledgement then counts toward completion.
#[test]
fn a_member_whose_path_comes_back_is_probed_again() {
    let case = Handoff::start("dfs-handoff-path-back-member");
    let root = case.retiring_root();
    case.native
        .set_peer_verdict(&case.retiring, &case.other, PeerPathVerdict::NoPath, false);
    let gate = Arc::new(Semaphore::new(0));
    let to_promoted = probes(
        &case.native,
        &case.retiring,
        &case.promoted,
        Some(Arc::clone(&gate)),
    );
    let to_other = probes(&case.native, &case.retiring, &case.other, None);
    case.request();
    within(
        "the promoted primary's probe is held",
        Duration::from_secs(20),
        || to_promoted.load(Ordering::SeqCst) >= 1,
    );
    ticks_idle(&root, Duration::from_millis(500));
    let before_path_back = to_other.load(Ordering::SeqCst);
    case.native
        .set_peer_verdict(&case.retiring, &case.other, PeerPathVerdict::Path, false);
    let took = within(
        "the member whose path came back is probed",
        Duration::from_secs(10),
        || to_other.load(Ordering::SeqCst) >= 1,
    );
    within(
        "its acknowledgement is kept",
        Duration::from_secs(10),
        || case.kept().is_some_and(|kept| kept.contains(&case.other)),
    );
    gate.add_permits(32);
    within("the handoff completes", Duration::from_secs(10), || {
        case.completed()
    });
    let proof = case.proof();
    let other = case.other.clone();
    case.close();
    assert_eq!(before_path_back, 0, "a member with no path is not probed");
    assert!(
        took < Duration::from_secs(5),
        "its path coming back probes it: {took:?}"
    );
    assert!(proof.acknowledged_node_ids.contains(&other));
}

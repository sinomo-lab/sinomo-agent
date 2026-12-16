//! Default DFS reconciliation's authority preflight waits for the local
//! authority's publication: the wait ends with that publication or with
//! the node, never at a deadline of its own.

use super::*;
use crate::runtime_host::preflight_wait_test::{Observed, Site, observed, wait_until};
use crate::test_runtime::{DfsTestRuntime, Partition};
use sinomo_core::cluster::ClusterKvPathsExt;
use std::time::Duration;

/// The bound on each wait for an event the test causes.
pub(super) const BOUND: Duration = Duration::from_secs(120);

const SITE: Site = Site::Reconciliation;

/// The cluster-KV leader `node`'s own Raft state names.
fn kv_leader_seen_by(native: &DfsTestRuntime, node: &NodeId) -> Option<NodeId> {
    let paths = ClusterPaths::new(native.data_dir(node));
    let state = sinomo_core::cluster::read_cluster_state_without_kv(&paths).unwrap();
    paths.kv_paths().known_raft_voter_leader_id(&state).unwrap()
}

/// Commit one key through `node`'s own cluster access.
fn commit(native: &DfsTestRuntime, node: &NodeId, key: &str) -> u64 {
    let cluster = native
        .component_context(node)
        .unwrap()
        .cluster_access()
        .unwrap();
    let request = sinomo_core::kv::KvTxnRequest::generated(sinomo_core::kv::KvTxn {
        compares: Vec::new(),
        success: vec![sinomo_core::kv::KvOp::Put {
            key: key.into(),
            value: key.as_bytes().to_vec(),
            lease_id: None,
        }],
        failure: Vec::new(),
    });
    let committed = crate::test_runtime::executor()
        .block_on(cluster.kv_commit_compact_async(request))
        .unwrap();
    assert!(committed.txn_response.as_ref().unwrap().succeeded);
    committed.authority.term
}

/// A node whose publication is held while the cluster KV moves to a new
/// term, which the held configuration predates.
pub(super) struct HeldPublication {
    pub(super) native: DfsTestRuntime,
    /// The KV leader before the new term, still cut off from KV.
    pub(super) leader: NodeId,
    pub(super) local: NodeId,
    pub(super) root: std::path::PathBuf,
    pub(super) held: crate::test_runtime::DfsTestNativeConfigurationFault,
}

pub(super) fn held_at_a_new_term(name: &str) -> HeldPublication {
    let (native, nodes) = DfsTestRuntime::start_cluster_with_voters(name, 3).unwrap();
    let leader = kv_leader_seen_by(&native, &nodes[0]).expect("a KV leader");
    let local = nodes.iter().find(|node| **node != leader).unwrap().clone();
    let root = native.data_dir(&local).root();
    let term = commit(&native, &local, "/test/held-publication/before");

    let held = native.hold_configuration_projection(&local).unwrap();
    // The leader's KV is cut off: the local node's next commit campaigns,
    // and the survivors go on at a new term.
    native.partition_node(
        &leader,
        Partition {
            kv: true,
            dfs: false,
        },
    );
    assert!(commit(&native, &local, "/test/held-publication/after") > term);
    HeldPublication {
        native,
        leader,
        local,
        root,
        held,
    }
}

/// A node whose publication is held at a new term, with its reconciliation
/// waiting in its authority preflight for that publication past the
/// network timeout that bounded the wait before.
struct HeldReconciliation {
    native: DfsTestRuntime,
    leader: NodeId,
    root: std::path::PathBuf,
    held: crate::test_runtime::DfsTestNativeConfigurationFault,
    /// What the node's reconciliation did before it ran again.
    before: Observed,
    /// What it did once its preflight waited.
    waiting: Observed,
}

fn held_reconciliation(name: &str) -> HeldReconciliation {
    let HeldPublication {
        native,
        leader,
        local,
        root,
        held,
    } = held_at_a_new_term(name);
    let before = observed(&root, SITE);
    crate::notify_default_dfs_reconciliation_replica_progress(&ClusterPaths::new(
        native.data_dir(&local),
    ));
    let waiting = wait_until(&root, SITE, BOUND, |now| now.waits > before.waits)
        .unwrap_or_else(|now| panic!("the reconciliation waits on its preflight: {now:?}"));

    // Past the network timeout, the pass is still waiting, with no error
    // and no second pass.
    let window = sinomo_core::network::DEFAULT_NETWORK_TIMEOUT * 2;
    match wait_until(&root, SITE, window, |now| {
        now.steps.len() > waiting.steps.len()
    }) {
        Ok(now) => panic!(
            "the reconciliation returned while its publication was held: {:?}",
            &now.steps[waiting.steps.len()..]
        ),
        Err(now) => assert_eq!(now.ended, waiting.ended, "the preflight still waits"),
    }
    HeldReconciliation {
        native,
        leader,
        root,
        held,
        before,
        waiting,
    }
}

/// The pass that waits for the held publication past the network timeout
/// goes on at once when the publication is released, and no pass failed.
#[test]
fn native_reconciliation_preflight_waits_for_a_held_publication_without_a_deadline() {
    let HeldReconciliation {
        native,
        leader,
        root,
        held,
        before,
        waiting,
    } = held_reconciliation("native-reconciliation-preflight-wait");

    held.release_held_publication();
    let done = wait_until(&root, SITE, BOUND, |now| {
        now.ended > waiting.ended && now.steps.len() > waiting.steps.len()
    })
    .unwrap_or_else(|now| panic!("the release lets the pass go on: {now:?}"));
    assert_eq!(
        done.steps[waiting.steps.len()],
        None,
        "the waiting pass completes"
    );
    assert!(
        done.steps[before.steps.len()..].iter().all(Option::is_none),
        "no pass failed: {:?}",
        &done.steps[before.steps.len()..]
    );
    drop(held);
    native.partition_node(&leader, Partition::default());
    native.close().unwrap();
}

/// The runtime's shutdown ends a preflight that still waits for its held
/// publication: the node closes with it.
#[test]
fn native_reconciliation_preflight_wait_ends_with_its_node() {
    let HeldReconciliation {
        native,
        leader,
        root,
        held,
        waiting,
        ..
    } = held_reconciliation("native-reconciliation-preflight-close");
    assert_eq!(
        observed(&root, SITE).ended,
        waiting.ended,
        "the preflight waits"
    );
    native.partition_node(&leader, Partition::default());
    native.close().unwrap();
    drop(held);
}
